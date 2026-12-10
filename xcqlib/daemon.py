"""The tick loop: grant, spawn, reconcile.

Three jobs, and a deliberate absence. It grants turns, spawns the wrappers
for submitted jobs, and tidies up rows whose process has died. It never holds
a lock, never runs a job in its own process, and is never consulted about
whether two jobs may overlap — flock(2) answers that, in the wrapper.

So the daemon can be restarted, killed, or absent for an hour and no running
job notices: the locks are held elsewhere, the outcomes are written
elsewhere, and the queue is a file. On restart it reads the file and
reconciles.
"""

import fcntl
import json
import math
import os
import shlex
import signal
import subprocess
import sys
import time

from . import db, locks, procs, sched

POLL_DEFAULT = 0.2
GRANT_TIMEOUT_DEFAULT = 10.0
START_TIMEOUT_DEFAULT = 5.0
MAX_RUN_DEFAULT = 3600
# Derived, not a knob: it has to outlast the wrapper's own worst-case cleanup
# once its job is signalled -- `locks.spawn`'s TERM, 2s, KILL, then
# `runner.reap_turn`'s TERM, `reap_grace()` (2s), KILL -- with margin.
CEILING_KILL_AFTER = 30.0
# Derived, not knobs: serve() exits 1 once its ticks have failed this many
# times in a row AND over at least this long, so a short burst of failures
# (a db lock held for a moment) does not end it. One success resets both.
FAIL_EXIT_COUNT = 10
FAIL_EXIT_SECONDS = 30.0
# Derived, not a knob: housekeeping (`housekeep`) runs at most this often.
HOUSEKEEPING_EVERY = 86400
# Rows per housekeeping pass per tick. Measured, not reasoned: against a
# queue of ~12,700 terminal rows with an empty jobs/<id>/ for 1,000 of them,
# on a typical laptop, the worst `housekeep` call over three drains took
# 0.10s at 100, 0.10s at 200 and 0.13s at 500. 500 is the largest of those
# whose worst call stays under 0.5s.
HOUSEKEEPING_BATCH = 500
AGENT_LABEL = "io.github.bppdddqqqq.xcq"


class MissingEnv(Exception):
    """env.json could not be read for a submitted job.

    job_env raises rather than returning a guessed environment, and
    spawn_submitted turns it into a `lost` row rather than a job run with
    launchd's own PATH.

    The window where that could happen is closed: `cli.cmd_submit` inserts the
    row `staged` and only publishes it once env.json has landed (see
    `db.enqueue`'s `staged`), so a schedulable submit row always has its
    environment on disk. What is left for this exception is the genuinely
    broken case — an env.json deleted, truncated by a full disk, or holding
    something that is not a JSON object — which must still be loud and must
    still never be guessed at.
    """


def poll_seconds():
    try:
        return float(os.environ.get("XCQ_POLL") or POLL_DEFAULT)
    except ValueError:
        return POLL_DEFAULT


def grant_timeout():
    try:
        return float(os.environ.get("XCQ_GRANT_TIMEOUT") or GRANT_TIMEOUT_DEFAULT)
    except ValueError:
        return GRANT_TIMEOUT_DEFAULT


def start_timeout():
    """How long to wait for a kickstarted daemon to report in.

    Five seconds in production: a launchctl kickstart plus a Python start on
    a loaded machine deserves it. Overridable so a test asserting the 69 path
    does not have to wait out a budget it knows cannot be met.
    """
    try:
        return float(os.environ.get("XCQ_START_TIMEOUT") or START_TIMEOUT_DEFAULT)
    except ValueError:
        return START_TIMEOUT_DEFAULT


def max_run():
    """The run ceiling in seconds, or None when it is disabled.

    `0` disables it, and so does a negative value: neither is a duration
    a turn could exceed in any useful sense. An unparseable value falls
    back to the default, as `poll_seconds` does for `XCQ_POLL`, and so does
    `nan` or `inf`, so a typo leaves the ceiling at its default rather than
    switching it off.
    """
    try:
        limit = float(os.environ.get("XCQ_MAX_RUN") or MAX_RUN_DEFAULT)
    except ValueError:
        return float(MAX_RUN_DEFAULT)
    if not math.isfinite(limit):
        return float(MAX_RUN_DEFAULT)
    return limit if limit > 0 else None


def ensure_daemon(conn):
    """Start the queue daemon if it isn't running; exit 69 if it can't be.

    No fallback to taking the lock directly. A queue that silently stops
    ordering is the failure it exists to prevent, and a warning inside a
    twenty-five-minute log is not read.

    Daemon-lifecycle logic, not a `cli` concern: `cli.cmd_run` calls this to
    get a daemon before it enqueues, and `cli.await_turn` calls it again if
    the daemon it already found alive dies mid-wait — the label and the
    kickstart argv only need to agree with themselves in one place.
    """
    if db.daemon_alive(conn):
        return
    override = os.environ.get("XCQ_KICKSTART")
    argv = shlex.split(override) if override else [
        "/bin/launchctl", "kickstart",
        "gui/%d/%s" % (os.getuid(), AGENT_LABEL)]
    try:
        subprocess.run(argv, stdout=subprocess.DEVNULL,
                       stderr=subprocess.DEVNULL, timeout=10)
    except (OSError, subprocess.SubprocessError):
        pass
    deadline = time.time() + start_timeout()
    while time.time() < deadline:
        if db.daemon_alive(conn):
            return
        time.sleep(0.1)
    sys.stderr.write(
        "xcq: the queue daemon is not running and could not be started.\n"
        "     Try: %s\n"
        "     Or start it: brew services start xcq\n" % " ".join(argv))
    sys.exit(locks.EX_UNAVAILABLE)


def xcq_bin():
    """This daemon's own entry point, never an `xcq` found on PATH.

    A submitted job runs under it, so the job is started by the same
    version of xcq as the daemon that starts it.
    """
    here = os.path.dirname(os.path.dirname(os.path.realpath(__file__)))
    return os.path.join(here, "xcq")


def view(row):
    """The scheduler's view of a row: no JSON, no SQL, no clock.

    `held` is a promise the row makes about its ancestors, and rule 2 grants
    nested jobs ahead of everything on the strength of it. So each lock it
    names is checked rather than trusted, via `_promise_is_good` — see
    there for why it takes two independent checks, neither sufficient
    alone, and briefly probes the lock despite the module's own claim to
    never touch one: the probe here is momentary, read-only, and only ever
    runs for a row that actually carries a promise to validate.
    """
    held = {name: mode for name, mode in json.loads(row["held"]).items()
            if _promise_is_good(row, name)}
    return {
        "id": row["id"],
        "mode": row["mode"],
        "dd": row["dd"],
        "held": bool(held),
    }


def _promise_is_good(row, name):
    """Is this row's promise about `name` still worth honouring?

    Two independent checks, and both are needed — each covers a case the
    other misses. Client liveness catches an ancestor that exited cleanly
    while somebody unrelated holds the lock; the probe catches a wrapper
    that was SIGKILLed, where no reaping ran, the child is still alive and
    the lock is free. locks.py documents that SIGKILL as an accepted state,
    so liveness alone cannot validate the promise.

    What neither closes: a client that escaped its process group while an
    unrelated job happens to hold the same lock. Closing that needs
    XCQ_HELD to carry the holder's pid, which is a lock-format change
    and out of scope here.
    """
    if row["kind"] != "run":
        return False
    pid = row["client_pid"]
    if not pid:
        return False
    try:
        if not locks.alive(pid):
            return False
    except (OverflowError, ValueError):
        return False          # a pid out of range is not a live process
    return locks.probe(name) != "free"


def job_env(job):
    """The environment a submitted job runs in.

    Recorded at submit time, because launchd's environment is not a usable
    one for a build. XCQ_HOME comes from the daemon so a test's throwaway
    root is inherited by the wrapper it spawns.

    Raises MissingEnv if env.json cannot be read at all, rather than
    returning a guessed stub — see MissingEnv's own docstring.
    """
    p = os.path.join(db.jobs_dir(job["id"]), "env.json")
    try:
        with open(p) as f:
            raw = json.load(f)
    except (OSError, ValueError) as e:
        raise MissingEnv(str(e))
    if not isinstance(raw, dict):
        raise MissingEnv("env.json did not contain a JSON object")
    env = dict((str(k), str(v)) for k, v in raw.items())
    if os.environ.get("XCQ_HOME"):
        env["XCQ_HOME"] = os.environ["XCQ_HOME"]
    for k in ("XCQ_POLL", "XCQ_GRANT_TIMEOUT"):
        if os.environ.get(k):
            env[k] = os.environ[k]
    env.setdefault("PATH", "/usr/bin:/bin:/usr/sbin:/sbin")
    return env


_spawned_pids = set()


def spawn_submitted(conn, job):
    try:
        env = job_env(job)
    except MissingEnv as e:
        # A submitted job that cannot have its recorded
        # environment is not a job to run with a guessed one — mark it lost
        # loudly rather than silently handing it launchd's own PATH.
        db.mark(conn, job["id"], "lost", "environment not recorded: %s" % e)
        return
    d = db.jobs_dir(job["id"])
    log = open(os.path.join(d, "stdout.log"), "ab", 0)
    try:
        proc = subprocess.Popen(
            [xcq_bin(), "exec", str(job["id"])],
            stdin=subprocess.DEVNULL, stdout=log, stderr=log,
            env=env, start_new_session=True)
    except OSError as e:
        db.mark(conn, job["id"], "lost", "could not spawn: %s" % e)
        return
    finally:
        log.close()
    _spawned_pids.add(proc.pid)
    # A targeted read taken after Popen returns, not before: the child's
    # start time can only be read once it exists in the process table, and
    # procs.pid_started (not procs.snapshot) because this already knows the
    # one pid it means — a whole-table read would only widen the window
    # below for no benefit. If the child is already gone by the time this
    # daemon looks — reaped between spawning and this read — pid_started
    # answers None, and that None is what gets recorded rather than an
    # invented value. turn_owners requires both halves non-NULL, so a row
    # like that simply owns nothing yet; reconcile is what notices the pid
    # is unaccounted for and retires it, rather than this call guessing at
    # an identity it never observed.
    started = procs.pid_started(proc.pid)
    db.record_wrapper(conn, job["id"], proc.pid, started)


def _reap_zombies():
    """Collect the exit status of every wrapper this daemon spawned that has
    already died.

    `spawn_submitted` never keeps its `subprocess.Popen` around to `.wait()`
    on later — the daemon is that wrapper's parent and nothing more. Without
    this, a wrapper that is `kill -9`'d (or one that just exits normally)
    becomes a zombie: only wait(2) removes a dead child's process-table
    entry, and `locks.alive` (`os.kill(pid, 0)`) reports a zombie as alive
    forever, so `reconcile` would never notice it died for as long as this
    daemon stays up. `WNOHANG` so this never blocks the tick waiting on a
    child still actually running.

    Reaps only the pids `spawn_submitted` itself
    recorded, not a process-global `waitpid(-1, ...)`. A wildcard reap cannot
    fire wrong today (no other `Popen` is held across a tick in this
    process — `ensure_daemon`'s `subprocess.run` is client-side code, never
    reachable from `serve()`, and the `Popen` `locks.spawn` holds lives in
    the wrapper, which never ticks), but it would collide with any future
    caller that ticks while holding its own `Popen` open — silently, since
    CPython's `Popen._internal_poll` treats a wait()-losing-the-race ECHILD
    as `returncode = 0`, a false success on `xcq run`'s frozen exit-code
    contract, not a hang or a raise. Reaping only known pids cannot produce
    that regardless of what else ever ticks in this process.
    """
    for pid in list(_spawned_pids):
        try:
            reaped, _status = os.waitpid(pid, os.WNOHANG)
        except ChildProcessError:
            _spawned_pids.discard(pid)  # already reaped elsewhere
            continue
        if reaped == pid:
            _spawned_pids.discard(pid)


def dead_turn_reason(row, snap):
    """Why this running turn is provably over, or None.

    Three predicates, conjoined the way `view`'s promise validation is (see
    `_promise_is_good`), because each one lies alone. The true division of
    labour between them matters, because it is easy to overstate: a
    surviving job does not "keep the lock". `locks.spawn` runs the job via
    `subprocess.Popen(..., preexec_fn=os.setsid)` with `close_fds=True` (the
    default since PEP 446), so the job never inherits the wrapper's lock fd
    at all -- only the wrapper itself ever held it:

      1. the wrapper is not alive by (pid, started) -- absent from the
         table, a recycled pid, or a zombie, all of which `locks.alive`'s
         bare `os.kill(pid, 0)` would report as alive forever (see
         `procs.alive`'s own docstring);
      2. the turn owns no live descendants -- kept as a cheap conservative
         belt, not because it is "the zombie case". It is tempting to
         think the wrapper's children stay traceably parented to it while
         it sits unreaped, and that is false on this OS: reparenting
         happens at the parent's `exit()`, not at its reaping. Fork a
         child A, have A fork a grandchild B, exit A without ever being
         waited on, then read `ps -Ao pid=,ppid=,state=`: A already shows
         state `Z` and B already shows `ppid == 1`; nothing in the table
         shows `ppid == A` any more. So by the time predicate 1 has decided
         a wrapper is not alive -- absent, recycled, *or* zombie -- anything
         it once parented is already reparented away from it in `snap`,
         and `procs.descendants_of` finds nothing: predicate 2 cannot fire
         for any sub-case of predicate 1. `locks.spawn`'s job is the
         wrapper's direct child (`subprocess.Popen(..., preexec_fn=os.setsid)`,
         alive for as long as the job runs), so it is exactly that link the
         wrapper's exit breaks. What makes this predicate inert is the OS
         rule, not anything this project chose: no spawn path can leave a
         live child parented to a dead wrapper while reparenting happens at
         `exit()`.
         It stays in the conjunction anyway, for two reasons that are
         about the table rather than about the spawn path. Deleting an
         inert-but-harmless guard on the strength of one measurement is a
         bigger change than correcting its rationale, and the conjunction
         should not depend on one measured OS rule holding forever. And
         `snapshot()` is a non-atomic `ps` walk, not a single instant of
         the table, so a torn read can show a child whose ppid is A (read
         before A exited) next to A itself as a zombie (read after) -- a
         table no single moment ever looked like -- and predicate 2 would
         then fire and decline the retirement, which is the right answer to
         a snapshot that contradicts itself.

         That torn shape is a precaution rather than an observed
         failure: sampling across the transition (a forked wrapper with a
         `setsid` grandchild, exited unwaited) in 160 trials across two
         independent probes never produced it. The zombie was observed
         every time and `descendants_of` returned something **zero**
         times -- the child was already reparented by the time the wrapper
         read `Z`. Part of the reason is that the `ps` cost is mostly the
         *argv* fetch, which this shape does not need:
         `-Ao pid=,ppid=,state=,lstart=` costs ~17-20 ms where adding
         `command=` costs ~34-39 ms.

         Cheap, but quantified: `procs.descendants_of` is a full-table scan
         with an `ancestry` walk per process, ~0.6 ms over ~900 processes.
         That is neither of the two things "one dictionary walk" could
         suggest: a single pass over the dict is ~0.02-0.03 ms, and a
         single `ancestry` call is ~0.001 ms warm. All of it is still
         negligible beside the ~43 ms `snapshot()` that produced the table,
         which is the number that decides whether this predicate is
         affordable at all;
      3. the lock does not probe held -- a conservative belt for a lock
         held by *anyone*, including a holder this project does not
         currently create (a `fork()`ed child that inherited the fd without
         ever calling `exec` -- confirmed to actually keep a `flock` alive
         while such an orphan lives, but nothing in `locks.spawn`'s own
         path produces one today). Also conservative in a second way: this
         asks "does anybody hold the machine lock at all", not "is it held
         in the mode this row claimed" -- a mode-aware probe is a real
         follow-up, deferred rather than guessed at here.

    What is NOT covered by any of the three, and is not testable on this
    project's own spawn path: a wrapper whose process-table entry is gone
    while the job it started is still running -- and, per the measurement
    above, a wrapper that is **merely** a zombie (unreaped, not yet fully
    gone) is equally uncovered, not a safer in-between case: its live
    descendants are already reparented away from it, so predicate 2 sees
    none either way. Neither shape is testable against this project's own
    spawn path, because `locks.spawn` never produces a live process still
    parented to a dead wrapper in the first place. `ancestry` cannot trace
    a live process back to an identity that no longer parents anything, so
    predicate 2 sees no descendants and this turn IS retired -- for both
    shapes -- deliberately, because there is no way to distinguish either
    one from genuine death, and the wrapper being gone (reaped or merely
    zombied) means nothing but the wrapper ever held the lock here
    regardless. What keeps the machine safe in that case is
    `daemon.strangers`: the orphaned, UI-shaped job -- unowned now that its
    turn is gone from `db.turn_owners` -- is picked up as a stranger and
    occupies the exclusive slot in `sched.grants`, the same mechanism that
    already covers a job that never went through `xcq` at all.

    `snap` can be up to a second stale (the throttle in
    `_snapshot_and_owners`): safe for "is somebody else using this
    machine" (coarse, monotone, non-destructive), not for a question this
    destructive, because a wrapper claimed *after* `snap` was taken would
    read as absent from it and so falsely dead. So once all three
    predicates above agree the turn looks dead, this re-confirms with a
    fresh, targeted `procs.pid_started(pid)` (~3ms) immediately before
    answering "dead" at all -- chosen over restricting to rows whose
    `started_at` predates `snap`'s own timestamp because it is cheap at the
    rate retirements actually happen and needs nothing from the caller
    beyond `snap` itself.

    That re-confirmation cannot cover the zombie case predicate 1 already
    resolved. `ps -o lstart=` still reports a zombie's
    original start time (measured against a real forked-and-unreaped
    child), so `procs.pid_started(pid) == started` is **True** for a
    zombie -- exactly the state docs/operations.md, *Recognising a stuck
    job*, tells a reader to look for -- and re-running it would silently
    undo predicate 1's own zombie verdict. The staleness this
    re-confirmation exists to catch is
    a wrapper claimed *after* `snap` was taken, which by construction
    cannot appear in `snap` at all; it is not a risk for an identity `snap`
    already shows, whatever state that identity is in. So the
    re-confirmation only runs when `snap` does NOT already show this exact
    `(pid, started)` as a zombie.
    """
    pid, started = row["wrapper_pid"], row["wrapper_started"]
    if pid is None or started is None:
        return None
    if procs.alive(pid, started, snap):
        return None
    if procs.descendants_of(pid, started, snap):
        return None
    if locks.probe("machine") != "free":
        return None
    proc = snap.get(pid)
    already_a_zombie = (proc is not None and proc.started == started
                        and proc.state.startswith("Z"))
    if not already_a_zombie and procs.pid_started(pid) == started:
        return None  # claimed by a new wrapper since `snap` was taken
    return ("wrapper %d (%s) is gone, it owns no live processes, and the"
            " machine lock is free" % (pid, started))


def reconcile(conn, timeout=None, snap=None):
    """Tidy rows whose process is gone.

    Marks a `running` row lost only once its wrapper is confirmed dead (or its
    identity was never fully recorded at all — a `running` row with no
    `wrapper_pid`, or one with a `wrapper_pid` but no `wrapper_started`, is
    already a contradiction, not a live job — see below), and marks a `granted`
    row lost only once the specific process that would have claimed it is
    confirmed dead: the client for `kind="run"` (nobody else will ever call
    `claim`), the spawned wrapper for `kind="submit"` (a submitted job's
    `client_pid` is its long-gone submitter, not anything that will claim the
    turn — checking it would mark a healthy submitted job lost the moment its
    submitting terminal closed). So it never marks a job lost while the process
    that owns its next step is still alive.

    `snap` is the tick's own (possibly throttled) process-table reading,
    threaded through from `tick` so this pays for at most one `ps` per
    tick rather than one per row. A caller that has no snapshot handy
    (every direct call in this project's own unit tests) gets one taken
    here instead, lazily — at most once per `reconcile` call, however many
    running rows there are to judge — rather than silently skipping
    dead-turn detection for want of one.
    """
    timeout = grant_timeout() if timeout is None else timeout
    now = time.time()
    for row in db.by_state(conn, ("granted", "running")):
        if row["state"] == "running":
            pid, started = row["wrapper_pid"], row["wrapper_started"]
            if pid is None or started is None:
                # `claim` always sets both columns together, so a
                # `running` row missing either one is already a
                # contradiction -- not a turn `dead_turn_reason` can even
                # ask about, since it needs a complete (pid, started)
                # identity to check. What produces a NULL `started`: a
                # hand-edited database, or a daemon bug (`db.claim` refuses
                # a missing start time) -- not the v1->v2 schema upgrade,
                # which `db._migrate` scrubs: it retires every `running` row
                # with a NULL `wrapper_started` inside the same transaction
                # as the `ALTER`. So this branch is the belt for a running
                # daemon, not a substitute for that scrub, and it keeps such
                # a row from being unretirable forever.
                db.mark(conn, row["id"],
                        "cancelled" if row["cancel_requested"] else "lost",
                        "the wrapper vanished",
                        keep_reason=bool(row["cancel_requested"]))
                continue
            if snap is None:
                snap = procs.snapshot()
            reason = dead_turn_reason(row, snap)
            if reason:
                if row["cancel_requested"]:
                    # `retire_dead` always writes 'lost'; a row a cancel was
                    # already requested against must still report as cancelled,
                    # matching every other cancellation path in this module.
                    # `if_wrapper=(pid, started)` gives this write the same
                    # identity precondition `retire_dead` carries in its own
                    # WHERE, rather than leaning only on
                    # `if_state=("running",)` and the (true, but easy to
                    # re-break) fact that nothing else changes a row's wrapper
                    # identity while it stays `running`.
                    #
                    # `keep_reason=True`: the cancel's own reason (the run
                    # ceiling's, or the user's) says why the turn was
                    # ended; `reason` here only says that its wrapper is
                    # gone, so it fills in only where none was recorded.
                    db.mark(conn, row["id"], "cancelled", reason,
                            if_state=("running",),
                            if_wrapper=(pid, started), keep_reason=True)
                else:
                    # False means the row moved under us since `reason`
                    # was computed -- a contradiction for `running` (see
                    # above), but `retire_dead`'s own WHERE is what
                    # decides that, not this snapshot read earlier in the
                    # tick.
                    db.retire_dead(conn, row["id"], pid, started, reason)
            continue
        if row["kind"] == "submit":
            # Only the wrapper the daemon itself spawned can ever claim a
            # submitted job. client_pid is the submitter, who is meant to
            # be long gone by the time this runs — falling back to it here
            # would mark a perfectly healthy submitted job lost the moment
            # its submitting terminal closed.
            owner = row["wrapper_pid"]
        else:
            owner = row["wrapper_pid"] or row["client_pid"]
        if owner and not locks.alive(owner):
            # Nobody is left to claim this turn, so returning it to `waiting`
            # would have it granted again every tick, forever.
            reason = ("the wrapper vanished before claiming its turn"
                      if row["kind"] == "submit" else
                      "the client vanished before claiming its turn")
            db.mark(conn, row["id"], "lost", reason)
        elif row["granted_at"] and now - row["granted_at"] > timeout:
            # No owner yet to judge (e.g. the daemon died between granting
            # a submit row and recording its spawned wrapper's pid) — give
            # it until the timeout, then recycle the turn.
            db.revoke(conn, row["id"])

    # A `waiting` row whose client has already died will never be claimed by
    # anyone. `kind="run"` only: a `submit` row is meant to outlive its
    # submitter, so reaping it here on the same signal would delete every
    # unattended job the moment its submitting terminal closed.
    for row in db.by_state(conn, ("waiting",)):
        if row["kind"] == "run" and row["client_pid"] \
                and not locks.alive(row["client_pid"]):
            db.mark(conn, row["id"], "lost", "the client vanished while queued")

    # A `staged` row is one whose submitter has not finished writing what the
    # job needs on disk (see db.enqueue's `staged`). Nothing schedules it, so
    # it is harmless — but a submitter that died mid-`cmd_submit` would leave
    # it in the table forever: invisible to `status` without `--all`, and
    # with no `ended_at` for `prune` to ever judge it old by.
    #
    # Liveness alone is the whole test here, and no budget is needed:
    # `publish` happens before `cmd_submit` returns, so a submitter that is
    # gone either published (in which case the row is `waiting` and never
    # appears in this loop) or died without publishing. There is no third
    # case to give a grace period to — which is why this sweep cannot do to
    # a staged row what a short grant timeout would do to a live one.
    # `db.lose_staged` carries `state='staged'` as its precondition, so a
    # publish landing between the check and the write wins the row.
    #
    # Residual, deliberately not chased: `locks.alive` reports an unreaped
    # zombie as alive, so a zombie submitter leaves its staged row behind
    # until it is reaped. That row consumes no capacity and blocks nothing.
    #
    # And one worse case, recorded here rather than fixed (deferred): that
    # residual is not always temporary. `locks.alive` also returns True on
    # EPERM, and a pid is recyclable — so a submitter SIGKILLed inside the
    # enqueue->publish window whose pid is then reused by any live process
    # leaves a `staged` row this sweep never fires on. Nothing else can retire
    # it either: it is invisible to `status` without `--all`, `supersede` only
    # reaches it while a same-key submit arrives, and `prune` has no `ended_at`
    # to judge it old by. So it is permanent.
    #
    # Still harmless in the sense that matters — a `staged` row is in no
    # `by_state` set the scheduler reads, so it consumes no machine capacity
    # and cannot block or delay another job; it only accumulates a row and a
    # `jobs/<id>/` directory. The fix wants its own change rather than a
    # quick clause here: reaping staged rows by `enqueued_at` would add a
    # whole deletion class to `prune`, this project's only destructive
    # command, and `prune`'s docstring is emphatic about how narrow its
    # precondition has to be. Getting that wrong deletes a live job's
    # directory out from under it.
    for row in db.by_state(conn, ("staged",)):
        if not row["client_pid"] or not locks.alive(row["client_pid"]):
            db.lose_staged(
                conn, row["id"],
                "the submitter vanished before the job was complete")


def ceiling_reason(limit):
    return "exceeded the %ds run ceiling (XCQ_MAX_RUN)" % limit


# {job id: (when this daemon last signalled it, wrapper_pid,
# wrapper_started)} for every turn the ceiling has fired on. In memory
# only, so a restarted daemon has forgotten it: it then sees the row
# afresh, re-sends the wrapper SIGTERM (harmless -- the job is already
# being ended) and escalates CEILING_KILL_AFTER after that.
_ceiling_fired = {}


def enforce_ceiling(conn, snap, now=None):
    """End every `running` turn held longer than `max_run()` seconds.
    Returns the ids whose wrapper this call sent SIGTERM.

    The cancel path, not a new one: `request_cancel` first, then SIGTERM
    to the wrapper. The flag has to be down before the signal for the
    reason `cli.cmd_cancel` sets it first -- the wrapper's `db.finish`
    reads it, so the row lands `cancelled` with the ceiling's reason
    instead of as a mystery `done`/143.

    Held means `now - started_at`, the same wall-clock column
    `cli.held_seconds` reads, so `xcq status`'s `held Ns` and this never
    disagree about it. A row without a full `(wrapper_pid,
    wrapper_started)` identity is skipped, since its wrapper cannot be
    signalled safely (`reconcile` retires such a row), and so is one with
    no `started_at`, since it has no hold to measure.

    If the row is still `running` CEILING_KILL_AFTER seconds after that,
    the turn's own processes -- `procs.owned_by_turn`'s set, minus
    `runner.NEVER_REAPED`, the same targets release-time reaping uses --
    get SIGKILL. **Never the wrapper**: a SIGKILLed wrapper runs no
    cleanup, so its job is orphaned while the lock is released (see
    locks.py). The
    wrapper's forwarder has already passed the SIGTERM on to its job; if
    the job ignored it, the wrapper is blocked waiting on it, and killing
    the job is what lets the wrapper clean up and write the outcome. It
    re-arms after each escalation, so a turn still `running` is retried
    every CEILING_KILL_AFTER rather than on every tick.

    `snap` is the tick's own reading, used only to choose the SIGKILL
    targets; each signal re-checks its target's identity with a fresh
    `ps` in `runner.signal_if_still`.
    """
    now = time.time() if now is None else now
    rows = db.by_state(conn, ("running",))
    live = {row["id"] for row in rows}
    for job_id in list(_ceiling_fired):
        if job_id not in live:
            del _ceiling_fired[job_id]
    limit = max_run()
    if limit is None:
        return []
    termed = []
    for row in rows:
        # Per row, as in `_views`: a row this cannot check (a `started_at`
        # that is not a number, say) is logged and skipped, and the tick
        # goes on to its grants.
        try:
            if _enforce_ceiling_on(conn, row, snap, now, limit):
                termed.append(row["id"])
        except Exception as e:            # noqa: BLE001
            sys.stderr.write("xcq: run ceiling skipped row #%s: %r\n"
                             % (row["id"], e))
    return termed


def _enforce_ceiling_on(conn, row, snap, now, limit):
    """`enforce_ceiling` for one row; True if it sent the wrapper SIGTERM."""
    # Imported here, not at the top: `runner` imports this module, so a
    # module-level import would be a cycle. By the time a tick runs both
    # modules are fully loaded, and this is a lookup in `sys.modules`.
    from . import runner

    pid, started = row["wrapper_pid"], row["wrapper_started"]
    if pid is None or started is None or row["started_at"] is None:
        return False
    held = now - row["started_at"]
    if not held > limit:
        return False
    fired = _ceiling_fired.get(row["id"])
    if fired is None:
        db.request_cancel(conn, row["id"], ceiling_reason(limit))
        termed = runner.signal_if_still(pid, started, signal.SIGTERM)
        outcome = "terminating" if termed else "its wrapper is already gone"
        _ceiling_fired[row["id"]] = (now, pid, started)
        sys.stderr.write("xcq: #%d exceeded the run ceiling (%ds); %s\n"
                         % (row["id"], limit, outcome))
        return bool(termed)
    if now - fired[0] >= CEILING_KILL_AFTER:
        _, pid, started = fired
        sys.stderr.write(
            "xcq: #%d still running %ds after the ceiling's last signal;"
            " killing its processes\n" % (row["id"], now - fired[0]))
        # `owned_by_turn` never contains the wrapper itself: both of its
        # halves (`descendants_of`, `_orphan_candidates`) skip `pid`. The
        # loop skips it as well, so that holds here whatever
        # `owned_by_turn` returns.
        owned = procs.owned_by_turn(row["id"], pid, started, snap)
        for target, target_started in sorted(owned.items()):
            if target == pid:
                continue
            proc = snap.get(target)
            if proc is not None and any(
                    name in proc.command for name in runner.NEVER_REAPED):
                continue
            runner.signal_if_still(target, target_started, signal.SIGKILL)
        _ceiling_fired[row["id"]] = (now, pid, started)
    return False


def _views(conn, rows):
    """`view(row)` for every row, tolerating a row `view` cannot read.

    One malformed row must not abort the whole tick: that would leave the
    daemon logging forever and granting nothing, for every job on the machine,
    until someone notices and restarts it — the exact failure the try/except
    around `tick()` in `serve` exists to prevent. So the fault tolerance lives
    here, per row — but what a failure means depends on the row's state, and
    the three states must not be treated alike: a `running` row's outcome
    belongs to its live wrapper, which may be holding a lock right now, so
    marking it `lost` here would strand that lock's holder file behind a row
    `db.finish` then refuses to update. A `waiting` or `granted` row is safe to
    mark `lost` outright — nobody has taken a lock on its behalf yet, and a
    granted row's wrapper claims before it locks anything, so a failed claim
    just exits 75 having taken nothing.

    So: `waiting`/`granted` -> `lost`, excluded. `running` -> kept in the
    output as machine capacity with `held=False`, never excluded and never
    terminated. Excluding it instead would hide that capacity from the
    scheduler and let it grant an exclusive job alongside a job that is, as
    far as anyone can tell, still actually running. Every row this
    function cannot read is logged once, by id, so the loss is visible
    somewhere other than a `reason` column the plain-text `status` doesn't
    print.

    For a row it *can* read, this is also where a stale `held` promise is
    rewritten in the row itself, not just in the scheduler's copy: `view`
    only sanitises what it returns, but `runner.run_claimed` re-reads
    `job["held"]` from the database when the job actually runs, so a stale
    promise left there would still make the wrapper skip the acquire.
    """
    out = []
    for row in rows:
        try:
            v = view(row)
        except Exception as e:
            sys.stderr.write(
                "xcq: cannot read row #%s: %r\n" % (row["id"], e))
            if row["state"] == "running":
                out.append({"id": row["id"], "mode": row["mode"],
                            "dd": row["dd"], "held": False})
            else:
                # if_state=(row["state"],) is what pins it: this row was read
                # as `waiting` or `granted` at the top of the tick, and without
                # pinning the write to that exact state, a `granted` row's
                # wrapper claiming it (-> `running`) in the window between
                # that read and this call would have this write stamp `lost`
                # over a row a live wrapper now holds the machine lock for —
                # `db.finish`'s own `WHERE ... state='running'` could then
                # never record the real outcome, and the holder file would
                # be stranded.
                db.mark(conn, row["id"], "lost", "unreadable row: %r" % e,
                        if_state=(row["state"],))
            continue
        _rewrite_stale_held(conn, row)
        out.append(v)
    return out


def _rewrite_stale_held(conn, row):
    held = json.loads(row["held"])
    if not held:
        return
    kept = {name: mode for name, mode in held.items()
            if _promise_is_good(row, name)}
    if kept != held:
        # if_held_was pins this write to the exact `held` text `row` was
        # read with, so it cannot land over a change made since — see
        # db.set_held's own docstring for what that would otherwise cost.
        db.set_held(conn, row["id"], kept, if_held_was=row["held"])


def strangers(snap, owners):
    """UI-shaped processes belonging to no turn.

    A run that does not go through xcq never touches the flock, so the acquire
    budget cannot see it: waiting for a lock nobody took returns
    immediately. This is the only mechanism that can.
    """
    found = []
    for proc in snap.values():
        if not procs.is_ui_shaped(proc):
            continue
        if procs.owner_of(proc.pid, snap, owners, marker=True) is None:
            found.append(proc)
    return found


def stranger_rows(found):
    """Strangers, shaped as running SHARED turns for sched.grants.

    "shared", not "exclusive" -- measured. sched.grants' rule 1 blocks
    *everything* behind a running exclusive row, so an exclusive-shaped
    stranger would also block shared jobs, contradicting the requirement that a
    shared job runs beside a stranger:

        stranger mode=exclusive -> waiting shared: []   waiting exclusive: []
        stranger mode=shared    -> waiting shared: [1]  waiting exclusive: []

    A shared-shaped row gives exactly the right semantics on its own: rule 3
    blocks a waiting exclusive whenever `running` is non-empty, regardless of
    what mode fills it, so an exclusive job still waits. A stranger holds the
    window server, not the machine -- which is a shared row's meaning, not an
    exclusive one's.

    Deliberately not a new scheduler rule either way: "the exclusive slot is
    occupied" is something sched already reasons about correctly, and adding
    budgets and special cases to that path is how it goes wrong. A stranger
    arrives as capacity already spent -- shaped as the kind of capacity that
    actually matches what it holds.
    """
    return [{"id": None, "mode": "shared", "kind": "stranger", "dd": None,
             "held": {}, "pid": p.pid, "command": p.command} for p in found]


_SNAPSHOT_THROTTLE = 1.0

# One pair, not two independent values: `snap` and `owners` are always
# refreshed together (see `_snapshot_and_owners`), because caching them
# separately would let one go stale relative to the other for no reason --
# the invariant this shape exists to keep.
_snapshot_cache = {"snap": None, "owners": None, "at": None}


def _reset_snapshot_cache():
    """Test isolation hook, not a production concern.

    Production has exactly one long-lived daemon process per XCQ_HOME, so a
    single module-level cache is correct there: nothing else ever shares it.
    The unit-test process runs many independent fake XCQ_HOMEs back to back
    inside one Python interpreter, fast enough that two tests can land
    inside the same one-second throttle window -- without this, a later
    test could silently reuse an earlier test's cached `snap`/`owners`,
    exactly the class of bug the (pid, started) identity elsewhere in this
    module exists to prevent. `TempHome.setUp` calls this for every test.
    """
    _snapshot_cache["snap"] = None
    _snapshot_cache["owners"] = None
    _snapshot_cache["at"] = None


def _snapshot_and_owners(conn):
    """The (snap, owners) pair for this tick's stranger check: taken fresh
    at most once a second, otherwise the cached pair from the last refresh.

    Safe despite being up to a second stale, because ownership here is keyed on
    (pid, started), never a bare pid: a stale reading cannot be fooled by a pid
    recycled in the interim, since the identity check against it either still
    matches the same live process or fails cleanly -- it never manufactures a
    false owner. That is what makes a throttled reading safe for "is somebody
    else using the machine" (coarse, monotone, non-destructive). It is NOT safe
    for a destructive question like "is this specific turn dead" -- a wrapper
    claimed after this reading was taken would read as absent from `snap` and
    so falsely dead. `dead_turn_reason` therefore re-confirms a candidate's
    start time immediately before retiring anything, rather than reuse this
    same cache for that purpose.

    The day someone simplifies `turn_owners` to a bare pid set, this comment
    is what should stop the throttle above from quietly becoming a
    correctness bug.

    `time.monotonic()`, not `time.time()` (a deliberate choice): this interval
    is never compared against anything outside itself (unlike
    `db.heartbeat`/`db.daemon_alive`, which trade timestamps with other
    processes through the database and so need the wall clock), so it should
    use the clock that can only ever move forward. A backwards step of the wall
    clock -- a manual `date`, or an NTP step rather than a slew -- would
    otherwise freeze `now - at` at a large negative number for the rest of that
    step, holding the cached pair well past its throttle window: reproduced
    with a mocked `time.time`, five consecutive calls all returning a snapshot
    taken 900s "in the future".
    """
    now = time.monotonic()
    at = _snapshot_cache["at"]
    if at is None or now - at >= _SNAPSHOT_THROTTLE:
        _snapshot_cache["snap"] = procs.snapshot()
        _snapshot_cache["owners"] = db.turn_owners(conn)
        _snapshot_cache["at"] = now
    return _snapshot_cache["snap"], _snapshot_cache["owners"]


def housekeep(conn, now=None):
    """Once a day, a bounded slice of the cleanup `xcq prune` does by hand.
    True while there is still work, so the next tick continues.

    When it is due, each call runs one batch of HOUSEKEEPING_BATCH of each
    pass: `db.prune` at `db.PRUNE_DAYS`, `env.json` removal for terminal
    rows, and `locks.sweep_unused` for dd lock files unused for as long. A pass
    that comes back short of a full batch is taken as out of work; once
    every pass is, the next run is HOUSEKEEPING_EVERY from now. Until then
    `due` stays where it was, so each tick takes the next batch.

    `due` lives in `meta`, not in this process, so a restart neither runs
    it early nor pushes it back. First sight seeds it a day out rather than
    now: the first run is a day after the first start, not at it. That day
    is for the lock sweep. An xcq process from before `acquire` re-checked
    its inode after flock does not make that check, and the first sweep
    should not run while one of those can still be waiting on a lock.

    Each pass runs in its own `try`: one that raises logs and counts as out
    of work, and the others still run. `due` moves a day on only once every
    pass is out of work, so while another pass still has work a failing pass
    is retried, and logged, on every tick; after that, once a day. A `due` more than a day ahead is pulled
    back to a day from now. The meta reads and writes (`db.get_meta`,
    `db.set_meta`) are not wrapped: a sqlite error there propagates to
    `tick`'s outer catch.
    """
    now = time.time() if now is None else now
    try:
        due = float(db.get_meta(conn, "housekeeping_due"))
    except (TypeError, ValueError):   # unset, or not a number
        due = None
    if due is None:
        _defer_housekeeping(conn, now)
        return False
    if due > now + HOUSEKEEPING_EVERY:
        # Further out than a deferral can put it: a clock that was ahead, or
        # a bad write. Pull it back rather than wait that long.
        _defer_housekeeping(conn, now)
        return False
    if now < due:
        return False
    batch = HOUSEKEEPING_BATCH
    more = False
    for name, run_pass in (("prune", _prune_pass), ("env.json", _env_pass),
                           ("lock sweep", _sweep_pass)):
        try:
            more = run_pass(conn, batch, now) or more
        except Exception as e:
            # A failed pass counts as out of work, so it cannot hold `due`
            # back, and it does not stop the passes after it.
            sys.stderr.write("xcq: housekeeping: %s failed: %r\n" % (name, e))
    if not more:
        _defer_housekeeping(conn, now)
    return more


def _prune_pass(conn, batch, now):
    return db.prune(conn, days=db.PRUNE_DAYS, limit=batch) >= batch


def _env_pass(conn, batch, now):
    """Remove terminal rows' env.json; True when a full batch made progress.

    A file that cannot be removed is logged and skipped. Only removals count
    as progress: a batch of nothing but stuck files would otherwise keep the
    pass busy forever.
    """
    envs = db.terminal_envs(conn, batch)
    removed = 0
    for job_id in envs:
        try:
            db.discard_env(job_id)
            removed += 1
        except OSError as e:
            sys.stderr.write("xcq: housekeeping: could not remove job #%d's"
                             " env.json: %s\n" % (job_id, e))
    return len(envs) >= batch and removed > 0


def _sweep_pass(conn, batch, now):
    swept = locks.sweep_unused(max_age=db.PRUNE_DAYS * 86400, limit=batch,
                               now=now)
    return len(swept) >= batch


def _defer_housekeeping(conn, now):
    db.set_meta(conn, "housekeeping_due", repr(now + HOUSEKEEPING_EVERY))


def tick(conn):
    _reap_zombies()
    # Whether the snapshot/ownership pass could possibly matter this tick.
    # sched.grants only ever appends ids drawn from `waiting`, so with nothing
    # waiting the result is [] for any `running` (or stranger) whatsoever --
    # provably free to skip, not a trade-off. Read here, above `reconcile`, so
    # the (possibly cached) pair sits where `reconcile` needs it: one snapshot
    # per tick, threaded through, true of the code and not only the intent.
    # Measured: an unconditional snapshot cost 25% of one core continuously at
    # the production poll, 100% at the test suite's -- the daemon is idle for
    # the overwhelming majority of its life, and this is what stops paying for
    # a `ps` of the whole machine every time nothing is happening.
    #
    # This read is *before* reconcile, which can occasionally make it stale
    # by one tick: reconcile can revoke a granted row back to waiting, and a
    # submitter can publish a staged row from an entirely different process
    # at any moment. Either could turn "idle" here into "not idle" a moment
    # later. Left to the next tick, a poll interval away -- the same
    # tolerance the throttle above already relies on, not a new one.
    pending = bool(db.by_state(conn, ("waiting", "granted", "running")))
    snap, owners = _snapshot_and_owners(conn) if pending else (None, None)
    reconcile(conn, snap=snap)
    # Only when there is a snapshot: a `running` row makes the tick
    # pending, so a turn the ceiling could fire on always has one.
    if snap is not None:
        enforce_ceiling(conn, snap)
    running = _views(conn, db.by_state(conn, ("granted", "running")))
    waiting = _views(conn, db.by_state(conn, ("waiting",)))
    occupied = (stranger_rows(strangers(snap, owners))
                if snap is not None else [])
    for job_id in sched.grants(waiting, running + occupied):
        db.grant(conn, job_id)
        job = db.get(conn, job_id)
        if job and job["state"] == "granted" and job["kind"] == "submit":
            spawn_submitted(conn, job)
    # Last, so no grant waits on it, and contained, so a failure there is
    # logged here rather than failing the tick, which `serve` would count
    # toward its exit.
    try:
        housekeep(conn)
    except Exception as e:            # noqa: BLE001
        sys.stderr.write("xcq: housekeeping failed: %r\n" % (e,))


def _single_instance():
    """The fd of the daemon lock, or None if another daemon holds it.

    flock again, for the same reason as everywhere else here: a second daemon
    granting turns in parallel with the first would hand the same slot out
    twice, and a pid file would leave that door open after a kill -9.
    """
    locks.make_root()
    fd = os.open(os.path.join(locks.home(), "daemon.lock"),
                 os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        os.close(fd)
        return None
    return fd


def session_type():
    """The launchd session this process runs in ("Aqua" for the GUI login
    session), or None when it cannot be told."""
    try:
        r = subprocess.run(["/bin/launchctl", "managername"],
                           stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                           universal_newlines=True, timeout=5)
    except Exception:                     # noqa: BLE001 — "can't tell"
        return None
    if r.returncode != 0:
        return None
    return r.stdout.strip() or None


def launched_outside_gui():
    """True when launchd started this daemon as our job in a session other
    than the GUI login session, where a UI job could not drive the UI.

    An unknown session type is not a refusal, and neither is a daemon that
    is not our launchd job (a test, `xcq daemon --foreground`).
    """
    if os.environ.get("XPC_SERVICE_NAME") != AGENT_LABEL:
        return False
    session = session_type()
    return session is not None and session != "Aqua"


def serve(poll=None):
    # Before the lock: a refused copy must not hold daemon.lock, or the
    # copy in the GUI session would find it taken and exit 0.
    if launched_outside_gui():
        sys.stderr.write(
            "xcq: not in the GUI login session (%s); UI jobs could not run "
            "here. Start it from a Terminal in the GUI session: "
            "brew services start xcq\n" % session_type())
        return 0
    locks.ensure_home()
    fd = _single_instance()
    if fd is None:
        sys.stderr.write("xcq: a daemon is already running for %s\n" % locks.home())
        return 0

    stop = {"now": False}

    def handle(_signum, _frame):
        stop["now"] = True

    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, handle)

    interval = poll_seconds() if poll is None else poll
    conn = db.connect()
    failures = 0
    first_failure = None
    while not stop["now"]:
        if not os.path.exists(xcq_bin()):
            # An upgrade deleted this version's files. Exit 1, not 0, so
            # launchd (KeepAlive SuccessfulExit=false) starts the installed
            # version.
            sys.stderr.write(
                "xcq: this daemon's own files are gone (an upgrade?); "
                "exiting 1 so launchd starts the installed version\n")
            return 1
        try:
            # The heartbeat is inside the same guard as the tick, not ahead
            # of it: it is one more statement that can raise (a full disk,
            # a busy-timeout db lock, a removed $XCQ_HOME), and letting it
            # raise unguarded would kill the daemon exactly the way the
            # try/except below exists to prevent.
            db.heartbeat(conn, os.getpid())
            tick(conn)
            failures = 0
            first_failure = None
        except Exception as e:            # noqa: BLE001 — see below
            # A daemon that dies on one malformed row stops granting turns for
            # every project on the machine. Log it and keep serving; the lock
            # still guarantees safety while this is broken.
            sys.stderr.write("xcq: tick failed: %r\n" % (e,))
            # ...unless it keeps failing. Then this process's state (its
            # connection, say) is the suspect, and the recovery is a
            # fresh process: exit 1, which launchd's KeepAlive restarts.
            failures += 1
            if first_failure is None:
                first_failure = time.monotonic()
            span = time.monotonic() - first_failure
            if failures >= FAIL_EXIT_COUNT and span >= FAIL_EXIT_SECONDS:
                sys.stderr.write(
                    "xcq: %d consecutive tick failures over %.1fs; "
                    "exiting 1 for a fresh start\n" % (failures, span))
                return 1
        time.sleep(interval)
    return 0
