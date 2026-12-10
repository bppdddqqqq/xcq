"""From a granted turn to an exit code.

Both front ends end here: `xcq run` once the daemon grants its turn, and
`xcq exec <id>`, which is what the daemon spawns for a submitted job. One
code path means a submitted job is a wrapper like any other — it takes its
own locks, reaps its own process group on every exit path, and writes its own
outcome. The daemon is its parent and nothing more; killing the daemon
neither releases the lock nor loses the result.

This is what keeps the scheduler off the correctness path: a bug up there can
waste time, but the thing that admits a job to the window server is still
flock(2), taken here, held for exactly as long as the job runs.
"""

import json
import os
import signal
import sys
import time

from . import daemon, db, locks, procs

ACQUIRE_GRACE_DEFAULT = 60.0

# Never signalled, whatever the ownership walk says. `testmanagerd` and
# `CoreSimulatorService` are launchd-owned and shared by every test run on
# the machine, so killing one is not cleanup -- it is restarting shared
# infrastructure underneath whoever else is currently using it. A wedged
# `testmanagerd` stays a human `kill -9`.
#
# **This is a belt on top of the ownership walk, not the mechanism.** What
# actually keeps these two out of the target set is that neither is ever a
# descendant of a wrapper (both are launchd's children, ppid 1) and neither
# carries `XCQ_TURN` (`ps eww` prints no environment for a hardened Apple
# binary), so `procs.owned_by_turn` does not return them in the first
# place. The list below exists for the day one of those two facts stops
# being true -- an Xcode release that routes one of them through a helper
# this project happens to have started, say -- and the failure it prevents
# is bad enough to be worth a check that does nothing today.
#
# A plain substring match, not a tokenised or basename one, and that is the
# deliberate direction to be wrong in here: over-matching costs a missed
# reap (a process left running, i.e. today's behaviour), while
# under-matching costs killing shared infrastructure under another run.
NEVER_REAPED = ("testmanagerd", "CoreSimulatorService")


def acquire_grace():
    """How long a granted job may wait for the lock itself.

    Separate from --wait-timeout, which bounds the wait for a *turn*: once
    the daemon has granted, a brief block on the lock beats abandoning the
    grant. But it must still be finite. A foreign holder — an older xcq, a
    manual flock, a leaked lock — is not in the queue and the daemon cannot
    see it, and an unbounded wait here turns the suite's own "fails in five
    seconds instead of hanging forever" guarantee into a hang.
    """
    try:
        return float(os.environ.get("XCQ_ACQUIRE_TIMEOUT") or ACQUIRE_GRACE_DEFAULT)
    except ValueError:
        return ACQUIRE_GRACE_DEFAULT


def reap_grace():
    """How long a reaped process gets between TERM and KILL.

    Derived from `locks.POLL_SECONDS`, and deliberately not a new knob: the
    timeout set is closed (`XCQ_POLL`, `XCQ_GRANT_TIMEOUT`,
    `XCQ_ACQUIRE_TIMEOUT`, `XCQ_START_TIMEOUT`, `CONNECT_TIMEOUT`,
    `--wait-timeout`) and a sixth would have to be explained to whoever
    tunes it.

    Ten polls is 2.0s at the default, which is exactly the budget
    `locks._wait_briefly` already gives the process-group kill in the same
    release path -- the same grace, expressed as a
    multiple of the poll rather than as a second hard-coded 2.0.
    """
    return locks.POLL_SECONDS * 10


def signal_if_still(pid, started, sig):
    """Signal this pid only if it is still the same process. True if sent.

    The target set comes from a `ps` snapshot, which is not atomic and is
    already stale by the time anything acts on it. Between the snapshot and
    the `kill` the process can exit and its pid be handed to something
    unrelated -- and this function is the one place in the codebase that
    would then send a signal to a stranger's process. So the
    identity rule (a process is `(pid, started)`, never a bare pid) is
    re-asserted immediately before *every* signal, against a fresh targeted
    `ps` rather than against the snapshot that chose the target.

    Re-checked before the KILL as well as before the TERM, not only once at
    the start: the KILL is separated from the snapshot by the whole
    `reap_grace()` window, so its exposure is thousands of times wider than
    the TERM's -- and a process that exits during the grace, which is the
    *expected* outcome of the TERM, is precisely when its pid becomes
    available for reuse.

    This narrows the window to the gap between `ps` returning and `kill`
    being made; it cannot close it, because POSIX offers no way to signal
    a `(pid, started)` pair atomically. Stated rather than hidden.

    Public rather than `_`-prefixed because `cli.cmd_cancel` calls it too: a
    bare `SIGTERM` to a stored `wrapper_pid` would have the widest exposure in
    the codebase, since the pid on a wedged `running` row can be hours old
    where this function's targets are at most a `ps` round-trip old. The only
    bare pid `cmd_cancel` signals is a `granted` run-kind row's `client_pid`,
    which no column records a start time for and whose grant
    `XCQ_GRANT_TIMEOUT` revokes within seconds (see there).

    **There is a second, independent residual, and it is in the identity
    rule itself rather than in this function's timing.** `ps lstart` is a
    ctime string with **one-second** granularity ("Tue Sep  8 23:22:55
    2026"), so `(pid, started)` cannot distinguish a pid from a pid reused
    *within the same second*: both readings are the same pair, and no
    amount of re-checking closes that. It needs the pid counter to wrap
    all the way round between two `ps` calls a fraction of a second apart,
    so it is vanishingly unlikely -- but this is the identity rule
    at its sharpest point, immediately before a `kill`, and the rule is
    "no bare pids", not "identity is exact". Closing it would mean a
    higher-resolution start time than `ps` reports.
    """
    if procs.pid_started(pid) != started:
        return False
    try:
        os.kill(pid, sig)
    except OSError:
        # Gone between the check and the call, or not ours to signal.
        return False
    return True


def reap_turn(job_id, pid, started=None):
    """Kill what this turn still owns, and return the pids it signalled.

    Called from `run_claimed`'s `finally` **after** the lock has been
    released -- see the call site for why the ordering is load-bearing.

    `locks.spawn` already kills the job's process group, TERM then KILL, on
    every exit path. What that misses is a child that called `setsid` and
    left the group, which then keeps whatever it was holding for as long as
    it likes. This closes that gap, using `procs.owned_by_turn` -- read its
    docstring before changing anything here, because the ancestry half of
    ownership is measurably empty at this moment and the marker half is
    what actually does the work.

    `started` may be None, meaning "read this wrapper's own start time out
    of the snapshot I am about to take": the caller is the wrapper itself,
    so asking it to pay a separate `ps` for an identity this function is
    about to have in front of it would be both slower and one more window
    for the two readings to disagree.

    TERM first, then KILL only for what is still there after
    `reap_grace()`. A process holding a derived-data tree or a window
    deserves the chance to unwind; one that ignores TERM is exactly the
    kind that must not outlive its lock.
    """
    snap = procs.snapshot()
    if started is None:
        started = procs.started_of(pid, snap)
        if started is None:
            # The wrapper cannot find itself in its own snapshot. Nothing
            # can be attributed to a turn whose identity is unknown, and
            # guessing here would mean signalling on a weaker basis than
            # ownership -- so reap nothing and say so by returning nothing.
            return []
    owned = procs.owned_by_turn(job_id, pid, started, snap)

    targets = {}
    for target, target_started in owned.items():
        proc = snap.get(target)
        if proc is None:
            continue
        if any(name in proc.command for name in NEVER_REAPED):
            continue
        targets[target] = target_started

    signalled = [t for t in sorted(targets)
                 if signal_if_still(t, targets[t], signal.SIGTERM)]
    if not signalled:
        return []

    deadline = time.time() + reap_grace()
    while time.time() < deadline:
        if not any(procs.pid_started(t) == targets[t] for t in signalled):
            return signalled
        time.sleep(locks.POLL_SECONDS / 4)
    for t in signalled:
        signal_if_still(t, targets[t], signal.SIGKILL)
    return signalled


def wait_for_a_free_slot(conn, deadline, mode):
    """Hold an exclusive job until no stranger holds the window server.

    Returns **the strangers still holding it** -- an empty list means the
    slot came free and the caller may proceed, a non-empty one means the
    deadline expired and names exactly what it expired behind.

    Returning the list rather than a bool is what lets the caller *say*
    why it gave up, and it closes three things at once. Returning a bool
    would force `run_claimed` to take a **second** `procs.snapshot()` +
    `db.turn_owners()` of its own to find out who to blame -- ~43ms of
    duplicate work, and a race: a stranger that exited in between left the
    caller with nothing to name and it degraded the message to a bare "a
    stranger". The list this loop last saw is the honest answer to "what
    were you waiting for", and it cannot come back empty when the wait
    actually failed.

    The daemon will not grant into a busy machine, but a stranger can appear in
    the window between the grant and this acquire, and this is the process that
    would collide. Bounded by the caller's existing deadline -- no new budget:
    the acquire budget already bounds "we were granted but cannot proceed", and
    a stranger is exactly that case.

    A shared job returns `[]` immediately: a stranger holds the window server,
    not the machine, and queuing a shared job behind one would be worse than
    no check at all.

    Takes its own fresh `procs.snapshot()` rather than the daemon's -- that one
    is throttled to 1s and skipped whenever nothing is waiting or running, so
    it can be stale by exactly the window this function exists to close.

    `deadline=None` means unbounded, spelled exactly as `locks.acquire`
    spells it, and that consistency is the argument rather than a
    preference. `run_claimed` hands the *same* `deadline` object to this
    function and then to `locks.acquire`; if the two disagreed about what
    `None` means, one call would bound the wait and the next would not,
    inside a single function, for a single caller-supplied value.

    A bare `time.time() >= deadline` would raise
    `TypeError: '>=' not supported between instances of 'float' and
    'NoneType'` the moment a stranger is actually present. Production never
    passes None (`cmd_run` and `cmd_exec` both compute one), but
    `xcqlib-test.py` calls `run_claimed` without a deadline, so the unit
    suite would error whenever any UI-shaped process was running on the
    machine: a suite that gates a merge, failing precisely when the machine
    is doing its job. Hence the explicit `is not None` test below.
    """
    if mode != "exclusive":
        return []
    while True:
        found = daemon.strangers(procs.snapshot(), db.turn_owners(conn))
        if not found:
            return []
        if deadline is not None and time.time() >= deadline:
            return found
        time.sleep(locks.POLL_SECONDS)


def run_claimed(conn, job, caffeinate=True, env=None, deadline=None):
    """Take this job's locks, run it, and return its exit status.

    The job must already be `running` — i.e. the caller claimed the grant.
    Locks are taken derived-data first, then machine, which is the lock layer's
    order and the reason a job waiting on the machine-wide lock is never
    already holding a worktree's tree.

    `held` is trusted, not verified; it must name only locks a **live**
    ancestor holds. A stale `machine` entry makes this function skip the
    acquire and run the job unlocked. `xcq run` records
    `locks.held_by_ancestors()`, which is true at run time; a submitted job
    records `{}`, because its submitter may have exited before the daemon
    ever spawns it.

    `deadline` bounds the acquire itself, separately from any turn the
    caller already waited for — the daemon granting a turn says nothing
    about a lock it cannot see, held by something outside the queue
    entirely. `locks.acquire` reports that by calling `sys.exit`, which is
    caught here and turned into the same "lost, with a reason" shape the
    refusal path above already uses, rather than letting the wrapper's
    process actually exit mid-job with the row left `running` forever.
    """
    argv = json.loads(job["argv"])
    held = json.loads(job["held"])
    base = dict(os.environ if env is None else env)

    wanted = []
    if job["dd"]:
        name, real = locks.dd_lock_name(job["dd"])
        wanted.append((name, True, "exclusive", "derived data " + real))
    exclusive = job["mode"] == "exclusive"
    wanted.append(("machine", exclusive, job["mode"], job["mode"]))

    # The daemon will not grant an exclusive turn into a machine a foreign UI
    # run is already using, but a stranger can still appear in the window
    # between that grant and the acquire below -- this wrapper is the
    # process that would actually collide, so it re-checks with its own
    # fresh snapshot. Bounded by the same `deadline` the acquire loop uses,
    # not a new budget: that budget already means "granted but cannot
    # proceed", which a stranger holding the window server is exactly.
    #
    # Three things this block must get right, all of them provided by
    # `wait_for_a_free_slot` returning the strangers it last saw instead
    # of a bool:
    #
    #   - **It must write to stderr.** Every sibling refusal in this
    #     function announces itself; a reason left only in a database
    #     column `xcq status` never prints, on a row that is terminal by
    #     then and so not even listed without `--all`, would mean exiting
    #     75 in silence. A silent block is not acceptable, and naming what
    #     is blocking is the highest-value part of the stranger design.
    #   - **It must not render a stranger's raw argv.** A stranger's
    #     command is uncontrolled input, and here the string is
    #     *persisted* to `reason` and re-emitted by `status --json`, where
    #     a control character would outlive the process that supplied it.
    #     `procs.display_command` is the sanitiser.
    #   - **It must not take a second `procs.snapshot()`** right after the
    #     one the wait loop just took -- ~43ms of duplicate work, and a
    #     race that would degrade the message to a bare "a stranger"
    #     whenever the blocker exited in between, which is exactly the
    #     moment the operator most needs to know what had been holding the
    #     slot.
    blocking = wait_for_a_free_slot(conn, deadline, job["mode"])
    if blocking:
        first = blocking[0]
        who = "pid %d (%s)" % (first.pid,
                               procs.display_command(first.command))
        if len(blocking) > 1:
            who += " and %d other stranger%s" % (
                len(blocking) - 1, "" if len(blocking) == 2 else "s")
        verdict = "%s still held the window server" % who
        sys.stderr.write("xcq: %s\n" % verdict)
        db.mark(conn, job["id"], "lost", verdict)
        return locks.EX_TEMPFAIL

    fds, holder_files, taken = [], [], dict(held)
    try:
        for name, want_ex, mode_name, describe in wanted:
            verdict = locks.reentrancy(name, want_ex, held)
            if verdict == "skip":
                continue
            if verdict != "acquire":
                sys.stderr.write("xcq: %s\n" % verdict)
                db.mark(conn, job["id"], "lost", verdict)
                return locks.EX_USAGE
            try:
                fds.append(locks.acquire(name, want_ex, deadline, describe))
            except SystemExit:
                db.mark(conn, job["id"], "lost",
                        "could not take the lock in time")
                return locks.EX_TEMPFAIL
            holder_files.append(
                locks.write_holder(name, mode_name, job["label"], argv))
            taken[name] = mode_name

        if caffeinate:
            locks.keep_awake()

        inherited = locks.held_all_from(base)
        inherited[locks.lock_root()] = taken
        base["XCQ_HELD"] = json.dumps(inherited, sort_keys=True)
        base["XCQ_TURN"] = str(job["id"])
        base["PWD"] = job["cwd"]
        return locks.spawn(argv, base, cwd=job["cwd"])
    finally:
        for p in holder_files:
            locks._unlink(p)
        for fd in fds:
            os.close(fd)
        # Last, after the lock fds are closed and the lock is therefore
        # actually released -- not before.
        #
        # Be precise about what that buys, because the obvious answer is
        # wrong: it does NOT let the next job in the queue start sooner.
        # `db.finish` runs after `run_claimed` returns (`cli.py`, in
        # `cmd_run` and `cmd_exec`), so this row stays `running` for the
        # whole reap either way and `sched.grants` blocks behind it
        # whichever order these two lines are in. The queue waits out this
        # cleanup regardless.
        #
        # What it buys is that the **flock itself** is free during the
        # reap -- and with it `locks.probe("machine")`, which is what
        # `xcq status`'s `machine:` line reads and what any non-queue
        # holder (an older xcq, or a manual flock(1)) contends for.
        # No script shipped with xcq takes the flock directly; they all
        # reach it through `xcq run`. Typical cost of the reap: ~60ms on an
        # ordinary job, ~2s for a child that ignores SIGTERM. Holding a
        # machine-wide exclusive lock for two extra seconds against
        # everything outside the queue, to do work that needs no lock at
        # all, is the thing this ordering avoids.
        #
        # `os.getpid()` is this turn's wrapper by construction: it is the
        # same process that recorded `wrapper_pid` in `cli.claim_turn`, and
        # reading it here rather than trusting `job["wrapper_pid"]` means
        # the reaper cannot be pointed at a pid this process is not.
        #
        # Best effort, on `locks.keep_awake`'s argument one level up: this
        # runs in a `finally`, so an OSError escaping it (a `ps` that will
        # not exec, a signal refused in a way `signal_if_still` does not
        # already swallow) would replace this function's return value with
        # a traceback and leave a job that actually completed with its row
        # still `running` -- trading a process left alive for a wedged turn,
        # which is worse. Narrowed
        # to OSError rather than blanket: a TypeError here is a bug in
        # this file and should be loud.
        try:
            reap_turn(job["id"], os.getpid())
        except OSError as e:
            sys.stderr.write("xcq: could not reap the turn's processes: %s\n"
                             % e)
