"""Argument parsing and subcommands. The lock itself lives in locks.py."""

import json
import math
import os
import signal
import sys
import time

import xcqlib
from . import daemon, db, gitinfo, procs, runner
from .locks import (
    EX_TEMPFAIL,
    EX_USAGE,
    dd_lock_name,
    describe_holder,
    held_by_ancestors,
    held_by_suffix,
    home,
    keep_awake,
    live_holders,
    probe,
    reentrancy,
    spawn,
)

EX_CONFIG = 78       # sysexits.h — the on-disk state is not one this checkout reads


# The reason `cmd_run` stores when one of `_HANDLED` arrives after the claim
# and before the job is started, unless the row already carries one.
INTERRUPTED_BEFORE_START = "interrupted before the job started"

# The signals `cmd_run` answers by cancelling the row and exiting
# 128 + signum, from the first handler swap until `locks.spawn` forwards
# them to the job instead. That swap comes just after `db.enqueue`: between
# the two a signal still gets its original handling and the row stays
# `waiting`, for the daemon to find dead. SIGHUP is covered only when it is
# not already ignored, as it is under nohup.
_HANDLED = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)


class _Interrupted(BaseException):
    """One of `_HANDLED` after the claim, before the job started; args[0]
    is the signal. BaseException so no `except Exception` on the way
    swallows it."""


def _swap_handlers(pairs):
    """Install (signum, handler) pairs; return the previous pairs.

    `_HANDLED` is blocked while the handlers change, so no window opens
    between two installs in which one signal has the new handler and
    another the old. A signal that arrives meanwhile stays pending until
    the caller's mask is back, and is then delivered to the handler just
    installed: CPython runs it inside the `pthread_sigmask` call that
    unblocks it, so whatever that handler raises comes out of this
    function instead of the previous pairs. The mask is per thread, and
    `cmd_run` has only the main one.

    The caller's mask is read before anything is blocked, and the block is
    inside the `try`: a signal that arrived just before the block has its
    handler run inside the blocking call, and if that raises, the
    `finally` must still have a mask to put back.
    """
    mask = signal.pthread_sigmask(signal.SIG_BLOCK, [])
    try:
        signal.pthread_sigmask(signal.SIG_BLOCK, _HANDLED)
        return [(sig, signal.signal(sig, handler)) for sig, handler in pairs]
    finally:
        signal.pthread_sigmask(signal.SIG_SETMASK, mask)


# --- run --------------------------------------------------------------------


def usage(msg=None):
    if msg:
        sys.stderr.write("xcq: %s\n" % msg)
    sys.stderr.write(
        "usage: xcq run (--shared | --exclusive) [--dd PATH] [--label TEXT]\n"
        "               [--wait-timeout SECONDS] [--no-caffeinate] -- COMMAND [ARG...]\n"
        "       xcq submit (--shared | --exclusive) [--dd PATH] [--label TEXT]\n"
        "                  [--coalesce-key KEY] [--no-coalesce] -- COMMAND [ARG...]\n"
        "       xcq wait [--timeout SECONDS] (ID... | --all)\n"
        "       xcq log [-f] ID\n"
        "       xcq cancel [--force] (ID... | --all)\n"
        "       xcq status [--json] [--all]\n"
        "       xcq prune [--days N]\n"
        "       xcq daemon --foreground\n"
        "       xcq --version\n"
        "\n"
        "--wait-timeout bounds only the wait for a turn from the queue; once\n"
        "the daemon grants it, xcq still blocks briefly to take the lock\n"
        "itself, and that part is not counted against the timeout. A turn can\n"
        "only ever arrive on a daemon tick, so the wait is floored at a few\n"
        "ticks — --wait-timeout 0 does not mean 'try once', it means 'give\n"
        "the daemon its first chance to answer'.\n"
        "\n"
        "xcq wait's --timeout is a separate, finite budget from any job's own\n"
        "--wait-timeout: it bounds how long `wait` itself blocks for an\n"
        "answer, never how long the job waited for its turn.\n"
        "\n"
        "cancel --force is not a stronger cancel: on a running job it does\n"
        "less, not more. It never signals anything. It retires the row only\n"
        "when the turn's own wrapper is provably gone (dead, no live\n"
        "descendants, and the machine lock free) and otherwise refuses,\n"
        "exit 75, leaving the job running untouched — the escape hatch for\n"
        "a wedged row, which would otherwise need the queue's SQLite edited by\n"
        "hand. --force takes explicit job ids only, never --all.\n"
    )
    sys.exit(EX_USAGE)


def parse_run(argv):
    """Hand-rolled because argparse cannot cleanly separate our flags from the
    job's own, and the job's flags must reach it untouched."""
    if "--" not in argv:
        usage("run needs a -- before the command")
    split = argv.index("--")
    flags, command = argv[:split], argv[split + 1:]
    if not command:
        usage("no command given after --")

    opts = {
        "exclusive": None,
        "dd": None,
        "label": None,
        "wait_timeout": None,
        "caffeinate": True,
    }
    i = 0
    while i < len(flags):
        a = flags[i]
        if a == "--exclusive":
            if opts["exclusive"] is not None:
                usage("--shared and --exclusive are mutually exclusive")
            opts["exclusive"] = True
        elif a == "--shared":
            if opts["exclusive"] is not None:
                usage("--shared and --exclusive are mutually exclusive")
            opts["exclusive"] = False
        elif a == "--no-caffeinate":
            opts["caffeinate"] = False
        elif a in ("--dd", "--label", "--wait-timeout"):
            i += 1
            if i >= len(flags):
                usage("%s needs a value" % a)
            if a == "--wait-timeout":
                try:
                    opts["wait_timeout"] = float(flags[i])
                except ValueError:
                    usage("--wait-timeout needs a number of seconds")
            else:
                opts[a[2:]] = flags[i]
        else:
            usage("unknown option %s" % a)
        i += 1

    if opts["exclusive"] is None:
        usage("one of --shared or --exclusive is required")
    return opts, command


def wanted_locks(opts):
    """The locks a job needs, in lock order: derived data, then machine."""
    wanted = []
    if opts["dd"]:
        name, real = dd_lock_name(opts["dd"])
        wanted.append((name, True, "exclusive", "derived data " + real))
    mode = "exclusive" if opts["exclusive"] else "shared"
    wanted.append(("machine", opts["exclusive"], mode, mode))
    return wanted


def fully_covered(opts, held):
    """Does an ancestor already hold every lock this job wants?

    Then it never enters the queue: no row, no turn, no daemon needed. This is
    the lock layer's behaviour and it has to stay, because the alternative is a
    job queueing for a lock its own parent holds — which is the deadlock
    XCQ_HELD exists to prevent.
    """
    return all(reentrancy(name, ex, held) == "skip"
               for name, ex, _mode, _desc in wanted_locks(opts))


def _grant_window():
    """The shortest wait that can possibly produce a grant.

    A turn arrives on a daemon tick, so a literal `--wait-timeout 0` would
    expire before the daemon could ever answer. Zero would otherwise mean "try
    the lock once"; under the queue the honest reading is "give the daemon one
    chance to answer", so every deadline is floored at a few ticks.
    """
    return 4 * daemon.poll_seconds() + 0.5


def _deadline(wait_timeout):
    if wait_timeout is None:
        return None
    return time.time() + max(wait_timeout, _grant_window())


def await_turn(conn, job_id, deadline):
    """Block until this job is granted, cancelled, or out of time.

    Also re-checks that a daemon is still serving this root on every poll.
    `ensure_daemon` only runs once, before enqueue; without this, a daemon
    that dies mid-wait strands a client with no --wait-timeout waiting
    forever on a machine that is, in fact, completely idle — nothing is
    left to grant it a turn. Re-entering `ensure_daemon` here is not the
    forbidden fallback: it still never takes the lock without a daemon,
    it either gets one running again or exits 69, same as the first call.
    """
    announced = False
    # Measured from entry to this wait, not from the announce: the caller's
    # own budget began no later than this call, and the announce can come
    # later than the first poll (a dead daemon is restarted in between,
    # which can take many seconds).
    began = time.time()
    while True:
        row = db.get(conn, job_id)
        if row["state"] == "granted":
            # Only a client that said "queued as #N" says how long that
            # took, so a caller killed later by its own tool ceiling can see
            # how much of its budget went to the queue. An immediate grant
            # has nothing to add. Nothing parses this line.
            if announced:
                sys.stderr.write("xcq: #%d granted after %ds\n"
                                 % (job_id, time.time() - began))
            return "granted"
        if row["state"] in db.TERMINAL:
            return "cancelled"
        if deadline is not None and time.time() >= deadline:
            db.mark(conn, job_id, "cancelled", "the wait timed out")
            return "timeout"
        if not db.daemon_alive(conn):
            daemon.ensure_daemon(conn)
        if not announced:
            position = len(db.by_state(conn, ("waiting",)))
            sys.stderr.write(
                "xcq: queued as #%d (%d waiting)%s\n"
                % (job_id, position, _stranger_wait_suffix(conn)))
            announced = True
        time.sleep(0.1)


def _cancel_unreadable_start(conn, job_id):
    """Cancel a job whose wrapper cannot record a full identity; always False.

    A turn claimed without this process's start time would own nothing and
    could never be retired, so the job is not claimed at all.
    """
    reason = "could not read this process's start time from ps"
    db.mark(conn, job_id, "cancelled", reason)
    sys.stderr.write("xcq: %s\n" % reason)
    return False


def claim_turn(conn, job_id, deadline):
    """Wait for a turn and claim it; False means give up, not run twice.

    A `db.claim` failure means the grant was revoked out from under us
    between `await_turn` seeing it and this call — queueing again is the
    only safe response, since the alternative is running a turn we no
    longer actually hold.

    This process's own start time is read once, before the loop: it is the
    same process — and so the same start time — on every retry, and asking
    again per iteration would only cost more without changing the answer.
    `procs.pid_started`, not `procs.snapshot`, because this already knows
    the one pid it means (its own) — the whole-table read is for a caller
    that has to walk ancestry, which this does not.
    """
    wrapper_started = procs.pid_started(os.getpid())
    if wrapper_started is None:
        return _cancel_unreadable_start(conn, job_id)
    while True:
        verdict = await_turn(conn, job_id, deadline)
        if verdict == "timeout":
            sys.stderr.write("xcq: gave up waiting for a turn%s\n"
                             % _stranger_wait_suffix(conn))
            return False
        if verdict == "cancelled":
            row = db.get(conn, job_id)
            sys.stderr.write("xcq: job #%d was %s (%s)\n"
                             % (job_id, row["state"], row["reason"] or "-"))
            return False
        if db.claim(conn, job_id, os.getpid(), wrapper_started):
            return True
        # The grant was revoked under us; queue again rather than run twice.


def _report_cancel(conn, job_id):
    """Say why a cancelled row ended, once `db.finish` has recorded it.

    A run ended by the daemon's ceiling exits 143, which looks exactly like
    a kill from outside; the stored reason is what tells them apart. Silent
    for a row that was not cancelled or has no reason. The reason is
    sanitised like a stranger's argv, since a stored reason can carry
    arbitrary text.
    """
    row = db.get(conn, job_id)
    if row is None or not row["cancel_requested"] or not row["reason"]:
        return
    sys.stderr.write("xcq: #%d ended: %s\n"
                     % (job_id, procs.display_command(row["reason"])))


def cmd_run(argv):
    """Take a turn from the queue daemon, then run the job.

    `--wait-timeout` bounds only the wait for a *turn* (`await_turn`). Once
    the daemon has granted one, `runner.run_claimed` still blocks on the
    underlying flock(2) itself — a grant already means the daemon believes
    the lock is ours to take, so abandoning it there would waste the turn —
    but that second wait is bounded too, by `runner.acquire_grace()`
    (`XCQ_ACQUIRE_TIMEOUT`, 60s by default): the daemon can only see jobs in
    its own queue, and a foreign holder — an older xcq, a manual flock, a
    leaked lock — is invisible to it, so an unbounded second wait would let
    exactly that hang `xcq run` forever.
    """
    opts, command = parse_run(argv)
    label = opts["label"] or os.path.basename(command[0])
    held = held_by_ancestors()

    if fully_covered(opts, held):
        if opts["caffeinate"]:
            keep_awake()
        return spawn(command, os.environ.copy())

    for name, want_ex, _mode, _desc in wanted_locks(opts):
        verdict = reentrancy(name, want_ex, held)
        if verdict not in ("skip", "acquire"):
            sys.stderr.write("xcq: %s\n" % verdict)
            return EX_USAGE

    conn = db.connect()
    daemon.ensure_daemon(conn)
    info = gitinfo.describe(os.getcwd())
    job_id = db.enqueue(
        conn, mode="exclusive" if opts["exclusive"] else "shared", kind="run",
        argv=command, cwd=os.getcwd(), label=label,
        dd=(dd_lock_name(opts["dd"])[1] if opts["dd"] else None),
        held=held, client_pid=os.getpid(), repo=info["repo"],
        branch=info["branch"], commit_sha=info["commit_sha"],
        dirty=info["dirty"])
    # Deadline starts here, not before connect/ensure_daemon/gitinfo: those
    # can themselves cost real time (a kickstart plus its start budget, four
    # git subprocesses), and none of it is time this job spent waiting for
    # a turn.
    deadline = _deadline(opts["wait_timeout"])

    def bail(_signum, _frame):
        try:
            db.mark(conn, job_id, "cancelled", "interrupted while waiting")
        except Exception:
            pass  # sys.exit below must still run — 130, not a traceback
        sys.exit(128 + _signum)

    # The row is `running` from the claim, and run_claimed's acquire wait
    # can last up to `runner.acquire_grace()`. Without a handler there,
    # Ctrl-C raised KeyboardInterrupt out of that wait: a traceback, and a
    # row left `running` for the daemon to find dead. This handler replaces
    # `bail` as soon as the claim succeeds and stays until `locks.spawn`
    # replaces it with its own forwarding, so it covers the stranger wait
    # (`wait_for_a_free_slot`), the lock waits, `write_holder`,
    # `keep_awake`, and `spawn` up to its `signal.signal` calls; on the
    # refusal paths, where `spawn` never runs, it also covers `db.finish`
    # and `_report_cancel` below. Not `bail`: its SystemExit would be
    # caught by run_claimed's own `except SystemExit` around the acquire
    # and turned into "lost, exit 75". _Interrupted passes through that,
    # and run_claimed's `finally` still runs on the way out.
    #
    # `keep_reason=True`: a cancel or the daemon's run ceiling reaches this
    # wrapper as SIGTERM after `request_cancel` has stored its reason, and
    # that reason is the one to keep. `_report_cancel` prints it here,
    # because the `_report_cancel` after `db.finish` is not reached.
    #
    # It raises only while `armed`, and disarms as it raises. `cmd_run`
    # disarms it too, once the job's work has returned, still inside the
    # `try` that catches `_Interrupted`. Where `spawn` never replaced it,
    # this handler is still installed when the `finally` begins, and an
    # `_Interrupted` raised there would escape as a traceback. Disarmed, it
    # still marks the row (`db.mark` never moves a terminal one) but prints
    # nothing, since the `_report_cancel` that matters has run, and returns.
    armed = True

    def interrupted(signum, _frame):
        nonlocal armed
        try:
            db.mark(conn, job_id, "cancelled", INTERRUPTED_BEFORE_START,
                    keep_reason=True)
            if armed:
                _report_cancel(conn, job_id)
        except Exception:
            pass  # an armed handler must still raise below
        if armed:
            armed = False
            raise _Interrupted(signum)

    # Every handler change goes through `_swap_handlers`, and `bail` gives
    # way to `interrupted` directly, never to the originals in between: a
    # signal in `handled` never meets Python's own handling (a
    # KeyboardInterrupt traceback, or death by SIGTERM or SIGHUP with the
    # row left as it was) from here until `spawn` forwards it or the
    # `finally` restores the originals. That restore means a caller in this
    # process (the unit tests) is not normally left with `bail` or
    # `interrupted` installed. It does not cover every way out. A SIGHUP
    # that was ignored on entry is never swapped or restored, so
    # `spawn`'s forwarder can stay on it. And `bail` can fire with no
    # restore to follow: a signal during the first swap runs it as the swap
    # ends, before the `try`, and one arriving at the `finally`'s entry
    # runs it just before the restore; either way the process exits with
    # `bail` still installed.
    #
    # A SIGHUP already ignored here, as under nohup, is left alone: never
    # swapped, never restored. The job then inherits the ignore, and a
    # hangup cancels nothing; once `spawn` runs, its forwarder passes the
    # hangup to a job that ignores it. SIGINT and SIGTERM are taken over
    # even when ignored.
    handled = [sig for sig in _HANDLED
               if not (sig == signal.SIGHUP
                       and signal.getsignal(sig) == signal.SIG_IGN)]
    old = _swap_handlers([(sig, bail) for sig in handled])
    try:
        if not claim_turn(conn, job_id, deadline):
            return EX_TEMPFAIL
        _swap_handlers([(sig, interrupted) for sig in handled])
        job = db.get(conn, job_id)
        # Deliberately not max()'d with --wait-timeout: the two budgets are
        # independent. A caller willing to queue for five minutes has said
        # nothing about how long they want to sit on a granted turn against
        # a lock the daemon cannot see — coupling them would let a generous
        # --wait-timeout silently extend how long a foreign holder can
        # block. The worst case is the sum of the two, not their max.
        acquire_deadline = time.time() + runner.acquire_grace()
        rc = runner.run_claimed(conn, job, caffeinate=opts["caffeinate"],
                                deadline=acquire_deadline)
        db.finish(conn, job_id, rc)
        _report_cancel(conn, job_id)
        # A signal before this line is caught below and exits 128 + signum.
        # After it the handler in place does not raise: it is disarmed, or
        # on the real success path `spawn`'s forwarder. A SIGINT still
        # pending at the final restore is the exception: it reaches Python's
        # default handler and raises KeyboardInterrupt after the restore.
        armed = False
        return rc
    except _Interrupted as e:
        return 128 + e.args[0]
    finally:
        _swap_handlers(old)


# --- submit / exec -----------------------------------------------------------


def parse_submit(argv):
    """Like parse_run, plus the coalescing flags and minus --wait-timeout.

    A submitted job is not waited on by the submitter, so a wait timeout
    would have nothing to time out.
    """
    if "--" not in argv:
        usage("submit needs a -- before the command")
    split = argv.index("--")
    flags, command = argv[:split], argv[split + 1:]
    if not command:
        usage("no command given after --")

    opts = {"exclusive": None, "dd": None, "label": None,
            "coalesce_key": None, "coalesce": True}
    i = 0
    while i < len(flags):
        a = flags[i]
        if a == "--exclusive":
            if opts["exclusive"] is not None:
                usage("--shared and --exclusive are mutually exclusive")
            opts["exclusive"] = True
        elif a == "--shared":
            if opts["exclusive"] is not None:
                usage("--shared and --exclusive are mutually exclusive")
            opts["exclusive"] = False
        elif a == "--no-coalesce":
            opts["coalesce"] = False
        elif a == "--no-caffeinate":
            # A submitted job is the unattended case,
            # exactly when the sleep assertion must be held — accepting
            # this flag and silently ignoring it was the worst of the
            # three options (silent no-op, honour it, or reject it).
            usage("--no-caffeinate is not accepted by submit: an "
                  "unattended job always holds the sleep assertion")
        elif a in ("--dd", "--label", "--coalesce-key"):
            i += 1
            if i >= len(flags):
                usage("%s needs a value" % a)
            opts[a[2:].replace("-", "_")] = flags[i]
        else:
            usage("unknown option %s" % a)
        i += 1
    if opts["exclusive"] is None:
        usage("one of --shared or --exclusive is required")
    return opts, command


def cmd_submit(argv):
    opts, command = parse_submit(argv)
    conn = db.connect()
    daemon.ensure_daemon(conn)
    info = gitinfo.describe(os.getcwd())
    mode = "exclusive" if opts["exclusive"] else "shared"
    dd = dd_lock_name(opts["dd"])[1] if opts["dd"] else None
    key = None
    if opts["coalesce"]:
        key = opts["coalesce_key"] or gitinfo.coalesce_key(
            info, command, mode=mode, dd=dd)

    # staged=True: this row is NOT schedulable until env.json below has
    # landed. The row has to exist first — its id is what names the
    # directory that file goes in — and while it existed as `waiting`, the
    # daemon could grant it, spawn its wrapper, find no environment
    # recorded and mark the job `lost`. The caller's job then silently did
    # not happen, which is worse than no queue at all.
    #
    # Measured on a fresh root with the daemon ticking at 0.001s: about 1
    # submit in 12 was lost that way, which made the shell suite's submit
    # tests fail under load.
    #
    # client_pid is recorded so `daemon.reconcile` can retire a `staged`
    # row whose submitter died before publishing it. This does NOT weaken
    # reconcile's owner rule: every branch there that could mistake a
    # submitter for an owner is gated on `kind`, and a submit row's
    # client_pid stays excluded from all of them.
    job_id = db.enqueue(
        conn, mode=mode,
        kind="submit", argv=command, cwd=os.getcwd(),
        label=opts["label"] or os.path.basename(command[0]),
        dd=dd,
        repo=info["repo"], branch=info["branch"],
        commit_sha=info["commit_sha"], dirty=info["dirty"], coalesce_key=key,
        client_pid=os.getpid(), staged=True)

    # The environment travels on disk, not in the row: launchd's own is not a
    # usable environment for a build, and XCQ_HELD must not travel at all — a
    # submitted job holds no ancestor's locks, whatever its submitter held.
    # SSH_AUTH_SOCK, OLDPWD and TERM_SESSION_ID are dropped too: a stale
    # ssh-agent socket only makes a `git fetch` in a long-outliving job fail
    # confusingly, and the other two mean nothing once the submitting shell is
    # long gone.
    env = dict((k, v) for k, v in os.environ.items()
               if k not in ("XCQ_HELD", "XCQ_TURN", "SSH_AUTH_SOCK",
                            "OLDPWD", "TERM_SESSION_ID"))
    # Atomic temp+rename, at mode 0600 — a reader must
    # never see a torn or empty file, and the submitting shell's whole
    # environment is not something to leave world-readable. cmd_exec
    # deletes the file once it has claimed the job. The row stays staged
    # until this file has landed, so a schedulable row always has its
    # environment on disk, and
    # `daemon.spawn_submitted`'s MissingEnv path is a backstop for a
    # corrupt or deleted env.json rather than a race the normal path runs.
    p = os.path.join(db.jobs_dir(job_id), "env.json")
    tmp = p + ".tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        json.dump(env, f)
    os.replace(tmp, p)

    # Only now is the row a job the daemon may run. A failed publish has two
    # legitimate causes and they must not be reported as one thing:
    # `supersede` writes `cancelled`, the staged sweep writes `lost`, so the
    # row's own state tells them apart. Branch on the state actually found
    # rather than assuming it is one of the two — `db.mark`'s wider guard
    # would let some future caller write a third. See db.publish.
    if not db.publish(conn, job_id):
        row = db.get(conn, job_id)
        state = row["state"] if row else "gone"
        reason = (row["reason"] if row else None) or "-"
        if state == "cancelled":
            # Routine: a newer identical submission retired this row while
            # this process was writing env.json. Being told so beats running
            # a job the queue has already decided is redundant, and 75
            # (EX_TEMPFAIL) is the code for "superseded": nothing failed,
            # a later submission took over.
            sys.stderr.write("xcq: #%d %s\n" % (job_id, reason))
        else:
            # `lost` here means the staged sweep judged THIS still-running
            # process's pid dead, which it cannot legitimately be — so this
            # branch is the anomaly, and it must not be worded as though a
            # rival submission had retired the job.
            sys.stderr.write(
                "xcq: job #%d could not be queued (%s: %s)\n"
                % (job_id, state, reason))
        return EX_TEMPFAIL

    # Supersession happens after the publish, not before: retiring older
    # queued jobs on the strength of a row that then fails to publish would
    # cancel real work and queue nothing in its place. Still inside this
    # command, so the property `t_a_dirty_tree_is_never_superseded` and
    # `t_submit_supersedes_an_identical_queued_job` rely on — every row is
    # final by the time `submit` returns, no sleep needed — is unchanged.
    dropped = db.supersede(conn, key, job_id)
    if dropped:
        sys.stderr.write(
            "xcq: superseded %s\n" % ", ".join("#%d" % i for i in dropped))

    print(job_id)
    return 0


def cmd_exec(argv):
    """Run a job whose turn the daemon has already granted. Not for humans."""
    if len(argv) != 1:
        usage("exec takes one job id")
    try:
        job_id = int(argv[0])
    except ValueError:
        usage("not a job id: %s" % argv[0])
    conn = db.connect()
    # A cancel landing between grant and claim
    # must actually stop the job, not just relabel it after it ran to
    # completion anyway. db.cancel_before_claim is atomic against db.claim
    # itself (see its own docstring) — whichever of this check or a
    # genuine claim gets there first wins the row, so this never races a
    # legitimate claim into being silently overwritten or vice versa.
    if db.cancel_before_claim(conn, job_id, "cancelled before it could start"):
        return EX_TEMPFAIL
    # A targeted read, not procs.snapshot(): this already knows the one
    # pid it means (its own), and the whole-table read is for a caller
    # that has to walk ancestry, which this does not.
    wrapper_started = procs.pid_started(os.getpid())
    if wrapper_started is None:
        _cancel_unreadable_start(conn, job_id)
        return EX_TEMPFAIL
    if not db.claim(conn, job_id, os.getpid(), wrapper_started):
        sys.stderr.write("xcq: job #%d is not granted to us\n" % job_id)
        return EX_TEMPFAIL
    # Only now: a revoked grant is re-granted and respawned, and that spawn
    # reads env.json (daemon.job_env). This process already holds the
    # environment, so after a successful claim nothing needs the file.
    try:
        db.discard_env(job_id)
    except OSError as e:
        sys.stderr.write("xcq: could not remove job #%d's env.json (%s);"
                         " housekeeping will retry\n" % (job_id, e))
    job = db.get(conn, job_id)
    # The daemon cannot see a lock taken outside its own queue, so a foreign
    # holder must still be bounded here — exactly like cmd_run's own
    # acquire_deadline. Without a bound, a submitted job against a foreign
    # holder would wait forever instead of giving up.
    acquire_deadline = time.time() + runner.acquire_grace()
    rc = runner.run_claimed(conn, job, env=dict(os.environ),
                            deadline=acquire_deadline)
    db.finish(conn, job_id, rc)
    _report_cancel(conn, job_id)
    return rc


# --- wait / log / cancel -----------------------------------------------------


def _ids(argv, conn):
    """The job ids an argv names — either every id given, or every
    non-terminal row for --all."""
    if "--all" in argv:
        return [r["id"] for r in db.by_state(
            conn, ("waiting", "granted", "running"))]
    out = []
    for a in argv:
        if a.startswith("-"):
            continue
        try:
            out.append(int(a))
        except ValueError:
            usage("not a job id: %s" % a)
    if not out:
        usage("give a job id, or --all")
    return out


def cmd_wait(argv):
    """Block until each named job is terminal, then exit with its status.

    Its own --timeout is a separate, finite budget from --wait-timeout: that
    one bounds a job's own wait for a *turn*; this one bounds how long
    `wait` itself will block for an *answer*. Never coupled with a max():
    that coupling lets a generous budget on one side silently extend the
    other.
    """
    timeout = None
    if "--timeout" in argv:
        i = argv.index("--timeout")
        try:
            timeout = float(argv[i + 1])
        except (IndexError, ValueError):
            usage("--timeout needs a number of seconds")
        argv = argv[:i] + argv[i + 2:]

    conn = db.connect()
    ids = _ids(argv, conn)
    deadline = None if timeout is None else time.time() + timeout
    worst = 0
    for job_id in ids:
        while True:
            row = db.get(conn, job_id)
            if row is None:
                sys.stderr.write("xcq: no job #%d\n" % job_id)
                return EX_USAGE
            if row["state"] in db.TERMINAL:
                break
            if deadline is not None and time.time() >= deadline:
                sys.stderr.write("xcq: still waiting for #%d\n" % job_id)
                return EX_TEMPFAIL
            # Only for a job that is not terminal yet: a daemon stopped by
            # SIGTERM stays down until a client kickstarts it, and without
            # this `wait` would poll a queue nobody serves. A terminal job
            # needs no daemon, so `wait` on one never starts or requires it.
            if not db.daemon_alive(conn):
                daemon.ensure_daemon(conn)
            time.sleep(0.1)
        # A job that never ran is not a job that failed: 75 says "no answer",
        # so a script can tell the two apart.
        rc = row["exit_code"] if row["state"] == "done" else EX_TEMPFAIL
        if rc is None:
            rc = EX_TEMPFAIL
        if rc and not worst:
            worst = rc
    return worst


def cmd_log(argv):
    """Print a job's captured output.

    Exit codes:

      - **64** for a job that does not exist, as `wait` and `cancel` also
        return for the same argv. A job id that names nothing is a
        mistake in the command line, not a condition that retrying will
        resolve, and 75 told a retry loop to keep going forever.
      - **75** for a job that exists but whose log has not appeared yet.
        This one stays: EX_TEMPFAIL is exactly "temporary failure, try
        again", which is the honest answer for a job still `staged` or
        `waiting`. It is distinct from "no such job", and from
        cancelled/superseded/lost,
        because those states have a log the moment their wrapper was
        spawned — and where they do not, the message says which state the
        row is actually in.
      - **0** once there is a log to print, empty or not.

    Validating the row BEFORE touching the filesystem also avoids what
    `db.prune`'s docstring describes: calling `db.jobs_dir`, which
    *creates* `jobs/<id>/`, for an id not yet checked would leave a
    directory behind for a job that never existed, which nothing then
    prunes.
    """
    follow = "-f" in argv
    conn = db.connect()
    ids = [i for i in _ids([a for a in argv if a != "-f"], conn)]
    if len(ids) != 1:
        usage("log takes one job id")
    row = db.get(conn, ids[0])
    if row is None:
        sys.stderr.write("xcq: no job #%d\n" % ids[0])
        return EX_USAGE
    p = db.job_log_path(ids[0])
    if not os.path.exists(p):
        sys.stderr.write(
            "xcq: #%d has produced no output yet (%s)\n"
            % (ids[0], row["state"]))
        return EX_TEMPFAIL
    # Bytes in, bytes out: build output is not promised to be UTF-8, and
    # a text-mode read raised UnicodeDecodeError on the first bad byte.
    out = sys.stdout.buffer
    with open(p, "rb") as f:
        while True:
            chunk = f.read(65536)
            if chunk:
                out.write(chunk)
                out.flush()
                continue
            if not follow:
                return 0
            row = db.get(conn, ids[0])
            if row and row["state"] in db.TERMINAL:
                return 0
            time.sleep(0.2)


def _still_alive_reason(pid, started, snap):
    """Which of `dead_turn_reason`'s own predicates is keeping this turn
    alive -- re-asked in the same order. Only predicates 1 and 2 read the
    `snap` passed in; predicate 3 probes the lock live.

    `dead_turn_reason` itself collapses every one
    of its refusal causes to a bare `None`, which is right for a caller
    that only ever needs yes/no (`reconcile`), but wrong for a `--force`
    refusal an operator has to act on. Naming "wrapper N" unconditionally
    would overclaim: a wrapper already fully gone, blocked only because it
    still owns a live descendant or because an unrelated holder has the
    machine lock, is not "alive". This re-derives the real cause instead.

    **The two can disagree, in one narrow way.** Only predicates 1 and 2
    share `snap`; predicate 3 is a live `locks.probe("machine")`, and
    `dead_turn_reason` and this function each make that call
    *independently* (`daemon.py`, in `dead_turn_reason`, and just below
    here). A lock released in the
    moment between the two therefore routes a lock-caused refusal into
    this function's catch-all, which then names the fresh-re-confirmation
    mechanism -- a mechanism that did not fire. The refusal is still a
    refusal and the job is still untouched; only the *explanation* is
    wrong, and re-running answers correctly. Making them share one probe
    result would mean `dead_turn_reason` returning its cause rather than
    `None`, which is a wider change than a refusal message is worth.
    """
    if procs.alive(pid, started, snap):
        return "wrapper %d is alive" % pid
    if procs.descendants_of(pid, started, snap):
        return "wrapper %d is gone, but it still owns a live process" % pid
    lock_state = probe("machine")
    if lock_state != "free":
        return "the machine lock is held (%s), not free" % lock_state
    # Every coarse predicate above already looks dead -- what refused it
    # can only be dead_turn_reason's own fresh re-confirmation catching a
    # new wrapper that claimed this exact identity after `snap` was taken
    # (its own inline comment: "claimed by a new wrapper since `snap` was
    # taken", daemon.py's `dead_turn_reason`, just before its final
    # return).
    return ("a wrapper with this identity was confirmed alive just now,"
            " after this snapshot was taken")


def cmd_cancel(argv):
    # --force is the manual escape hatch for a wedged `running` row, which
    # would otherwise only be cleared by hand-editing SQLite. It is
    # deliberately not a second, subtly different cancel: every state but
    # `running` falls straight through to the ordinary cancel path below,
    # --force or not. Rejected together with --all
    # here, before touching a single row, because retiring every dead row
    # on the machine in one command is a bulk destructive action nobody
    # asked for -- --force takes explicit ids only.
    force = "--force" in argv
    if force and "--all" in argv:
        sys.stderr.write(
            "xcq: --force takes explicit job ids, not --all -- retiring "
            "every dead row in one command is a bulk destructive action "
            "nobody asked for\n")
        return EX_USAGE
    conn = db.connect()
    # One snapshot for the whole invocation, not one per id: the same rule
    # the daemon's own tick follows (_snapshot_and_owners) --
    # two `ps` readings microseconds apart disagreeing about whether a
    # wrapper is alive is a race nobody needs, and `dead_turn_reason` takes
    # a snap rather than taking one itself for exactly this reason.
    snap = procs.snapshot() if force else None
    # Whether any id under --force was refused because its turn is still
    # alive, so a mixed batch (some retired, some refused) reports failure
    # rather than a misleading 0 -- an operator scripting around --force
    # needs to know at least one row still needs the job itself to finish.
    any_refused = False
    for job_id in _ids(argv, conn):
        row = db.get(conn, job_id)
        if row is None:
            sys.stderr.write("xcq: no job #%d\n" % job_id)
            return EX_USAGE
        if row["state"] in db.TERMINAL:
            print("#%d already %s" % (job_id, row["state"]))
            continue

        if force and row["state"] == "running":
            pid, started = row["wrapper_pid"], row["wrapper_started"]
            if pid is None or started is None:
                # Mirrors reconcile's own guard (daemon.py) for the identical
                # contradiction. `claim` always sets both columns together, so
                # a `running` row missing either one is not a turn
                # `dead_turn_reason` can even ask about -- it needs a complete
                # (pid, started) pair, and returns None (unjudgeable) for
                # exactly this shape, which would otherwise fall into the
                # refusal branch below and crash formatting "%d" against None.
                # This IS the wedge --force exists to clear -- but be exact
                # about what produces it: not a v1->v2 schema upgrade.
                # `db._migrate` retires every `running` row with a NULL
                # `wrapper_started` inside the same transaction as the `ALTER`
                # (db.py, see its comment there), so no upgraded row ever
                # reaches here. What does: a hand-edited database or a daemon
                # bug (`db.claim` refuses a missing start time).
                # `daemon.reconcile`'s twin of this branch states the same
                # fact. `if_state=("running",)` decides in the WHERE, not from
                # the `row` read above, in case the daemon's own reconcile
                # already got here first.
                retired = db.mark(
                    conn, job_id,
                    "cancelled" if row["cancel_requested"] else "lost",
                    "the wrapper vanished", if_state=("running",))
                if retired:
                    print("#%d retired (wrapper identity was never fully"
                          " recorded)" % job_id)
                else:
                    after = db.get(conn, job_id)
                    print("#%d already %s"
                          % (job_id, after["state"] if after else "gone"))
                continue

            # Not an override: the same conjoined three-predicate test
            # `reconcile` trusts on its own tick. This is
            # its human-driven twin -- retire only when `dead_turn_reason`
            # itself agrees the turn is provably over, and otherwise
            # refuse with the real cause (`_still_alive_reason` re-asks
            # the same predicates in the same order -- see its docstring
            # for the one case in which the two can still name different
            # ones, which costs an explanation and never a wrong action).
            reason = daemon.dead_turn_reason(row, snap)
            if reason is None:
                why = _still_alive_reason(pid, started, snap)
                sys.stderr.write("#%d not forcing: %s\n" % (job_id, why))
                any_refused = True
                continue
            # retire_dead's own WHERE re-decides against the row's own
            # (pid, started) pair read just above, not a stale earlier
            # read -- if the turn moved on between `row` and here (a new
            # wrapper claimed it, or the daemon's own reconcile got there
            # first), this is a no-op, and its return value is what tells
            # the two apart: narrating "retired"
            # for a write that matched zero rows would tell an operator
            # --force succeeded when something else actually decided the
            # row's outcome.
            if db.retire_dead(conn, job_id, pid, started, reason):
                print("#%d retired (%s)" % (job_id, reason))
            else:
                after = db.get(conn, job_id)
                print("#%d already %s"
                      % (job_id, after["state"] if after else "gone"))
            continue

        # The flag goes down BEFORE anything else: cmd_exec's cancel check
        # (below) needs it visible before a granted job ever claims and
        # runs, and the wrapper's own finish() needs it visible before IT
        # writes an outcome, so a cancelled job never lands as a mystery
        # `done` with status 143. All SQL lives in db.py, with a state
        # precondition, like every other writer there — db.request_cancel
        # carries the same NOT IN ('done','cancelled','lost') guard as
        # db.mark, closing a race db.mark itself guards against: a row that
        # turned terminal between the read above and this write must not
        # be re-flagged after the fact.
        db.request_cancel(conn, job_id, "cancelled by the user")

        if row["state"] == "waiting":
            # db.mark's guard (NOT IN terminal)
            # is too wide here — a race that grants and claims this row
            # between our read above and this write would have `mark`
            # silently stamp `cancelled` over a live, running job holding
            # the machine lock. db.cancel_if_waiting is preconditioned on
            # state='waiting' exactly, so a lost race is reported back
            # (False) instead of silently winning, and we re-read and fall
            # through to the signal path below rather than discard the
            # real outcome now in flight.
            if db.cancel_if_waiting(conn, job_id, "cancelled by the user"):
                print("#%d cancelled" % job_id)
                continue
            row = db.get(conn, job_id)
            if row is None:
                continue
            if row["state"] in db.TERMINAL:
                print("#%d already %s" % (job_id, row["state"]))
                continue
            # else: granted or running now — fall through with the
            # freshly re-read row.

        # os.kill, never killpg. A wrapper is
        # not guaranteed to be its own process-group leader — a run-kind
        # job's wrapper IS the `xcq run` client process, never `setsid`'d
        # anywhere (measured: under a non-interactive shell, `xcq run`'s
        # own pid is not its process group's leader). killpg on it
        # addresses a group it may not own at all: either ESRCH, silently
        # swallowed while this still prints "signalled" and the job runs
        # to completion under a row later mislabelled `cancelled`, or —
        # worse — a live, unrelated process group. locks.spawn's own
        # SIGTERM handler already turns a wrapper-directed signal into a
        # group-wide reap of the job's actual children, so killpg buys
        # nothing here and only costs correctness.
        #
        # The client_pid fallback mirrors daemon.reconcile's own "owner"
        # rule: a submit-kind row's client_pid is the long-gone submitter
        # and never a legitimate signal target once a row is granted or
        # running, so it is excluded entirely for that kind; a run-kind
        # row's client_pid IS the live `xcq run` process for the narrow
        # window between grant and claim — it is what will record itself
        # as wrapper_pid the moment it claims — so it is a legitimate
        # fallback there.
        #
        # **Identity, not a bare pid.** A bare SIGTERM to `wrapper_pid`
        # would be a signal with no check at all, in the branch whose whole
        # thesis is that a pid is not an identity — and with the widest
        # exposure in the codebase, because
        # `reap_turn` re-checks its targets against a `ps` round-trip while
        # the pid on a wedged `running` row can be hours old. The realistic
        # sequence is the one `--force` exists for: an operator finds a
        # stuck row, reaches for plain `xcq cancel <id>` first, and signals
        # whatever now wears that pid. `runner.signal_if_still` re-reads
        # the pid's own start time (`procs.pid_started`, ~3ms) and declines
        # rather than signalling a stranger.
        #
        # Two shapes cannot be checked that way, and both are handled below
        # rather than papered over:
        #
        #   - a **`granted` run-kind row's `client_pid`**, the fallback
        #     branch: no column records that process's start time, so there
        #     is no identity to compare against. Its exposure is bounded by
        #     something the wrapper case has no equivalent of --
        #     `XCQ_GRANT_TIMEOUT` revokes a grant that is not claimed in
        #     time (back to `waiting`), so a row stays `granted` for seconds
        #     at a stretch, not hours. Left as a bare signal, deliberately
        #     and narrowly -- and only for `granted`: a `running` run-kind
        #     row with no `wrapper_pid` (a hand-edited database; `claim`
        #     always records one) has no grant window bounding it, so it
        #     gets no fallback and reads as "no owner recorded yet".
        #   - a row with a `wrapper_pid` and **no `wrapper_started`**: half
        #     an identity, and the one shape no `(pid, started)` check can
        #     be made against. The v1->v2 migration scrubs every `running`
        #     row of this shape inside the `ALTER`'s own transaction, and
        #     `db.claim` refuses a missing identity, so what is left is a
        #     hand-edited database. Signalling a bare pid here could hit an
        #     unrelated process that reused it, so it is refused and said
        #     out loud. The cancel flag is already down,
        #     and the operator's next move is `cancel --force`, which
        #     **retires** exactly this shape rather than refusing it (see
        #     the `pid is None or started is None` branch above).
        #
        # The exit code does not move: the flag went down at the top of
        # this loop whatever happens here, so "we could not signal it" is
        # narrated, not turned into a failure. `any_refused` stays what it
        # was — `--force`'s refusals only.
        if row["wrapper_pid"]:
            pid, started = row["wrapper_pid"], row["wrapper_started"]
        elif row["kind"] == "run" and row["state"] == "granted":
            pid, started = row["client_pid"], None
        else:
            pid, started = None, None
        if not pid:
            print("#%d flagged for cancellation; no owner recorded yet"
                  % job_id)
        elif pid == row["wrapper_pid"] and not started:
            print("#%d flagged for cancellation; its wrapper (pid %d) has"
                  " no recorded start time, so it cannot be signalled"
                  " safely" % (job_id, pid))
        elif started:
            if runner.signal_if_still(pid, started, signal.SIGTERM):
                print("#%d signalled" % job_id)
            else:
                print("#%d flagged for cancellation; wrapper %d is gone"
                      " (nothing signalled)" % (job_id, pid))
        else:
            try:
                os.kill(pid, signal.SIGTERM)
            except ProcessLookupError:
                print("#%d flagged for cancellation; client %d already gone"
                      % (job_id, pid))
            except OSError as e:
                print("#%d flagged for cancellation; client %d could not be"
                      " signalled (%s)" % (job_id, pid, e.strerror))
            else:
                print("#%d signalled" % job_id)
    return EX_TEMPFAIL if any_refused else 0


# --- status -----------------------------------------------------------------


def _stranger_age(started):
    """Seconds since `started` (`ps`'s `lstart`), for the text line only, or
    `None` if `started` cannot be parsed as one.

    `lstart` is a fixed ctime string that space-pads a single-digit day
    ("Sep  9"); collapsing runs of whitespace before parsing keeps that
    from tripping `strptime`.

    Guarded: `xcq status` is the command an operator runs *when already
    confused* -- a traceback is the worst available answer on that path. A
    `started` that does not match the expected format (empty, `None`, or a
    future `ps` output-format change) must degrade to an unknown age, not take
    the whole command down with it. The guard lives in
    `procs.started_epoch`, which is the one parser for this format: the orphan
    attribution needs the same parse to compare a process's start against a
    turn's, and two independent readers of one fixed-width `ps` field is
    exactly the drift worth not having.
    """
    epoch = procs.started_epoch(started)
    if epoch is None:
        return None
    return max(0, int(time.time() - epoch))


def _describe_stranger(p):
    """`PID COMMAND (AGEs)` for one stranger -- the shared body of
    `_stranger_line`'s and `_orphan_line`'s text, and of
    `_stranger_wait_suffix`'s inline naming, which needs the same three
    facts but not `_stranger_line`'s leading `stranger:` line-type marker.
    """
    age = _stranger_age(p.started)
    since = "(%ds)" % age if age is not None else "(?)"
    return "%d %s %s" % (p.pid, procs.display_command(p.command), since)


def _stranger_line(p):
    """Text rendering of one stranger.

    Reports an age, matching `locks.describe_holder`'s existing convention
    for the `machine:`/`dd-*` lines a few lines above -- an absolute
    timestamp here would be a second, competing convention for "how long
    has this been running" inside one command's output, and the operator's
    actual question ("stuck, or just started?") is one an age answers in
    zero steps. `--json` keeps `started` raw (see `cmd_status`): it is half
    of this codebase's identity pair `(pid, started)` used by `procs.alive`,
    `owner_of` and `db.turn_owners`, and a consumer can compute its own age
    from a timestamp but cannot recover that identity string from an age.
    """
    return "stranger: %s" % _describe_stranger(p)


def _stranger_wait_suffix(conn):
    """`held_by_suffix("machine")`, extended to name a stranger.

    `held_by_suffix` (`locks.py`) reads only `live_holders`: JSON records
    `locks.write_holder` writes when a turn actually claims the machine
    lock (`runner.run_claimed`). A stranger -- a UI-shaped process xcq
    never granted a turn -- never calls `write_holder`, by definition: it
    is not xcq's to track. So it can occupy the scheduler's exclusive slot
    (`daemon.stranger_rows` shapes it as a running shared turn, which is
    what makes `sched.grants` hold a waiting exclusive turn back for it)
    while `held_by_suffix` reports nothing -- not stale, not wrong, just
    blind to a process it was never told about. `locks.py` cannot be
    taught about `daemon.strangers` itself: it has no `conn` and no
    process snapshot, and `daemon.py` already imports `locks`, so the
    reverse import would be circular. This lives here instead, where both
    are already in scope, and follows `cmd_status`'s existing shape
    (`daemon.strangers(procs.snapshot(), db.turn_owners(conn))`) rather
    than inventing a second one.

    A tracked holder wins when both are somehow true, because it is
    strictly better evidence -- the thing actually holding the flock --
    where a stranger is only ever the same `ps`-shaped, best-effort
    attribution `cmd_status`'s own `stranger:` line already is.

    Takes its own fresh `procs.snapshot()` (~43ms, measured in
    `procs.snapshot`'s own docstring) rather than the daemon's throttled
    one: `cmd_status` cannot reach that cache either, for the same reason
    stated there (`cli.py`'s own `cmd_status`, "reaching into the daemon's
    would mean touching another process's state") -- it is a module-level
    dict inside the **daemon's** process, and this function runs inside a
    short-lived `xcq run` client, a different OS process entirely, so there
    is nothing here to reach into. Not a hot-loop cost regardless: both of
    this function's callers (`await_turn`, `claim_turn`) print its result
    at most once per wait -- guarded by `announced`, or on the single
    give-up -- never on the 0.1s poll tick itself.

    Guarded broadly: this function's entire purpose is to
    keep a wait from looking like a hang, so raising out of it would be
    the one outcome worse than the silence it exists to fix -- and Python
    evaluates the `%` operands (this function's return value included)
    before `sys.stderr.write` runs at either call site, so an uncaught
    exception here would take the *base* "queued as #N ..." / "gave up
    waiting ..." message down with it, not just the stranger annotation.
    Same idiom `cmd_run`'s `bail` signal handler already uses elsewhere in
    this file (`try: db.mark(...) except Exception: pass`) and the same
    principle `test_status_survives_an_unparseable_started` already pins
    for `cmd_status`: degrade to nothing rather than crash the caller.
    """
    suffix = held_by_suffix("machine")
    if suffix:
        return suffix
    try:
        found = daemon.strangers(procs.snapshot(), db.turn_owners(conn))
    except Exception:
        return ""
    if not found:
        return ""
    # "X holds it" rather than "waiting for X", so this reads the same way
    # `held_by_suffix`'s own "— held by ..." does at both call sites:
    # appended to "queued as #N (M waiting)" and to "gave up waiting for a
    # turn" alike. The literal word "stranger" is deliberate -- this is the
    # one place a waiting client is told *what kind* of thing is blocking
    # it, not just who.
    what = "a stranger holds it" if len(found) == 1 else "strangers hold it"
    return " — %s: %s" % (
        what, ", ".join(_describe_stranger(p) for p in found))


def orphan_attributions(found, snap, owners):
    """`[(proc, turn_id)]` -- strangers that a live turn probably left behind.

    A real macOS XCUI run, when its wrapper dies, leaves several processes
    running and **not one of them reachable** from the turn, by ancestry or
    by the `XCQ_TURN` marker. `xcodebuild` itself has already been
    reparented to pid 1 by the time anything could look; most of the rest
    are fresh relaunches of the app under test that did not exist yet at
    the moment of the kill, so no snapshot taken at any moment could have
    named them. There were two possible answers: kill them, or name them.
    This does the second: **name them, do not kill them.**

    Every process here is already a stranger -- unowned and UI-shaped, so
    it is already occupying the exclusive slot and already printed. What
    this adds is the attribution, and that is the whole value: during a
    live XCUI turn the runner and the app under test are *not* foreign
    runs, they are that turn's own work that ownership structurally cannot
    see, and a bare `stranger:` line invites exactly the wrong conclusion.

    **This is a live-turn tool, not a post-mortem one, and the difference
    matters because the case above is the post-mortem one.** The
    attribution needs a wrapper that is still alive (`procs.alive`, below):
    once the turn is gone -- killed, or retired by `reconcile` -- there is
    no hold for anything to have begun during, and the leftovers of such a
    run are printed as plain strangers, attributed to nobody. That is
    deliberate (the rule is "started after the newest live turn began"),
    and it is pinned by
    `test_nothing_is_attributed_when_no_turn_is_live` and
    `test_a_dead_wrappers_turn_never_attributes` rather than left to be
    inferred. Attributing to a dead row's recorded start time would mean
    naming a turn on the strength of a timestamp in a database and nothing
    else -- weaker evidence than this line already rests on, and this line
    rests on little enough.

    **It is a timing correlation and nothing more, and it must never grow
    a consumer that acts on it.** A genuinely foreign `xcodebuild test`
    started by another project one second after this turn began is
    indistinguishable, here, from this turn's own runner -- so the line
    says "began during", the text carries the caveat, and no code path in
    this repository reads this function's output for anything but
    printing. `reap_turn` deliberately does not: it signals only what
    ownership proves, never what timing suggests.

    "The newest live turn", not "any turn whose hold contains this": with
    several turns running, the newest is the only one whose start is
    evidence at all -- an older turn's hold contains everything the newer
    one's does, so attributing to it would be strictly less informative
    and strictly more often wrong.
    """
    newest = None
    for (wrapper_pid, wrapper_started), turn in owners.items():
        # A row can name a wrapper that has since died -- `reconcile`
        # retires those, but `status` can run in the tick before it does,
        # and a dead turn's start time is not a hold anything began during.
        if not procs.alive(wrapper_pid, wrapper_started, snap):
            continue
        began = procs.started_epoch(wrapper_started)
        if began is None:
            continue
        if newest is None or began > newest[0]:
            newest = (began, turn)
    if newest is None:
        return []
    began, turn = newest
    out = []
    for proc in found:
        when = procs.started_epoch(proc.started)
        # An unparseable start time is not evidence of anything, so it is
        # left as a plain stranger rather than attributed on a guess.
        if when is None or when < began:
            continue
        out.append((proc, turn))
    return out


def _orphan_line(proc, turn):
    """Text rendering of one attributed leftover.

    Same pid-then-command-then-age shape as `_stranger_line`, and the same
    sanitising and truncation, because it names the same kind of process
    and an operator reading both should not have to learn two formats. The
    caveat rides on the line itself rather than living only in the docs
    (docs/usage.md, *`xcq status`*):
    this line's whole risk is being read as ownership, and a reader who
    hits it during an incident will not go and look it up.
    """
    return ("orphan: %s — began during turn #%d's hold; timing, not"
            " ownership, and nothing is killed on it"
            % (_describe_stranger(proc), turn))


def held_seconds(row):
    """How long a `running` row has held its lock, or `None` for any other
    state -- reported by `cmd_status`, and nothing here acts on it.

    This function is display-only and enforces nothing. The daemon's run
    ceiling (`daemon.enforce_ceiling`, `XCQ_MAX_RUN`) computes the same
    duration from the same `started_at` column, so `xcq status`'s `held Ns`
    and the ceiling never disagree, and that one does enforce: it ends a
    turn held past the limit.

    The ceiling is a deliberate bound on a hung turn, not a judgement about
    a slow one. A turn that is alive but hung is indistinguishable from a
    legitimately slow one from outside, and a long UI run can vary widely
    from one execution to the next. So the default (3600s) leaves generous
    headroom over a long legitimate run: enough not to kill a real gate
    run, tight enough to end a hang in an hour rather than never.
    `XCQ_MAX_RUN=0` disables it.

    `started_at` is checked alongside `state`, and that is not defensive
    padding: `time.time() - None` raises `TypeError`, and this function is
    called once per job line *and* once per `--json` job, so one malformed
    row would take the whole of `xcq status` down with it -- the machine
    line, the stranger lines and every other job included. `db.claim` is
    the only writer that makes a row `running` and it always stamps
    `started_at`, so reaching this needs a hand-edited database; that is
    exactly the population `xcq status` and `cancel --force` exist to serve,
    and an operator already reduced to
    editing SQLite is the last one who should be met with a traceback.
    `None` here means what it means for a non-`running` row: no hold time
    to report, and the line prints without the `held Ns` suffix.
    """
    if row["state"] != "running" or row["started_at"] is None:
        return None
    return max(0, time.time() - row["started_at"])


def cmd_status(argv=()):
    as_json = "--json" in argv
    include_all = "--all" in argv
    conn = db.connect()
    # `db.STATES` rather than a repeated literal, so `--all` really does
    # mean all: a `staged` row (a submit that died mid-flight) is exactly
    # the kind of thing an operator asking for --all is looking for, and
    # it is the one state no other reader in the project selects.
    states = db.STATES if include_all else ("waiting", "granted", "running")
    rows = db.by_state(conn, states)

    # Exactly one snapshot per invocation: `status` is a one-shot read, not
    # the daemon's ticking loop, so there is no throttled cache to reach for
    # (and reaching into the daemon's would mean touching another process's
    # state, and a stale one at that -- it is 1s-stale by design).
    # Still exactly one: the snapshot and owners are bound to
    # locals so the orphan attribution reads the same two values the
    # stranger detection did, rather than taking a second `ps` that could
    # disagree with the first about which processes exist.
    snap = procs.snapshot()
    owners = db.turn_owners(conn)
    found = daemon.strangers(snap, owners)
    orphans = orphan_attributions(found, snap, owners)

    if as_json:
        jobs = []
        for r in rows:
            j = dict(r)
            # Appended, not inserted: `dict(r)` already yields the row's
            # columns in schema order, so this key lands last in every job
            # object and existing consumers indexing by name see no change.
            j["held_seconds"] = held_seconds(r)
            jobs.append(j)
        print(json.dumps({
            "machine": probe("machine"),
            "daemon": "running" if db.daemon_alive(conn) else "not running",
            "jobs": jobs,
            "strangers": [
                {"pid": p.pid, "command": p.command, "started": p.started}
                for p in found
            ],
            # Appended after `strangers`, never inserted, and always
            # present even when empty -- the same two rules
            # `strangers` and `held_seconds` follow, for the
            # same reason: this output is parsed by `xcq-test.sh`'s
            # t_status_* tests, and a field that appears only sometimes is
            # a trap for whoever reads it. The append-never-reorder
            # obligation is the shell tests' alone; a bare `xcq status` run
            # for a human reading a log parses nothing.
            "orphans": [
                {"pid": p.pid, "command": p.command, "started": p.started,
                 "turn": turn}
                for p, turn in orphans
            ],
        }, indent=2, default=str))
        return 0

    state = probe("machine")
    if state == "free":
        print("machine: free")
    else:
        recs = live_holders("machine")
        who = ", ".join(describe_holder(r) for r in recs) if recs else "unknown holder"
        print("machine: held (%s) — %s" % (state, who))

    root = os.path.join(home(), "holders")
    if os.path.isdir(root):
        for name in sorted(os.listdir(root)):
            if not name.startswith("dd-"):
                continue
            recs = live_holders(name)
            if not recs:
                continue
            for r in recs:
                print("  %s: %s  [%s]" % (name, describe_holder(r), r.get("cwd", "?")))

    print("daemon: %s" % ("running" if db.daemon_alive(conn) else "not running"))
    # Silence is the normal case: a machine with no stranger prints nothing
    # about strangers at all, so a status line that always appears would
    # train the reader to skip it.
    for p in found:
        print(_stranger_line(p))
    # After the strangers, so the attribution reads as a note on the lines
    # above it rather than as a separate population -- every orphan here is
    # one of the strangers just printed. Silent when there is nothing to
    # attribute, on the same argument the stranger lines make: a line that
    # always appears is a line the reader learns to skip.
    for p, turn in orphans:
        print(_orphan_line(p, turn))
    for row in rows:
        line = "  #%-4d %-8s %-9s %-24s %5ds  %s" % (
            row["id"], row["state"], row["mode"], row["label"][:24],
            int(time.time() - row["enqueued_at"]),
            (row["branch"] or "-"))
        held = held_seconds(row)
        # Appended to the line, never inserted, for the same reason the JSON
        # key goes last: `xcq-test.sh`'s t_status_* tests parse this
        # command's output line by line and do not expect a new column
        # ahead of what they already match on.
        if held is not None:
            line += "  held %ds" % int(held)
        # Last, after `held`, and only for a finished row: the reason is
        # free text, so it is sanitised like a stranger's argv to keep the
        # row on one line.
        if row["state"] in db.TERMINAL and row["reason"]:
            line += "  — %s" % procs.display_command(row["reason"])
        print(line)
    return 0


# --- prune -------------------------------------------------------------


def cmd_prune(argv):
    """The only command that deletes rows and unlinks files, so — unlike
    `cmd_status`'s read-only house style — an argv this parser doesn't
    recognise is rejected rather than silently ignored:
    `xcq prune --dyas 90` must not quietly prune on the 7-day default.
    """
    days = db.PRUNE_DAYS
    i = 0
    while i < len(argv):
        a = argv[i]
        if a == "--days":
            i += 1
            if i >= len(argv):
                usage("--days needs a number")
            try:
                days = float(argv[i])
            except ValueError:
                usage("--days needs a number")
        else:
            usage("unknown option %s" % a)
        i += 1
    # A negative or non-finite cutoff puts the
    # deadline in the future (or nowhere), pruning every terminal row and
    # log on the machine, including one that finished a second ago.
    if math.isnan(days) or math.isinf(days) or days < 0:
        usage("--days must be a non-negative, finite number")
    n = db.prune(db.connect(), days)
    print("pruned %d job%s" % (n, "" if n == 1 else "s"))
    return 0


# --- daemon -------------------------------------------------------------


def cmd_daemon(argv):
    if argv and argv[0] not in ("--foreground",):
        usage("unknown option %s" % argv[0])
    from .daemon import serve
    return serve()


def main(argv):
    if not argv or argv[0] in ("-h", "--help", "help"):
        usage()
    if argv[0] == "--version":
        sys.stdout.write("xcq %s\n" % xcqlib.__version__)
        return 0
    try:
        return _dispatch(argv)
    except db.IncompatibleSchema as e:
        sys.stderr.write("xcq: %s\n" % e)
        return EX_CONFIG


def _dispatch(argv):
    if argv[0] == "run":
        return cmd_run(argv[1:])
    if argv[0] == "submit":
        return cmd_submit(argv[1:])
    if argv[0] == "exec":
        return cmd_exec(argv[1:])
    if argv[0] == "wait":
        return cmd_wait(argv[1:])
    if argv[0] == "log":
        return cmd_log(argv[1:])
    if argv[0] == "cancel":
        return cmd_cancel(argv[1:])
    if argv[0] == "status":
        return cmd_status(argv[1:])
    if argv[0] == "prune":
        return cmd_prune(argv[1:])
    if argv[0] == "daemon":
        return cmd_daemon(argv[1:])
    usage("unknown command %s" % argv[0])
