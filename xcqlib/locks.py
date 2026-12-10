"""xcq — serialise test runs that cannot share a machine.

The lock layer: a lock, not a queue. It answers exactly one question — "may
this job run right now?" — and nothing about ordering, fairness or visibility
beyond `xcq status`. Those belong to the daemon's queue, and the notes at the
bottom of this docstring say why they cannot be bolted onto this mechanism.

    xcq run --shared    -- ./scripts/test.sh SomeSuite       # unit suites
    xcq run --exclusive -- ./scripts/preflight.sh            # anything with a UI
    xcq run --shared --dd .build/test-dd-macos-adhoc -- ...  # and its DD tree
    xcq status

WHY A READER-WRITER LOCK

A macOS XCUI run takes over the window server: the frontmost app, the keyboard
and the pointer are all shared, single-instance state. Two of them at once do
not produce two results, they produce two corrupted ones. An iOS UI sweep is in
the same class, because it brings up Simulator.app in the same session — it is
not merely "a simulator slot".

Everything else on the machine — builds, unit suites, the layering check —
touches none of that and can run alongside anything, including alongside each
other. So the machine is a reader-writer lock, not a mutex: --shared for work
that only needs CPU and disk, --exclusive for work that needs the GUI.

Modelling it as a plain mutex would be the obvious simplification and it would
be wrong: it serialises every unit suite on the box behind every other one, and
`t_shared_admits_shared` in xcq-test.sh exists to keep that from
happening by accident.

WHY flock(2), AND NOT A PID FILE

The failure that matters is not contention, it is a leaked lock. A lock this
tool records in a file and tidies up on the way out is released only on the exit
paths it thought of; a SIGKILL, a panic or a closed lid leaves it held, and
every project on the machine then blocks on a job that no longer exists until a
human works out why. flock(2) is owned by the kernel and released when the file
description closes, which happens on process death unconditionally. There is no
cleanup path to get wrong, and `t_kill_releases_the_lock` pins it.

The holder files under $XCQ_HOME/holders are therefore **advisory only** — they
exist so `xcq status` can say *who* holds the lock. Nothing about correctness
reads them, and a stale one is a cosmetic problem rather than a wedged Mac.

WHY THE WRAPPER HOLDS THE LOCK, NOT THE JOB

The lock could instead be handed to the job itself by exec'ing it with the fd
still open, which would keep it held for exactly as long as the job lives. That
was rejected: every descendant inherits the fd too, so one lingering grandchild
— and xcodebuild leaves those — holds the machine lock indefinitely with no
process anyone would think to look at. Here the lock's lifetime is the wrapper's
lifetime, and the wrapper kills the job's whole process group on the way out.

The cost is the mirror-image failure: SIGKILL the wrapper and the job is
orphaned while the lock is released. That is the lesser evil (an orphan is
visible in `ps`; a wedged machine is not), and SIGTERM — what `TaskStop` and
Ctrl-C actually send — is handled, so it takes deliberate effort to reach.

LOCK ORDER: DERIVED DATA FIRST, THEN THE MACHINE

Two locks means a deadlock is possible, so the order is fixed. Derived data
comes first so that a job waiting on the broad, machine-wide lock is not already
holding it while it waits. The reverse order would let one job block every other
project on the Mac while it queues behind a single worktree's build tree.

WHAT THE LOCK LAYER DELIBERATELY DOES NOT DO

flock(2) has no ordering and no writer preference. A steady trickle of --shared
jobs will starve a waiting --exclusive one indefinitely, and waiters wake in
arbitrary order. That is not a bug to fix here — it is the reason the queue
puts a daemon in front of the lock to decide who goes next, while leaving flock
underneath as the thing that guarantees the machine cannot wedge.
"""

import errno
import fcntl
import hashlib
import json
import os
import signal
import stat
import subprocess
import sys
import time

EX_USAGE = 64        # sysexits.h — the command line was wrong
EX_TEMPFAIL = 75     # sysexits.h — the lock was busy and the wait ran out
EX_UNAVAILABLE = 69  # sysexits.h — the queue daemon could not be reached

POLL_SECONDS = 0.2

# A test seam: when set, called as `_after_open(name, fd)` right after
# `acquire` and `probe` open a lock file, which is the window a sweep can
# fall into. None in production.
_after_open = None


def home():
    """The lock root. Overridable so the test suite never touches the real one."""
    return os.environ.get("XCQ_HOME") or os.path.expanduser("~/.xcq")


def make_root():
    """Create the lock root 0700 if it does not exist, and return its path.

    Every code path that can be the first to touch the root goes through
    here, so a client that wins the race creates it as private as the daemon
    would. An existing root is left as it is; `ensure_home` tightens one.
    """
    h = home()
    os.makedirs(h, mode=0o700, exist_ok=True)
    return h


def ensure_home():
    """Create the lock root private to this user, and tighten it if it is not.

    The root holds the queue database, the job logs and their environment
    snapshots, none of which another local user has any business reading.
    An existing root may have been created with the default umask, so it
    can be 0755; a root already closed to group and other is left untouched.
    """
    h = make_root()
    if stat.S_IMODE(os.stat(h).st_mode) & 0o077:
        os.chmod(h, 0o700)
    return h


def lock_path(name):
    d = os.path.join(make_root(), "locks")
    os.makedirs(d, exist_ok=True)
    return os.path.join(d, name + ".lock")


def holders_dir(name):
    d = os.path.join(make_root(), "holders", name)
    os.makedirs(d, exist_ok=True)
    return d


def dd_lock_name(path):
    """A lock name for one derived-data tree.

    The path is resolved first so that `.build/dd`, `./.build/dd/` and an
    absolute spelling of the same tree are one lock rather than three. Without
    that the guard is a no-op in exactly the case it is for.
    """
    real = os.path.realpath(os.path.abspath(path))
    digest = hashlib.sha1(real.encode("utf-8")).hexdigest()[:16]
    return "dd-" + digest, real


# --- re-entrancy ------------------------------------------------------------
#
# Nesting is not an exotic case: the moment scripts/test.sh takes its own lock,
# `xcq run --exclusive -- ./scripts/test.sh` is a nested acquire, and someone
# will write it. flock(2) is per-file-description, so the inner process waits on
# a lock its own ancestor holds and will never release. There is no timeout on
# the ancestor and no error — the job simply hangs, and on a machine-wide
# exclusive lock it takes every other project down with it.
#
# XCQ_HELD carries the ancestors' locks down. A nested acquire that is already
# covered is skipped; one that cannot be satisfied is refused loudly, because a
# clear refusal is worth far more than a hang that looks like a slow build.


# XCQ_HELD is keyed by lock ROOT and then by lock name, not by name alone.
#
# Keyed by name alone, it would break whenever a job runs under `xcq run
# --exclusive` and itself points XCQ_HOME at a different root (a test suite
# with a throwaway root, say): the inherited "machine:exclusive" would suppress
# every acquire in a root that held nothing, and the mechanism would report
# success for locks it had never taken.
#
# The general hazard: re-entrancy suppression that is not scoped to the lock
# root silently unlocks any job whose XCQ_HOME differs from its parent's. JSON
# rather than a delimited list because these keys are filesystem paths and
# there is no separator a path cannot contain.


def held_all_from(environ):
    """Parse XCQ_HELD out of an arbitrary environment.

    A submitted job's environment comes from a file rather than from ours, so
    the parser cannot read os.environ directly.
    """
    raw = environ.get("XCQ_HELD")
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except ValueError:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _held_all():
    return held_all_from(os.environ)


def lock_root():
    return os.path.realpath(os.path.abspath(home()))


def held_by_ancestors():
    held = _held_all().get(lock_root())
    return held if isinstance(held, dict) else {}


def reentrancy(name, exclusive, held):
    """'skip', 'acquire', or a refusal message.

    A shared ancestor cannot be upgraded to exclusive: the parent holds LOCK_SH
    and will not let go until the child it is waiting on exits. That is the one
    combination that deadlocks rather than merely blocking, so it is refused.
    """
    have = held.get(name)
    if have is None:
        return "acquire"
    if have == "exclusive" or not exclusive:
        return "skip"
    return (
        "cannot take %s exclusively inside a --shared xcq: the outer lock is "
        "held for as long as this job runs, so the upgrade would deadlock. "
        "Make the outer xcq --exclusive, or drop the inner one." % name
    )


def _open_lock(name, path):
    fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
    if _after_open is not None:
        _after_open(name, fd)
    return fd


def acquire(name, exclusive, deadline, describe):
    """Take one lock, or exit EX_TEMPFAIL when the deadline passes.

    Returns the open fd, which the caller must keep for as long as the lock is
    wanted — closing it, or exiting, releases the lock.

    This polls with LOCK_NB rather than blocking in flock(2) so that it can
    report what it is waiting for. A blocking wait is invisible, and an agent
    or a person staring at a silent terminal for eleven minutes cannot tell it
    from a hang.

    A lock held is checked to be on the file the path still names, because
    `sweep_unused` can unlink the path between our open and our flock; its
    docstring has the whole protocol. On success the file's mtime is bumped,
    and that is what the sweep reads as "last used"; if the bump fails, the
    lock is returned all the same.
    """
    path = lock_path(name)
    fd = _open_lock(name, path)
    mode = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
    started = time.time()
    announced = False
    while True:
        try:
            fcntl.flock(fd, mode | fcntl.LOCK_NB)
        except OSError as e:
            if e.errno not in (errno.EAGAIN, errno.EACCES, errno.EWOULDBLOCK):
                raise
        else:
            if not _names_this_inode(fd, path):
                # Swept since we opened it: this lock is on a file nobody
                # else will ever open again, so it excludes nothing.
                os.close(fd)
                fd = _open_lock(name, path)
                continue
            try:
                os.utime(path)
            except OSError:
                pass  # the mtime only decides sweep eligibility
            if announced:
                sys.stderr.write(
                    "xcq: acquired %s after %ds\n" % (name, int(time.time() - started))
                )
            return fd
        if deadline is not None and time.time() >= deadline:
            os.close(fd)
            sys.stderr.write(
                "xcq: %s is busy%s\n" % (name, held_by_suffix(name))
            )
            sys.exit(EX_TEMPFAIL)
        if not announced:
            sys.stderr.write(
                "xcq: waiting for %s (%s)%s\n"
                % (name, describe, held_by_suffix(name))
            )
            announced = True
        time.sleep(POLL_SECONDS)


def alive(pid):
    try:
        os.kill(pid, 0)
    except OSError as e:
        return e.errno == errno.EPERM
    return True


def live_holders(name):
    """Holder records whose process still exists, tidying up the ones that don't.

    Advisory. The lock itself is the truth; this is only ever used to put a name
    next to it.
    """
    out = []
    # Not `holders_dir`, which makes the directory: `sweep_unused` can
    # remove it between `makedirs`' mkdir and its own exists check, and
    # that raises. A reader has no need to make it anyway.
    d = os.path.join(home(), "holders", name)
    try:
        entries = sorted(os.listdir(d))
    except FileNotFoundError:
        return out
    for entry in entries:
        if not entry.endswith(".json"):
            continue
        p = os.path.join(d, entry)
        try:
            with open(p) as f:
                rec = json.load(f)
        except (OSError, ValueError):
            _unlink(p)
            continue
        if alive(int(rec.get("pid", -1))):
            out.append(rec)
        else:
            _unlink(p)
    return out


def held_by_suffix(name):
    recs = live_holders(name)
    if not recs:
        return ""
    return " — held by " + ", ".join(describe_holder(r) for r in recs)


def describe_holder(rec):
    age = max(0, int(time.time() - rec.get("started", time.time())))
    return "%s (%s, pid %s, %ds)" % (
        rec.get("label", "?"),
        rec.get("mode", "?"),
        rec.get("pid", "?"),
        age,
    )


def write_holder(name, mode, label, command):
    rec = {
        "pid": os.getpid(),
        "mode": mode,
        "label": label,
        "command": command,
        "cwd": os.getcwd(),
        "started": time.time(),
    }
    # `sweep_unused` removes an empty holder directory right after it
    # unlinks that name's lock file. If that lands inside `holders_dir`'s
    # makedirs it raises EEXIST, and after it creating the file raises
    # ENOENT or, on APFS, sometimes EINVAL (measured: about 3% of creates
    # that met a concurrent rmdir). One retry is enough: we hold the lock,
    # so the file cannot be unlinked again, and only the removal already
    # under way when we took it can land here.
    for retry in (False, True):
        try:
            p = os.path.join(holders_dir(name), "%d.json" % os.getpid())
            tmp = p + ".tmp"
            with open(tmp, "w") as f:
                json.dump(rec, f)
            os.replace(tmp, p)
            return p
        except OSError as e:
            if retry or e.errno not in (errno.ENOENT, errno.EEXIST,
                                        errno.EINVAL):
                raise


def _unlink(p):
    try:
        os.unlink(p)
    except OSError:
        pass


def keep_awake():
    """Hold a sleep assertion for as long as this wrapper lives.

    -w takes our own pid, so caffeinate exits when we do and the assertion can
    outlive nothing. -d is not decorative: a macOS XCUI run needs a live,
    unlocked GUI session, so preventing system sleep alone would still let the
    display sleep out from under the test. Best effort — a missing caffeinate
    must not stop a build.
    """
    try:
        subprocess.Popen(
            ["/usr/bin/caffeinate", "-dimsu", "-w", str(os.getpid())],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
    except OSError:
        pass


def spawn(command, env=None, cwd=None):
    """Run the job in its own process group, and take that group with us."""
    try:
        proc = subprocess.Popen(command, preexec_fn=os.setsid, env=env, cwd=cwd)
    except OSError as e:
        sys.stderr.write("xcq: cannot run %s: %s\n" % (command[0], e))
        return 127

    def forward(signum, _frame):
        _killpg(proc.pid, signum)

    for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(sig, forward)

    try:
        rc = proc.wait()
    finally:
        # The job outliving its lock is the collision this tool exists to
        # prevent, so the group is reaped on every exit path, not just the
        # happy one.
        _killpg(proc.pid, signal.SIGTERM)
        _wait_briefly(proc)
        _killpg(proc.pid, signal.SIGKILL)

    return 128 + (-rc) if rc < 0 else rc


def _killpg(pgid, sig):
    try:
        os.killpg(pgid, sig)
    except OSError:
        pass


def _wait_briefly(proc, budget=2.0):
    end = time.time() + budget
    while time.time() < end:
        if proc.poll() is not None:
            return
        time.sleep(0.05)


def _names_this_inode(fd, path):
    """Does `path` still name the file `fd` has open?"""
    try:
        return os.fstat(fd).st_ino == os.stat(path).st_ino
    except FileNotFoundError:
        return False


def sweep_unused(max_age, limit, now=None):
    """Remove up to `limit` dd-* lock files unused for `max_age` seconds, and
    each one's holder directory if it is empty. Returns the names removed.

    `machine`, and anything else not named dd-*, is never a candidate.

    "Unused" is the file's mtime, which `acquire` bumps each time it takes
    the lock; a file no `acquire` has touched since then is judged by its
    creation time. Age only makes a file a candidate. What makes removing
    it safe is this protocol, with `acquire`'s half of it:

    - A file is unlinked only while this fd holds LOCK_EX on it, and only
      after checking that the path still names the inode the fd has open.
      Nobody else can hold that lock at that moment, shared or exclusive.
    - A process that opened the old inode before the unlink can still
      flock it once this fd closes. `acquire` (after its flock) and
      `probe` (after its verdict) check that the path still names their
      inode, and if it does not they close it and open the path afresh.

    So the fd `acquire` returns is on the inode the path names, and it
    stays so while held: nothing but this function unlinks a lock file,
    and this function cannot take LOCK_EX on one that is held. Exclusion is
    the flock on one inode, as it was before anything was ever removed.

    The path check here matters only if something else removed the path
    after this sweep opened it, such as a second sweep running at once (the
    daemon runs one at a time). This sweep must not then unlink the path's
    new inode, which it never locked.
    """
    now = time.time() if now is None else now
    d = os.path.join(home(), "locks")
    try:
        entries = sorted(os.listdir(d))
    except FileNotFoundError:
        return []
    removed = []
    for entry in entries:
        if len(removed) >= limit:
            break
        if not (entry.startswith("dd-") and entry.endswith(".lock")):
            continue
        name = entry[:-len(".lock")]
        path = os.path.join(d, entry)
        try:
            if os.stat(path).st_mtime >= now - max_age:
                continue
            fd = os.open(path, os.O_RDONLY)
        except FileNotFoundError:
            continue
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as e:
                if e.errno not in (errno.EAGAIN, errno.EACCES, errno.EWOULDBLOCK):
                    raise
                continue            # held, so in use whatever its age
            if not _names_this_inode(fd, path):
                continue
            os.unlink(path)
        finally:
            os.close(fd)
        removed.append(name)
        try:
            os.rmdir(os.path.join(home(), "holders", name))
        except OSError:
            pass                    # not empty, or never made
    return removed


def probe(name):
    """The lock's real state: 'free', 'shared' or 'exclusive'.

    Read from the kernel rather than from the holder files, so a job that died
    without tidying up reports free — which it is.

    A file `sweep_unused` unlinked after we opened it could read free while
    the path's new file is held, so the verdict counts only if the path
    still names our file afterwards. Nothing ever links a file back to the
    path, so if it names ours then, it did for the whole probe.
    """
    path = lock_path(name)
    while True:
        fd = _open_lock(name, path)
        try:
            verdict = _probe_fd(fd)
            if _names_this_inode(fd, path):
                return verdict
        finally:
            os.close(fd)


def _probe_fd(fd):
    for mode, verdict in ((fcntl.LOCK_EX, "free"), (fcntl.LOCK_SH, "shared")):
        try:
            fcntl.flock(fd, mode | fcntl.LOCK_NB)
            fcntl.flock(fd, fcntl.LOCK_UN)
            return verdict
        except OSError as e:
            if e.errno not in (errno.EAGAIN, errno.EACCES, errno.EWOULDBLOCK):
                raise
    return "exclusive"
