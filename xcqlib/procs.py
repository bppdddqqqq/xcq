#!/usr/bin/python3
"""Which processes belong to which turn.

Shaped like `sched.py` on purpose: `snapshot()` takes a single whole-table `ps`
reading, and every predicate below is pure over that dict. That is what makes
the whole ownership model testable against fabricated process tables — no
processes, no sleeps, no daemon. `pid_started()` is the one exception: a
second, narrower impure function for a caller that already knows the one pid it
means and should not pay for the whole table just to read it — see its own
docstring for the measured cost gap.

Identity here is always `(pid, started)`, never a bare pid. Two known
wedges both live in the gap that pair closes: `locks.alive` is
`os.kill(pid, 0)`, which returns True for a zombie and True on EPERM, so a
wrapper whose pid was recycled — or which is an unreaped zombie — reads as alive
forever, and nothing then retires its `running` row.
"""

import collections
import os
import re
import subprocess
import time

Proc = collections.namedtuple("Proc", "pid ppid state started command")

# `lstart` is a fixed-width 24-character ctime string ("Tue Sep  8 23:22:55
# 2026"), which is why the fields are split positionally rather than by
# whitespace: a command can contain runs of spaces, and lstart contains them
# too.
_PS_ARGV = ["/bin/ps", "-Ao", "pid=,ppid=,state=,lstart=,command="]


def snapshot():
    """The whole-process-table reading of the machine, for an ancestry walk.

    A snapshot typically takes ~43ms for ~900 processes. Cheap enough for the
    daemon's own tick loop (which already runs on a multi-hundred-ms poll), but
    too expensive to pay for what `pid_started` answers in ~3ms: whether one
    *specific, already-known* pid is still the process it was. Use `snapshot()`
    (with `started_of` or `owner_of`) only when the whole table is actually
    needed — an ancestry walk, or `owner_of` matching a pid against every known
    wrapper. A process reading its own start time, or a caller checking one
    known child, wants `pid_started` instead.
    """
    out = subprocess.run(_PS_ARGV, stdout=subprocess.PIPE, check=False)
    return parse(out.stdout.decode("utf-8", "replace"))


def pid_started(pid):
    """The start time of exactly one known pid — a targeted `ps`, not a
    whole-table snapshot.

    For a caller that already knows which pid it means (a wrapper reading
    its own identity to record it, a daemon reading the child it just
    spawned), this is ~14x cheaper than `snapshot()` (~3ms vs ~43ms
    typically) and narrows the window between "the process
    exists" and "we read its start time" on every hot-path call — `xcq
    run`, `xcq exec`, and every spawn. `started_of(pid, snap)` stays the
    right tool for `owner_of`'s ancestry walk, which needs the whole table
    to walk parents it does not already know; this function does not
    replace that.

    None if the pid does not exist (or no longer does, by the time `ps`
    looks) — the same "unknown" answer `started_of` gives for a pid absent
    from its snapshot, so callers can treat the two interchangeably.
    """
    out = subprocess.run(["/bin/ps", "-o", "lstart=", "-p", str(pid)],
                         stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                         check=False)
    if out.returncode != 0:
        return None
    started = out.stdout.decode("utf-8", "replace").strip()
    return started or None


def parse(text):
    procs = {}
    for line in text.splitlines():
        fields = line.split(None, 3)
        if len(fields) < 4:
            continue
        try:
            pid, ppid = int(fields[0]), int(fields[1])
        except ValueError:
            continue
        state, rest = fields[2], fields[3]
        # lstart is a fixed-width 24-character ctime string, then argv. Split
        # positionally, not on whitespace: both lstart and a command can carry
        # runs of spaces.
        started, command = rest[:24].strip(), rest[24:].strip()
        if not started or not command:
            continue
        procs[pid] = Proc(pid, ppid, state, started, command)
    return procs


# Generous, not the job rows' 24-character `label` truncation: for a process
# xcq does not own, the command IS the diagnostic value, and cutting it hard
# would defeat the point of reporting it. 120 keeps a `stranger:` line inside
# one terminal width's worth of a typical build invocation while still
# capping the pathological case (a huge, uncontrolled argv) at something
# readable.
COMMAND_DISPLAY_LIMIT = 120

# A foreign process's argv is uncontrolled -- xcq does not own that process,
# by definition -- so it may contain a literal newline, carriage return, or
# other control character. Left alone, that would split a one-line report
# into two physical lines: garbage to a human, and it breaks the
# line-oriented parsing the shell tests do for every other line of
# `xcq status`. Text only -- `--json` escapes control characters itself.
_CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f]+")


def display_command(command):
    """Sanitise and cap one foreign process's argv for display.

    Lives here, in the module that reads `command` out of `ps` in the first
    place, rather than in `cli.py` where it started: `runner.run_claimed`
    **persists** a stranger's argv into a job row's `reason`, which
    `status --json` then re-emits, and `runner` cannot import `cli` (`cli`
    imports `runner`). One implementation, reachable from both, was the
    only way to keep the raw-argv path from re-appearing on the one caller
    that writes it to the database.
    """
    command = _CONTROL_CHARS_RE.sub(" ", command)
    if len(command) > COMMAND_DISPLAY_LIMIT:
        command = command[:COMMAND_DISPLAY_LIMIT - 3] + "..."
    return command


def ancestry(pid, snap):
    """[pid, its parent, …] up to the root. Cycle-safe by construction."""
    chain, seen = [], set()
    current = pid
    while current and current not in seen:
        chain.append(current)
        seen.add(current)
        proc = snap.get(current)
        if proc is None:
            break
        current = proc.ppid
    return chain


def started_of(pid, snap):
    """This process's start time, for a wrapper recording its own identity."""
    proc = snap.get(pid)
    return None if proc is None else proc.started


def started_epoch(started):
    """`ps`'s `lstart` as seconds since the epoch, or None if it will not parse.

    One parser for the format, shared by everything that has to *compare*
    two start times rather than merely match them for equality --
    `cli._stranger_age`'s age arithmetic and `_orphan_candidates`' "this
    cannot predate the turn" filter. `lstart` is a fixed-width ctime string
    that space-pads a single-digit day ("Sep  9"), so runs of whitespace are
    collapsed before parsing.

    Guarded rather than raising, because both callers are on paths where a
    traceback is the worst available answer: `xcq status` is what an
    operator runs when already confused, and `reap_turn` is a process
    killer. An unparseable start time degrades to "unknown", which each
    caller then treats as its own safe direction.
    """
    try:
        parsed = time.strptime(" ".join(started.split()),
                               "%a %b %d %H:%M:%S %Y")
    except (ValueError, AttributeError, TypeError):
        return None
    return time.mktime(parsed)


def owner_of(pid, snap, owners, *, marker=False):
    """The turn id whose wrapper is an ancestor of `pid`, or None.

    `owners` maps `(wrapper_pid, wrapper_started)` to a turn id, so a recycled
    wrapper pid cannot make a stranger look owned.

    Ancestry loses exactly one case, and it is a case this project creates
    itself: `locks.spawn` calls `setsid` on the job, and a job that
    daemonizes -- an intermediate that starts a `setsid` grandchild and then
    exits -- orphans that grandchild to pid 1, so its chain no longer reaches
    the wrapper. (`setsid` itself does not re-parent anything; orphaning
    happens when the intermediate between wrapper and grandchild exits.) With
    `marker=True`, a pid ancestry leaves unowned falls back to `env_turn_of`,
    which reads the inherited XCQ_TURN that survives the orphaning. Checked
    last, and only when asked: an owner found by ancestry is never
    second-guessed, and `env_turn_of`'s `ps eww` is markedly more expensive
    than a table read.

    A marker turn id is accepted only when it is
    still a *live* turn -- present in `owners.values()` -- rather than
    trusted outright. `env_turn_of` is measured inert for the processes this
    project actually cares about (see its own docstring), but the day
    somebody repairs it, an inherited `XCQ_TURN` naming a turn that has
    since been retired must not resurrect that id as this orphan's owner:
    `turn_owners` no longer contains it, so trusting the marker would let
    this exact process drop out of `daemon.strangers` and an exclusive get
    granted beside it -- the collision this whole ownership model exists to
    prevent. Cheap regardless of whether the marker ever actually fires.
    """
    for candidate in ancestry(pid, snap):
        proc = snap.get(candidate)
        if proc is None:
            continue
        turn = owners.get((proc.pid, proc.started))
        if turn is not None:
            return turn
    if marker:
        turn = env_turn_of(pid)
        if turn is not None and turn in owners.values():
            return turn
        return None
    return None


def env_turn_of(pid):
    """This process's XCQ_TURN, read out of its environment, or None.

    `ps eww` is restricted across users and is markedly more expensive than a
    table read, so `owner_of` calls this only for a candidate ancestry left
    unowned. Any failure — a process that exited mid-read, a permission
    refusal, a re-exec that scrubbed its environment — is None, i.e. "not
    ours", which is the safe answer: a stranger wrongly treated as ours would
    silently exempt it from the collision check.

    Measured inert for this project's own actual use, though not
    literally for every process on the machine: `ps eww` shows nothing at all
    for a SIP-hardened system binary (`/bin/sleep`, `/usr/bin/true` both
    measured empty) but does show the environment of an unrestricted one
    (a plain `/usr/bin/python3 -c ...` child, measured non-empty, including
    its own `XCQ_TURN`). A job this project actually submits is exactly the
    hardened case in practice -- `xcodebuild` and the other tools this queue
    exists for -- so the marker this function backs is inert for the
    orphans `owner_of(marker=True)` is asked about, even though the
    mechanism itself is not universally broken. `owner_of`'s own cross-check
    against `owners.values()` is what a future repair of this function must
    keep, regardless of which binaries turn out to be readable.
    """
    out = subprocess.run(["/bin/ps", "eww", "-o", "command=", "-p", str(pid)],
                         stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                         check=False)
    if out.returncode != 0:
        return None
    for field in out.stdout.decode("utf-8", "replace").split():
        if field.startswith("XCQ_TURN="):
            try:
                return int(field.split("=", 1)[1])
            except ValueError:
                return None
    return None


def descendants_of(pid, started, snap):
    """Every live process whose ancestry reaches this exact wrapper.

    **This is not the reaping target set** -- `owned_by_turn` is, and this is
    one of its two halves. It does not catch the `setsid` child `locks.spawn`'s
    killpg misses, at the moment that matters. Ancestry does reach a `setsid`
    child *while its parents are still alive* -- `setsid` changes the process
    group, not the parent -- but that is not the moment reaping happens:
    `run_claimed` reaps in its `finally`, after the job has exited, and a
    process's children are reparented to pid 1 at the parent's `exit()`.
    Measured: the escapee's `ps` row already read `ppid 1` and this function
    returned it **not at all**. The marker half (`XCQ_TURN`, `env_turn_of`) is
    what actually reaches it. See `owned_by_turn`'s own docstring, which has
    the measurement.

    What this function *is*: the ancestry predicate, used by
    `owned_by_turn` and `_orphan_candidates` as one input, and used alone
    by `daemon.dead_turn_reason`'s predicate 2 and `cli._still_alive_reason`
    -- both of which want the narrow "does any live process still trace
    back to this exact wrapper" question rather than a kill list.

    Deliberately does NOT require `alive(pid, started, snap)` itself --
    requiring it would make this silently useless for exactly the caller
    `daemon.dead_turn_reason`'s predicate 2 is: a wrapper that is dead is the
    whole premise of that check, and a dead wrapper can still have a live child
    holding the lock, which is precisely what that predicate exists to catch.
    The identity check inside the loop below (`proc.pid == pid and proc.started
    == started`) is already what keeps a recycled pid from matching a
    stranger's descendants -- it does not depend on the wrapper itself being
    alive, only on some live process's ancestry genuinely reaching this exact
    (pid, started).
    """
    found = []
    for other in snap.values():
        if other.pid == pid:
            continue
        for candidate in ancestry(other.pid, snap):
            proc = snap.get(candidate)
            if proc is not None and proc.pid == pid and proc.started == started:
                found.append(other.pid)
                break
    return found


def owned_by_turn(job_id, pid, started, snap, read_marker=None):
    """Every live process this turn owns: `{pid: started}`.

    This is the reaping target set, and it is the *whole* definition
    of ownership -- "ancestry hit OR marker match" -- not the ancestry half
    on its own. That distinction is not pedantry here; measured,
    ancestry alone finds nothing worth reaping at the one
    moment this function is called:

      `runner.run_claimed` reaps in its `finally`, which runs after
      `locks.spawn` has waited for the job to exit. A process's children
      are reparented to pid 1 at its parent's `exit()`, not at its reaping
      (measured repeatedly, and written down for the dead-wrapper case
      one level up in `daemon.dead_turn_reason`'s predicate 2). So the
      instant the job exits, every one of its own children -- including
      the `setsid` escapee that left the process
      group and is the only thing `locks.spawn`'s killpg can miss -- has
      ppid 1 and no chain back to this wrapper. Reproduced end to end: the
      escapee's `ps` row read `ppid 1` while the wrapper was still alive
      and running this code, and `descendants_of` therefore returned it
      not at all.

    What ancestry *does* still find at that moment is the wrapper's own
    `caffeinate` sleep assertion, which `locks.keep_awake` starts as a
    direct child and which is still alive because it is waiting on this
    very pid. Reaping it is correct rather than incidental -- the turn is
    over, so the assertion the turn took goes with it -- but it is worth
    knowing that a clean job's reap is not an empty one.

    The marker half is what actually reaches the escapee, and it is
    evidence rather than a timing correlation: `XCQ_TURN` is set only in
    the environment `run_claimed` hands to a job, so a process carrying
    this id was exec'd inside a turn with this id by something that turn
    started. Nothing here is inferred from a process merely appearing
    during the hold.

    **The qualification, and it is a real one for a process killer:
    "this id" is only "this turn" within one `XCQ_HOME`.** The marker is a
    bare per-database integer (`runner.py` sets `str(job["id"])`), and job
    ids are minted per queue, so every throwaway home `xcq-test.sh`
    creates starts again at 1 while an installed agent's default home mints
    its own. Two turns in two different homes can therefore wear the same id
    at the same time, and this walk cannot tell them apart. `owner_of`
    shares the weakness and only ever *misattributes* an owner; this
    function feeds a `kill`, so the same weakness would mean signalling
    another home's process.

    Three things bound it, none of which is "it cannot happen":
    `_orphan_candidates` requires the process to be pid-1-rooted and no older
    than this turn, `descendants_of`'s half is exact regardless, and concurrent
    queues on one machine exist essentially only when a test suite runs
    alongside an installed agent. Not namespacing the id here is deliberate
    rather than an oversight: `env_turn_of` parses the value with `int()`, so a
    `"<home>:<id>"` marker would silently read as None and disable the marker
    for `owner_of` too -- a wider change than this belongs, and a follow-up.
    `env_turn_of` is measured inert for hardened binaries (`xcodebuild` and
    friends print no environment to `ps eww`), which is exactly why the real
    XCUI leftovers of a test run are unreachable by it too -- those are named
    in `xcq status` instead and killed by a human, never here. It is *not*
    inert for an unhardened one, and a job that daemonizes a plain script is
    the case `owner_of`'s marker was reserved for in the first place.

    `read_marker` is `env_turn_of` by default and injectable only so the
    unit tests can supply a fabricated environment; production never passes
    it.

    Returns `{pid: started}` rather than a list of pids, deliberately:
    every caller that goes on to *signal* one of these must re-check the
    `(pid, started)` identity first, and handing back a bare pid would make
    that impossible without a second snapshot.
    """
    if read_marker is None:
        read_marker = env_turn_of
    owned = {}
    # One member of this set is always already dead: `snapshot()` runs
    # `/bin/ps` as a child of this very wrapper, so the `ps` that produced
    # the table appears *in* the table, as the wrapper's descendant, and is
    # gone by the time anything is signalled. It is harmless -- the
    # `(pid, started)` re-check in `runner.signal_if_still` refuses it,
    # which is why the live measurement signalled only `caffeinate` and not
    # two pids -- but a process killer whose target set knowingly contains
    # a dead pid should say so rather than leave the next reader to work
    # out whether it is a bug. Not filtered here on purpose: filtering it
    # would need this function to know its own caller's `ps` pid, and the
    # identity re-check is the general answer to a stale snapshot anyway.
    for other in descendants_of(pid, started, snap):
        proc = snap.get(other)
        if proc is not None:
            owned[other] = proc.started
    for proc in _orphan_candidates(pid, started, snap):
        if proc.pid in owned:
            continue
        if read_marker(proc.pid) != job_id:
            continue
        owned[proc.pid] = proc.started
        # An orphan can have started its own children, which are neither
        # pid-1-rooted nor necessarily readable by `ps eww` themselves.
        # Killing the root and leaving the subtree behind would be a
        # half-reap, so the subtree comes with it -- by plain ancestry from
        # a process we have just proved is ours.
        for below in descendants_of(proc.pid, proc.started, snap):
            child = snap.get(below)
            if child is not None:
                owned.setdefault(below, child.started)
    return owned


def _orphan_candidates(pid, started, snap):
    """The processes worth paying `ps eww` for: pid-1-rooted, and no older
    than the turn.

    Narrowing, not deciding. `env_turn_of` costs a separate restricted `ps` per
    process (~3ms), and a machine typically carries ~900 processes, so
    consulting the marker for all of them would put most of a wall-clock second
    into every single job release. Both conditions can only ever *remove* a
    candidate, so the worst this filter can do is fail to reap something --
    which lands on today's behaviour, the safe direction -- and it can never
    cause a kill that ancestry-plus-marker would not have made.

    `ppid == 1`: a marked process with any other parent either is already
    in the ancestry set (its chain reaches the wrapper) or hangs below
    another orphan, and `owned_by_turn` picks those up by walking down from
    the orphan it did find.

    `started >= the wrapper's started`: `XCQ_TURN` is placed in the
    environment at `exec` time by this very wrapper, so nothing carrying it
    can predate the wrapper. `lstart` has one-second granularity and both
    sides come from the same `ps` format, so a genuine descendant can never
    round to *earlier* than its own ancestor -- the comparison is
    inclusive for exactly that reason. An unparseable start time on either
    side drops the filter rather than the candidate, since "unknown" must
    not silently mean "excluded" in a check whose whole job is to narrow.
    """
    floor = started_epoch(started) if started is not None else None
    out = []
    for proc in snap.values():
        if proc.pid == pid or proc.ppid != 1:
            continue
        if floor is not None:
            when = started_epoch(proc.started)
            if when is not None and when < floor:
                continue
        out.append(proc)
    return out


def is_ui_shaped(proc):
    """Does this process contend for the window server?

    A plain `xcodebuild build` does not: it is load, not a collision, and
    treating it as one would starve the exclusive slot for every compile on the
    machine. Only a test run, a test runner, or the Simulator counts.

    Two exemptions and one tightening, each there because this predicate is
    load-bearing: its answer feeds the scheduler as capacity already spent:

    xcq's own CLI invocations are checked first and unconditionally excluded.
    An `xcq run --exclusive -- xcodebuild test ...` client's argv literally
    contains "xcodebuild" and "test" as trailing arguments describing what it
    will eventually run -- not what it currently is, while it is still waiting
    for its own turn. Without this, that waiting client is itself UI-shaped, is
    fed to `sched.grants` as capacity already spent, and waits on itself
    forever: an exclusive `xcq run` with this argv shape and no
    `--wait-timeout` would not fail, it would hang. The cost of this exemption
    being wrong -- a genuinely foreign process that happens to have "xcq"
    somewhere in its own argv -- is a false negative, which fails toward not
    detecting a stranger rather than toward a wedged queue, so it is the safe
    direction to be wrong in.

    `XCTRunner` and `-Runner` are required to look like a path to an
    executable, not a bare substring anywhere in the command: a bare
    substring match would flag an ordinary shell whose command merely
    contains "-Runner" with no path around it, occupying the exclusive slot
    for that shell's entire lifetime.

    The three halves below match differently on purpose, and deliberately
    stay that way rather than being unified. `xcodebuild` and its action are
    argv verbs, so matching them as substrings false-positives on any
    ordinary command that merely mentions both words separately — `grep -r
    xcodebuild test/`, a log filename, an editor argument — so that half
    tokenizes the command and requires an exact token match. `XCTRunner`,
    `-Runner` and `Simulator.app/...` are path fragments, not argv verbs, so
    those stay substring-based, but anchored to a path shape rather than
    appearing anywhere in a string.

    **The app under test is the fourth branch.** A real macOS XCUI run leaves
    several processes behind; without this branch `is_ui_shaped` flags the
    `xcodebuild` and the `-Runner` bundle but returns False for every launch of
    the app under test itself, because none of the three branches above has any
    notion of one. That is not cosmetic: `daemon.strangers` is the backstop the
    whole "fully-reaped wrapper with a live orphan" argument rests on -- an
    orphan it cannot see is an exclusive turn granted beside live UI work,
    which is the one collision this queue exists to prevent -- and a reader
    reasoning about `XCTRunner` would never notice the hole.

    Getting the *width* right matters more here than in the branches above, and
    in the opposite direction from `is_ui_shaped`'s other exemptions. Elsewhere
    a wrong answer costs a false negative (undetected). Here it costs a false
    positive, and a false positive occupies the machine's exclusive slot for
    the matched process's whole lifetime: matching "any `.app`" would make
    Safari, Mail or the user's editor starve every exclusive job on the machine
    forever, which is strictly worse than the hole being fixed. So the branch
    does not ask "is this an app"; it asks "is this an app **Xcode just
    built**", keyed on the executable running out of a derived-data products
    tree (`.../Build/Products/<Config>/Foo.app/Contents/MacOS/Foo`). Every app
    a person actually keeps running lives in `/Applications`,
    `/System/Applications` or `~/Applications` and can never match; the only
    things that do are products of a build, which on a typical machine exist as
    running processes essentially only during a test run. The test suite has
    the fixtures.

    Two limits of that key, stated rather than hidden. It misses an
    **iOS** app under test, which runs from a simulator's container
    (`.../CoreSimulator/Devices/<uuid>/data/Containers/Bundle/...`) with no
    `Build/Products` in sight -- acceptable because an iOS UI run brings up
    `Simulator.app`, which the third branch already matches, and the
    Simulator is what actually holds the window server. And it would match
    an app a developer launched by hand from Xcode rather than under test;
    that is a false positive by intent rather than by accident, since a GUI
    app from a build tree really is competing for focus with any XCUI run
    that starts next to it.
    """
    command = proc.command
    tokens = command.split()
    if any(os.path.basename(token) == "xcq" for token in tokens):
        return False
    if any(os.path.basename(token) == "xcodebuild" for token in tokens):
        return "test" in tokens or "test-without-building" in tokens
    for token in tokens:
        if "/XCTRunner" in token:
            return True
        if "Simulator.app/Contents/MacOS/Simulator" in token:
            return True
        # `-Runner` only counts as part of a `.app`/bundle path component --
        # the UI test runner's own bundle or executable name, e.g.
        # ".../MyAppUITests-Runner.app/Contents/MacOS/MyAppUITests-Runner" --
        # never a bare substring, which would let a harmless shell
        # command through (see `is_ui_shaped`).
        if ".app" in token:
            segments = token.split("/")
            if any(seg.endswith("-Runner") or seg.endswith("-Runner.app")
                   for seg in segments):
                return True
            if _is_a_just_built_app_executable(segments):
                return True
    return False


def _is_a_just_built_app_executable(segments):
    """Is this token `.../Build/Products/.../Foo.app/Contents/MacOS/Foo`?

    The `.../` between `Products` and the bundle is written loosely on
    purpose, and the code is looser than the canonical
    `Build/Products/<Config>/Foo.app` it was derived from: any number of
    segments may sit between them, including none. That is deliberate --
    the configuration directory is `Debug`, `Release`, or
    `Debug-iphonesimulator`, and Xcode has changed what goes there before
    -- and it is the harmless direction, because the segments it declines
    to constrain sit *inside* a derived-data products tree, which is the
    part actually carrying the safety argument.

    Split out of `is_ui_shaped` because the shape is the whole safety
    argument for that branch (see its docstring) and is easier to read --
    and to test -- as one named question.

    Deliberately exact rather than a substring test in both halves. The
    bundle half requires the executable to be the token's *last* segment,
    so `grep -r x .../Foo.app/Contents/MacOS/` -- a path that mentions the
    same directory as an argument -- does not match. The derived-data half
    requires `Build` and `Products` as *adjacent path segments* before the
    bundle, not the words anywhere in the string, so a directory merely
    called `build` or a file named `Products.json` does not qualify.
    """
    for i, seg in enumerate(segments):
        if not seg.endswith(".app"):
            continue
        # ".../Foo.app/Contents/MacOS/Foo", with the executable last: a
        # running process's argv[0], not a path handed to some other tool.
        if segments[i + 1:i + 3] != ["Contents", "MacOS"]:
            continue
        if len(segments) != i + 4 or not segments[i + 3]:
            continue
        for j in range(i - 1):
            if segments[j] == "Build" and segments[j + 1] == "Products":
                return True
    return False


def alive(pid, started, snap):
    """True only for this exact process, and never for a zombie.

    The zombie half is the one `os.kill(pid, 0)` cannot express: an unreaped
    child is still in the process table and still signalable, so a
    `kill(pid, 0)` liveness check calls a dead wrapper alive and never
    retires its row.
    """
    proc = snap.get(pid)
    if proc is None or proc.started != started:
        return False
    return not proc.state.startswith("Z")
