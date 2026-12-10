# How xcq works

xcq has two layers. Underneath is a lock that answers one question, "may this
job run right now?", and is the only thing that keeps two UI runs apart. On top
is a queue with a daemon that answers "who goes next?". This guide describes
both, how xcq sees test runs that never asked it anything, how it cleans up
after a job, and the one invariant that must not be broken.

## The lock

The lock files live under `$XCQ_HOME/locks/` (`~/.xcq/locks/` by default):

- `machine.lock` is the reader-writer lock over the Mac. A `--shared` job holds
  it shared and an `--exclusive` job holds it exclusively.
- `dd-<hash>.lock` is one lock per derived-data tree named with `--dd`, always
  held exclusively. The hash is of the tree's resolved path.

**Why `flock(2)`.** The failure that matters is not contention but a leaked
lock. A lock that a tool records in a file and removes on the way out is
released only on the exit paths the tool thought of; a SIGKILL, a panic or a
closed lid leaves it held, and every project on the Mac then waits on a job
that no longer exists. An `flock(2)` lock belongs to the kernel and is released
when its file is closed, which happens when the process dies, however it dies.
There is no cleanup path to get wrong.

**The wrapper holds the lock, not the job.** The wrapper is the `xcq run`
process, or for a submitted job the `xcq exec` process the daemon starts. It
takes the locks and then starts the job in a new session, so the job is its own
process group, and the job does not inherit the lock files. If the job held the
lock, every descendant would hold it too, and one lingering grandchild (Xcode
leaves those) would keep the Mac locked with no process anyone would think to
look at. The cost is the mirror image: a SIGKILLed wrapper releases the lock
while its job runs on. That is the lesser evil, since an orphan is visible in
`ps` and a wedged lock is not, and SIGTERM, SIGINT and SIGHUP are all
forwarded to the job.

**Lock order.** A job takes its derived-data lock first and the machine lock
second, so a job waiting on the machine-wide lock never holds a tree while it
waits.

**Holder records are advisory.** When a wrapper takes a lock it writes a small
JSON record under `$XCQ_HOME/holders/` so that `xcq status` can say who holds
the lock. Nothing about correctness reads these records. `xcq status` reads the
lock's real state from the kernel, so a holder that died without tidying up
shows as free, which it is.

`flock(2)` has no ordering and no writer preference: a steady trickle of shared
jobs would starve a waiting exclusive one, and waiters wake in no particular
order. That is what the queue adds.

## The queue and the daemon

The queue is a SQLite database, `$XCQ_HOME/queue.db`, in WAL mode because the
daemon and every client write to it at once. Every job is a row, in one of
these states:

| State | Meaning |
|---|---|
| `staged` | A submission whose environment is still being written. Never scheduled. |
| `waiting` | Queued for a turn. |
| `granted` | The daemon has granted a turn; the wrapper has not claimed it yet. |
| `running` | The wrapper has claimed the turn and holds, or is taking, the locks. |
| `done` | The job ran; its exit status is recorded. |
| `cancelled` | Cancelled, superseded, timed out while waiting, or ended by the run ceiling. |
| `lost` | Its process vanished, or it could not take its locks in time. |

A job's life: the client adds a `waiting` row, the daemon grants it, the
wrapper claims it (`granted` to `running`, in one atomic update that records the
wrapper's pid and start time), takes the locks, runs the job, and writes the
outcome itself. For `xcq run` the wrapper is the `run` process. For `xcq
submit` the daemon starts `xcq exec <id>`, from the daemon's own installation,
in a new session, with the environment recorded at submit and its output going
to `$XCQ_HOME/jobs/<id>/stdout.log`. A queued job therefore runs under the
version of xcq whose daemon starts it. The daemon passes on its own
`XCQ_HOME`, `XCQ_POLL` and `XCQ_GRANT_TIMEOUT` to the job when it has them
set.

**The tick.** The daemon wakes every `XCQ_POLL` seconds (0.2 by default) and,
in order: collects the exit status of wrappers it started, retires rows whose
process has died (see [operations.md](operations.md#recovery)), enforces the
run ceiling, grants turns, starts wrappers for granted submissions, and once a
day does housekeeping. It writes a heartbeat into `queue.db` on every tick; a
client counts the daemon as alive while the heartbeat is less than five
seconds old and its pid exists.

**What the daemon is not.** It holds no job's lock, and it is never asked
whether two jobs may overlap: `flock(2)` answers that, in the wrapper. Locks and
outcomes belong to the wrappers, so the daemon can crash, be killed or restart
and a running job does not notice. On restart it reads the queue from disk and
reconciles. A bug in the scheduler can waste time; it cannot put two exclusive
jobs on the screen at once.

**One daemon per root.** The daemon holds `$XCQ_HOME/daemon.lock` with
`flock(2)` for as long as it runs. A second daemon for the same root finds it
held and exits 0.

**No daemon means no queue.** A client that finds no live daemon starts one
with `launchctl kickstart`, and exits 69 if none answers within
`XCQ_START_TIMEOUT`. It never falls back to taking the lock directly: a queue
that silently stops ordering is the failure it exists to prevent. A `run` that
is already waiting checks on every poll that the daemon is still alive, and
starts it again if it died.

A grant that its wrapper does not claim within `XCQ_GRANT_TIMEOUT` seconds (10
by default) goes back to `waiting`, unless its wrapper or client is known to be
dead, in which case the row is lost.

## Scheduling

The scheduler is a pure function over the waiting and running jobs. Its rules,
in order:

1. A running or granted exclusive job stops everything else.
2. Nested jobs go first, whatever else is running.
3. Writer preference: a waiting exclusive job stops every new shared grant,
   including shared jobs queued ahead of it. It is granted once the shared
   jobs already running have finished.
4. First come, first served within a class, by job id.
5. One derived-data tree admits one job.

Rule 2 comes before rule 1 because it is a deadlock fix. A nested job already
holds machine capacity through its ancestor, which may be the exclusive job
itself, so granting it uses nothing new. Refusing it would deadlock: the parent
holds the machine lock and waits for its child; the child, which needs a
derived-data lock, would be held back by rule 3 behind a waiting exclusive job;
and that exclusive job waits for the parent. A nested job's claim is checked
rather than trusted: it counts only while its client is alive and the locks it
names are actually held.

The scheduler decides who goes next; `flock(2)` decides whether it is safe to
go. Even a granted job still has to take the lock, and the kernel will not let
it take a lock held in a conflicting mode.

## Strangers

A lock serialises only what asks it. A UI test run started without xcq never
touches the lock, so on the lock alone an exclusive job would start right next
to it. xcq therefore looks at the machine as well as at the queue.

**A UI-shaped process that no turn owns is a stranger, and a stranger occupies
the exclusive slot.** The daemon feeds each stranger to the scheduler as if it
were a running shared job. A waiting exclusive job is held back, which is what
"the screen is busy" means, while shared jobs carry on as before, unless any
exclusive job is waiting: writer preference then stops new shared grants too,
so nothing new starts (other than nested jobs) until the stranger exits.

A process is UI-shaped when it is one of:

- `xcodebuild` with `test` or `test-without-building` among its arguments;
- an `XCTRunner` or `*-Runner` app bundle (a UI test runner);
- Simulator.app;
- an executable running from inside an app bundle in a `Build/Products` tree,
  that is, an app Xcode just built, such as the app under test.

A plain `xcodebuild build` is not UI-shaped: it is load, not a collision, and
counting it would hold up every exclusive job behind every compile. An app
installed in the usual places, such as `/Applications`, never matches the last
rule. xcq's own processes are never strangers: a waiting `xcq run --exclusive
-- xcodebuild test …` has those very words in its command line and would
otherwise wait on itself.

The check happens twice. The daemon takes a process snapshot on its tick (at
most once a second, and only while something is queued or running) so that it
never grants an exclusive turn into a busy screen. Then the wrapper of an
exclusive job takes a fresh snapshot just before it takes the lock, because a
stranger can appear between the grant and the lock, and the wrapper is the
process that would collide. That second wait shares the `XCQ_ACQUIRE_TIMEOUT`
budget; if the stranger is still there when it runs out, the job is lost and
the wrapper says which process held the screen.

Strangers are always visible: `xcq status` prints a `stranger:` line for each
one, and a client that queues behind one says so (`— a stranger holds it: …`).
A false positive would hold the exclusive slot for as long as the process
lives, which is why it can never be silent.

## Process ownership

A process is identified by its pid and its start time as `ps` reports it,
never by a bare pid. A pid can be recycled, and a zombie still answers
`kill(pid, 0)`; the pair catches both. Every wrapper records its own pair when
it claims its turn.

A process belongs to a live turn when its chain of parents reaches that turn's
wrapper, or when it carries the turn's id in `XCQ_TURN`. For cleanup, the
marker is looked for only on processes that have been re-parented to launchd
(pid 1) and started no earlier than the wrapper. The wrapper sets `XCQ_TURN`,
and `XCQ_HELD`, in the environment it gives the job. The marker is
read with `ps eww`, which shows no environment at all for hardened system
binaries, so it reaches a plain script that daemonizes but not Xcode's own
tools.

## Cleanup

**On every exit path the wrapper kills the job's process group:** SIGTERM, up
to two seconds' grace, then SIGKILL. The job outliving its lock is the
collision xcq exists to prevent.

**Then it reaps what the turn still owns outside that group,** such as a child
that called `setsid` and left it: SIGTERM, two seconds, SIGKILL, re-checking
each process's identity just before every signal. This happens after the lock
files are closed, so nothing outside the queue waits for cleanup that needs no
lock. The job's row stays `running` until the wrapper writes the outcome, so
the next turn in the queue does wait for it. A reap typically takes tens of
milliseconds, and about two seconds when a process ignores SIGTERM.

It signals only what ownership proves belongs to the turn, never anything
inferred from timing. `testmanagerd` and `CoreSimulatorService` are never
signalled at all: launchd owns them and every test run on the Mac shares them,
so killing one is not cleanup.

**What it cannot reap, it names.** When a real XCUI run's wrapper is killed,
`xcodebuild`, the UI test runner and relaunches of the app under test can
survive, and none of them is reachable: `testmanagerd` launches the runner and
the app directly, so they were never in the job's process tree, and many of
them start after any snapshot could have seen them. xcq does not kill them.
They are strangers, so they hold the exclusive slot until they exit, and when
one began while a live turn held the lock, `xcq status` adds an `orphan:` line
that names the turn. That line is a correlation in time and nothing more, and
nothing in xcq acts on it; it is there so that a person knows which run to
blame before killing anything by hand.

## The one invariant

**The lock must be released when its holder dies, by any means.** A lock that
leaks on SIGKILL blocks every project on the Mac on a job that no longer
exists, until a person works out why, and that is strictly worse than no lock
at all. This is why the lock is `flock(2)` and not a file xcq writes and
removes, why nothing about correctness reads the holder records, why the daemon
never holds a job's lock, and why the shell suite's `t_kill_releases_the_lock`
exists. A change that makes correctness depend on a file xcq tidies up, or on
the daemon being alive, breaks it.

## Files under `XCQ_HOME`

| Path | What it is |
|---|---|
| `queue.db` | The queue, with SQLite's `-wal` and `-shm` files beside it. |
| `daemon.lock` | Held by the running daemon. |
| `locks/` | `machine.lock` and one `dd-<hash>.lock` per derived-data tree. |
| `holders/` | Advisory holder records, for `xcq status`. |
| `jobs/<id>/stdout.log` | A submitted job's output. |
| `jobs/<id>/env.json` | A submitted job's recorded environment, until the job is claimed (see [operations.md](operations.md#how-long-envjson-lives)). |
