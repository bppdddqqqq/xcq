# Using xcq

This guide covers every command and flag, coalescing, derived-data locks,
nesting, the exit codes, and calling xcq from an agent whose tool calls have a
time limit. For what happens underneath, see
[how-it-works.md](how-it-works.md); for running the service, see
[operations.md](operations.md).

## Choosing a mode

Every job is either `--exclusive` or `--shared`, and one of the two is
required.

`--exclusive` is for jobs that touch single-instance, machine-wide UI state:

- any macOS XCUI suite;
- any iOS UI run: it brings up Simulator.app in the same login session, so it
  contends with macOS XCUI runs for the same window server;
- anything that screenshots, records or drives the UI from outside the app.

Everything else is `--shared`: builds (a plain `xcodebuild build` included),
unit suites, linters. Exclusive does not mean "slow"; it means "needs the
screen".

## Commands

`xcq --help` prints a usage summary on stderr and exits 64. The commands:

```
xcq run (--shared | --exclusive) [--dd PATH] [--label TEXT]
        [--wait-timeout SECONDS] [--no-caffeinate] -- COMMAND [ARG...]
xcq submit (--shared | --exclusive) [--dd PATH] [--label TEXT]
           [--coalesce-key KEY] [--no-coalesce] -- COMMAND [ARG...]
xcq wait [--timeout SECONDS] (ID... | --all)
xcq log [-f] ID
xcq cancel [--force] (ID... | --all)
xcq status
xcq prune [--days N]
xcq daemon --foreground
xcq --version
```

`xcq status` also takes `--json` and `--all` (below). Everything after `--` is
the job's own command line and reaches it untouched.

### `xcq run`

Waits for a turn, takes the locks, runs the command, and exits with its status.
The command runs in the current directory, with your environment, and its
output goes to your terminal.

| Flag | Meaning |
|---|---|
| `--shared` / `--exclusive` | The lock mode (one is required). |
| `--dd PATH` | Also take this derived-data tree exclusively. See [Derived-data trees](#derived-data-trees---dd). |
| `--label TEXT` | What `xcq status` calls the job. Defaults to the command's basename. |
| `--wait-timeout SECONDS` | Give up waiting for a turn after this long. Default: wait forever. |
| `--no-caffeinate` | Do not hold a sleep assertion while the job runs. |

What you see on stderr:

- `xcq: queued as #N (M waiting)` when the job has to wait, followed by what it
  is waiting behind (`— held by …`, or `— a stranger holds it: …` for a UI run
  that did not go through xcq). This is printed when the job queues and again
  if it gives up, not in between; `xcq status` is always the current answer.
- `xcq: #N granted after Ns` once a job that queued gets its turn. A job granted
  at once prints nothing.
- `xcq: gave up waiting for a turn` when `--wait-timeout` expires. The job is
  recorded as cancelled and `run` exits 75.

**`--wait-timeout` bounds only the wait for a turn.** A turn can only arrive on
a daemon tick, so the timeout is floored at four ticks plus half a second (1.3
seconds at the default tick). `--wait-timeout 0` therefore means "give the
daemon one chance to answer", not "try the lock once". Once the turn is
granted, taking the lock itself has a separate budget, `XCQ_ACQUIRE_TIMEOUT`
(60 seconds by default), which `--wait-timeout` does not extend. That budget
covers a lock held by something outside the queue and, for an exclusive job,
a stranger that appeared after the grant. If it runs out, the job is recorded
as lost and `run` exits 75.

**Signals.** Until the job has started, Ctrl-C (or SIGTERM, or SIGHUP when it
is not ignored) cancels the job and `run` exits 128 plus the signal number, 130
for Ctrl-C. Once the job has started, those signals are forwarded to the job's
process group and `run` exits with the job's status.

**The sleep assertion.** By default the wrapper runs `caffeinate -dimsu` for as
long as the job runs, which keeps the display awake and stops the Mac from
idle-sleeping under the job. `--no-caffeinate` turns that off for `run`;
`submit` always holds it.

If a cancel or the run ceiling ended the job, `run` prints the reason after the
job's output, for example `xcq: #12 ended: cancelled by the user`.

### `xcq submit`

Queues a job and returns at once, printing the job id on stdout. The daemon
starts the job when its turn comes. It runs in the directory you submitted
from, in the environment you submitted with, with no terminal: stdin is
`/dev/null`, and stdout and stderr go to the job's log (`xcq log`).

The environment is recorded in full except for `XCQ_HELD`, `XCQ_TURN`,
`SSH_AUTH_SOCK`, `OLDPWD` and `TERM_SESSION_ID`. A submitted job inherits no
locks from its submitter.

| Flag | Meaning |
|---|---|
| `--shared` / `--exclusive`, `--dd PATH`, `--label TEXT` | As for `run`. |
| `--coalesce-key KEY` | Use this key for coalescing instead of the computed one. |
| `--no-coalesce` | Never supersede, or be superseded by, another submission. |

`submit` takes no `--wait-timeout`, because nothing waits for the turn, and it
rejects `--no-caffeinate` with exit 64: a submitted job is the unattended case,
which is exactly when the sleep assertion matters.

`submit` exits 75 if a newer identical submission superseded this one while it
was still being queued.

### Coalescing

A submission's coalescing key is computed from the repository root, the
branch, the commit, the lock mode, the resolved `--dd` path and the command
line. When a submission is queued, every older queued submission with the same
key is cancelled with the reason `superseded by #N`, and `submit` says so on
stderr (`xcq: superseded #A, #B`). The point is to drop a run queued for a
commit that has since been replaced, instead of spending a whole test run on
an answer nobody wants.

- Only jobs that are still waiting are superseded. A granted or running job is
  never touched; stopping one is `xcq cancel`'s business.
- A work tree with uncommitted changes or untracked files gets no key and is
  never coalesced: the commit is not the whole input, so two jobs at that
  commit are not the same job. The same holds outside a git repository, and
  when `git status` fails.
- `--coalesce-key KEY` replaces the computed key, and applies whatever state
  the work tree is in.
- `--no-coalesce` opts the submission out.
- `xcq run` never coalesces and is never superseded.

### `xcq wait`

```
xcq wait [--timeout SECONDS] (ID... | --all)
```

Blocks until each job has finished, then exits with:

- `0` if every job finished with status 0;
- otherwise the first non-zero result, in the order the jobs are given (by id
  for `--all`): a job that ran to completion gives its own exit status, and a
  job that was cancelled, superseded or lost gives 75.

`--timeout` bounds the wait itself. When it expires, `wait` prints `xcq: still
waiting for #N` and exits 75; the job keeps its place and keeps running. It is
separate from any job's own `--wait-timeout`.

`--all` means every job that is waiting, granted or running when `wait`
starts. An id that does not exist exits 64. If a job is not finished and no
daemon is running, `wait` starts one, as `run` and `submit` do; `wait` on a
finished job needs no daemon.

### `xcq log`

```
xcq log [-f] ID
```

Prints a submitted job's log, byte for byte, so output that is not valid
UTF-8 comes through intact. The log file appears when the daemon starts the
job. Once it exists, `log` prints it and exits 0, even if it is still empty,
and `-f` keeps following it until the job finishes. Until then, `log` exits 75
at once, with or without `-f`: it does not wait for a log to appear. It also
exits 75 for a submitted job that ended before the daemon started it
(cancelled, superseded or lost while waiting), and always for a job started
with `xcq run`, whose output went to the terminal and which never has a log
file. An id that does not exist exits 64.

### `xcq cancel`

```
xcq cancel [--force] (ID... | --all)
```

| Job state | What `cancel` does |
|---|---|
| waiting | Cancels it: `#N cancelled`. |
| granted or running | Flags it for cancellation and sends SIGTERM to its wrapper, which forwards it to the job: `#N signalled`. The job ends as cancelled. |
| finished | Nothing: `#N already done` (or `cancelled`, `lost`). |

The wrapper is identified by its pid and its start time, and `cancel` re-reads
the start time before it signals, so a pid that now belongs to another process
is never signalled. If the wrapper is gone, `cancel` prints `#N flagged for
cancellation; wrapper P is gone (nothing signalled)`. A wrapper with no
recorded start time is not signalled either; `cancel --force` deals with that
row.

`--all` cancels every job that is waiting, granted or running.

`--force` is not a stronger cancel; on a running job it does less. It never
signals anything: it retires the row only when the turn is provably over, and
otherwise refuses and leaves the job alone. It takes explicit ids only, never
`--all`. See [operations.md](operations.md#cancel---force) for when to use it.

`cancel` exits 0, 64 for an id that does not exist or for `--force --all`, and
75 when `--force` refused at least one id.

### `xcq status`

```
xcq status [--json] [--all]
```

```
machine: held (exclusive) — ui-tests (macOS) (exclusive, pid 40321, 214s)
daemon: running
stranger: 49115 /tmp/dd/Build/Products/Debug/MyApp.app/Contents/MacOS/MyApp (12s)
orphan: 49115 /tmp/dd/Build/Products/Debug/MyApp.app/Contents/MacOS/MyApp (12s) — began during turn #12's hold; timing, not ownership, and nothing is killed on it
  #12   running  exclusive ui-tests (macOS)           218s  main  held 214s
  #13   waiting  shared    test.sh                      9s  main
```

- `machine:` is `free`, or `held (MODE)` followed by who holds it. The state is
  read from the lock itself; the names come from advisory holder records.
- One indented line per derived-data lock that is held, with the holder's
  directory.
- `daemon:` is `running` or `not running`.
- `stranger:` lines name UI-shaped processes that no turn owns: pid, command
  and age. They appear only when there is one. See
  [how-it-works.md](how-it-works.md#strangers).
- `orphan:` lines mark a stranger that started while a live turn held the
  lock, which usually means that turn's test run left it behind. This is a
  correlation in time and nothing more; xcq never acts on it.
- One line per job: id, state, mode, label, time since it was queued, branch,
  and for a running job how long it has held its turn (`held Ns`). A finished
  job also shows why it ended.

Without `--all`, only waiting, granted and running jobs are listed. `--all`
lists every job, finished ones included. `--json` prints an object with the
keys `machine`, `daemon`, `jobs` (each job's stored fields plus
`held_seconds`), `strangers` and `orphans`; every key is always present.
`status` never starts the daemon.

### `xcq prune`

```
xcq prune [--days N]
```

Deletes finished jobs (done, cancelled or lost) that ended more than `N` days
ago, 7 by default, together with their job directories, and prints how many it
removed. `N` must be a non-negative, finite number; an unknown option or a bad
value exits 64 rather than pruning on the default. The daemon does the same
every day on its own ([operations.md](operations.md#housekeeping)).

### `xcq daemon --foreground`

Runs the queue daemon in the foreground. This is what the Homebrew service
runs. Run it by hand only for a lock root of your own (see `XCQ_HOME` below).
It exits 0 at once if another daemon already serves the same root.

### `xcq --version`

Prints `xcq 1.0.0`.

## Derived-data trees (`--dd`)

Two shared jobs may run at the same time, but a derived-data tree is not safe
for two builds at once: two test runs sharing one tree fail in ways that look
like real test failures. `--dd PATH` adds an exclusive lock on that tree,
whatever the job's own mode, and the scheduler grants at most one job per
tree.

The path is resolved against the current directory, with symlinks followed, so
`.build/dd`, `./.build/dd/` and the absolute path are one lock. Locks are taken
tree first, then the machine lock, so a job waiting on the machine lock never
holds a tree while it waits. xcq does not pass the path to your command; pass
it yourself (for example with `xcodebuild -derivedDataPath`).

## Nesting

`xcq` inside `xcq` would deadlock on its own: `flock(2)` locks belong to an
open file, so an inner job waits for a lock its own ancestor holds and will
never release. xcq passes the locks a job holds down to its children in
`XCQ_HELD`, keyed by lock root and then by lock name, and the inner `xcq` uses
it:

- A nested job whose locks an ancestor already holds runs at once, without a
  queue entry and without needing the daemon.
- A nested job that needs a lock its ancestors do not hold (a `--dd` tree,
  say) is queued, and the scheduler grants it ahead of everything else, since
  its ancestor already holds machine capacity.
- `--exclusive` inside `--shared` cannot be satisfied: the outer shared lock is
  held until the inner job ends, so it cannot be upgraded. It is refused with a
  message and exit 64 rather than left to hang.
- An inner job with a different `XCQ_HOME` is in a different lock root and
  takes its own locks there.

A submitted job inherits no locks, so it queues like any other job. Waiting for
one from inside an exclusive run waits forever: the submitted job cannot start
until the exclusive run ends.

## Environment variables

| Variable | Default | Meaning |
|---|---|---|
| `XCQ_HOME` | `~/.xcq` | The lock root: the queue, the lock files and the job logs. A different root is an independent lock and queue. The Homebrew service serves `~/.xcq`; another root needs its own daemon (`xcq daemon --foreground` run with the same `XCQ_HOME`). |
| `XCQ_MAX_RUN` | `3600` | Daemon. The run ceiling in seconds; `0` or a negative value disables it, and a value that is not a finite number falls back to the default. |
| `XCQ_POLL` | `0.2` | Daemon. Seconds between ticks. A client reads it too, for the `--wait-timeout` floor. |
| `XCQ_GRANT_TIMEOUT` | `10` | Daemon. How long a grant may stay unclaimed before the daemon takes it back. |
| `XCQ_ACQUIRE_TIMEOUT` | `60` | Wrapper. How long a granted job may wait to take its locks and, if exclusive, for strangers to leave. |
| `XCQ_START_TIMEOUT` | `5` | Client. How long a client waits for a daemon it has started to answer. |
| `XCQ_KICKSTART` | | Client. A command to run instead of `launchctl kickstart` when no daemon answers. The test suites use it to start their own daemons. |
| `XCQ_HELD`, `XCQ_TURN` | | Set by xcq in a job's environment: the locks its ancestors hold, and its turn id. Do not set them yourself. |

The daemon's variables reach the Homebrew service only through its environment
file ([operations.md](operations.md#configuration)). For a submitted job, the
wrapper reads `XCQ_ACQUIRE_TIMEOUT` from the environment recorded at submit.

## Exit codes

| Code | From | Meaning |
|---|---|---|
| the job's own | `run`; `wait` on a job that ran to completion | The command's exit status: 128 plus the signal number if a signal ended it, 127 if it could not be started. |
| `0` | `submit`, `cancel`, `status`, `log`, `prune` | Success. |
| `64` | any | Usage: a bad or missing flag (`--help` included), `--no-caffeinate` on `submit`, a negative or non-finite `prune --days`, `--force` with `--all`. Nesting: `--exclusive` inside `--shared`. A job id that does not exist (`wait`, `log`, `cancel`). |
| `69` | `run`, `submit`, `wait` | The queue daemon is not running and could not be started within `XCQ_START_TIMEOUT`. |
| `75` | `run`, `submit`, `wait`, `log`, `cancel` | No result; the causes are listed below. |
| `78` | any command that opens the queue | The queue database has a schema version newer than this xcq understands. One line on stderr. |
| `128` + N | `run` | Signal N arrived before the job started (130 for Ctrl-C while queued). |

`75` has five causes, and none of them means the job itself failed:

- **A wait timed out:** `run --wait-timeout` expired before a turn came, or
  `wait --timeout` expired before the job finished.
- **Cancelled:** `xcq cancel` cancelled the job while `run` was still waiting
  for its turn, or `wait` found the job cancelled (by `xcq cancel` or by the
  run ceiling). A `run` whose job was already running when it was cancelled
  exits with the job's own status instead, typically 143.
- **Superseded:** a newer identical submission retired the job, reported by
  `submit` when it happens while that job is still being queued, and by `wait`.
- **Lost:** the job's wrapper or client vanished, its locks could not be taken
  within `XCQ_ACQUIRE_TIMEOUT`, or a stranger still held the screen when that
  budget ran out.
- **Refused:** `cancel --force` refused at least one id because its turn is
  still alive.

`log` also exits 75 when a job has no log file, which is always the case for
a job started with `xcq run`.

The exit code alone does not tell the causes of 75 apart. `xcq status --all`
shows why each finished job ended, and `xcq log ID` shows a submitted job's
output.

## Calling xcq from an agent with a time limit

An agent's tool call often has a hard time limit. A foreground `xcq run`
spends that budget on the queue wait plus the run, and when the budget runs
out the caller kills it: the run exits partway, usually 143, and its work is
lost. A single long test run, or the wait behind one, can use up most of a
ten-minute limit.

Split the work into calls that each finish well under the limit
(`./scripts/test.sh` stands for your own project's test script):

```sh
id=$(xcq submit --shared -- ./scripts/test.sh)   # returns at once with the job id
xcq wait --timeout 540 "$id"                     # 75 and "still waiting" if not done yet
xcq wait --timeout 540 "$id"                     # ask again; the job kept running
xcq log "$id"                                    # the output, once it is done
```

- A `wait` that times out does not cancel the job. The daemon started the
  job, not the caller, so it keeps its place and keeps running, and the next
  `wait` picks it up. Once the job has finished, `wait` exits with its status.
- If the agent can run a tool call in the background, `xcq run` as a
  background call also works: the run is then not under the foreground limit.
- `xcq: #N granted after Ns` on a `run`'s stderr shows how much of the budget
  went to the queue, if the caller is killed later.
