# xcq

A machine-wide lock and queue for test runs on macOS.

## What it is

A macOS XCUI run takes over the window server. The frontmost app, the
keyboard and the pointer are single-instance state, so two UI test runs at
once do not give two results: they corrupt each other. Builds, unit suites and
most other checks touch none of that and can run alongside anything.

So xcq is a reader-writer lock over the Mac, not a mutex:

- `--exclusive` is for anything that drives a UI: a macOS XCUI suite, an iOS
  UI run (it brings up Simulator.app in the same login session), anything that
  screenshots, records or drives the screen. An exclusive job runs alone.
- `--shared` is for everything else. Shared jobs run alongside each other.

The lock is `flock(2)`, held by a small wrapper process for as long as the job
runs. The kernel releases it when that process dies, however it dies, so two
exclusive jobs can never hold the lock at once and a crashed run cannot leave
the Mac locked. (A wrapper killed with SIGKILL releases the lock while its job
may keep running; [how it works](docs/how-it-works.md) explains why.)

A launchd daemon sits in front of the lock and orders the queue: first come,
first served, except that a waiting exclusive job stops new shared jobs from
starting until it has had its turn. The daemon also runs submitted jobs with
no terminal attached, and it holds exclusive jobs back while a UI test run
that never went through xcq is on the screen. It never holds a job's lock,
so a daemon crash or restart does not affect a job that is already running.

## Requirements

- macOS 12 or later
- [Homebrew](https://brew.sh)
- the system `/usr/bin/python3`, which comes with Xcode and with the Xcode
  Command Line Tools; xcq uses only its standard library

## Install

```sh
brew tap bppdddqqqq/xcq https://github.com/bppdddqqqq/xcq
brew trust --formula bppdddqqqq/xcq/xcq
brew install xcq
brew services start xcq
```

The formula lives in this repository, so the repository is the tap. Homebrew
will not load a formula from a third-party tap until you trust it; the second
line trusts this one formula, not the whole tap.

Run `brew services start xcq` from a Terminal in your GUI login session, not
over SSH. Started outside the GUI session, the daemon writes one line to its
log and exits, because UI jobs could not drive the UI from there.

To check: `xcq --version` prints `xcq 1.0.0`, and `xcq status` shows
`daemon: running`.

## Quick start

```sh
xcq run --shared    -- ./scripts/test.sh SomeSuite         # unit suites, builds, checks
xcq run --exclusive -- ./scripts/preflight.sh              # anything that drives a UI
xcq run --shared --dd .build/test-dd-macos -- ./scripts/test.sh SomeSuite  # and its derived-data tree
xcq status
```

`./scripts/test.sh` and `./scripts/preflight.sh` stand for your own project's
scripts; they are not part of xcq. `xcq run` waits for a turn, runs the command
in the current directory with its output on your terminal, and exits with the
command's own status. `--dd PATH` also takes that derived-data tree
exclusively, so two jobs never build into one tree at once, even when both are
shared. `xcq status` shows who holds the lock, whether the daemon is running,
and what is queued.

For a job that should run without a terminal attached, `xcq submit` queues it
and prints its id at once; `xcq wait`, `xcq log` and `xcq cancel` take that id.
See [docs/usage.md](docs/usage.md).

## Exit codes

| Code | Meaning |
|---|---|
| the job's own | `xcq run`, and `xcq wait` on a job that ran to completion |
| `64` | Bad command line, an `--exclusive` job nested inside a `--shared` one, or a job id that does not exist |
| `69` | The queue daemon is not running and could not be started |
| `75` | No result: a wait timed out, or the job was cancelled, superseded or lost, or `cancel --force` refused an id |
| `78` | The queue database has a schema version newer than this xcq understands |

The full table, with every cause, is in
[docs/usage.md](docs/usage.md#exit-codes).

## Configuration

The daemon ends a turn that has held the lock for longer than `XCQ_MAX_RUN`
seconds. The default is 3600; `0` disables the ceiling. The service does not
see your shell's environment, so set it in Homebrew's environment file for the
service:

```sh
mkdir -p ~/.homebrew/services
echo 'XCQ_MAX_RUN=5400' >> ~/.homebrew/services/xcq.env
brew services restart xcq
```

Homebrew merges that file into the service's environment on `brew services
start` and `restart`, and keeps it across upgrades. The other settings are in
[docs/operations.md](docs/operations.md#configuration).

## Upgrading

```sh
brew upgrade xcq && brew services restart xcq
```

Homebrew does not restart a running service when it upgrades it. If you skip
the restart, the old daemon exits 1 on its next tick after `brew upgrade` has
removed its files (which it does by default), and launchd starts the installed
version. See [docs/operations.md](docs/operations.md#after-an-upgrade).

## Uninstalling

```sh
brew services stop xcq && brew uninstall xcq
brew untrust --formula bppdddqqqq/xcq/xcq
```

If you created `~/.homebrew/services/xcq.env` (see [Configuration](#configuration)),
remove that file too.

The queue history, the job logs and the lock files stay in `~/.xcq`. To discard
them too, run `rm -rf ~/.xcq`, but only after the stop: a daemon that is still
running would go on writing to the deleted queue database, which no new client
can see, and `xcq run` and `xcq submit` would exit 69 until that daemon was
restarted.
`brew untap bppdddqqqq/xcq` removes the tap.

## Known limitations

- `XCQ_TURN` is not namespaced by lock root: two queues with different `XCQ_HOME`s on one Mac can mint the same turn id, and the run ceiling's SIGKILL can then reach the other queue's processes.
- When the daemon decides whether a running job's turn is dead, it asks whether the machine lock is held at all, not whether it is held in the mode that job claimed.
- A grant that is never claimed is revoked and granted again with no cap on the cycle; the cost is noise in the logs.
- A submission can be left in the `staged` state for good if its submitter is killed with SIGKILL mid-submit and its pid is then reused; the row takes no capacity and blocks nothing.
- Stranger detection treats any app running out of a `Build/Products` tree as one Xcode just built: it goes by the path, not by when the app was built.
- Process identity is a pid plus its `ps` start time, which has one-second granularity, so a pid reused within the same second is indistinguishable.
- Unattended runs have been measured once, briefly, on one Mac, with plain shell commands as jobs: the queue kept serving with the screen locked and with the lid closed on AC power. UI tests with the screen locked, long unattended stretches and battery power have not been measured; `scripts/measure-unattended.sh` repeats the screen-lock and lid-on-AC measurements ([docs/operations.md](docs/operations.md#unattended-runs)).
- There is no fair share between projects and there are no priorities.
- There is one exclusive slot per Mac.

## Development

```sh
git clone https://github.com/bppdddqqqq/xcq && cd xcq
/usr/bin/python3 xcqlib-test.py         # the unit suite
./xcq-test.sh                           # the shell suite, then the unit suite
./xcq-test.sh t_kill_releases_the_lock  # only the named shell tests
```

Every test runs against a throwaway `XCQ_HOME`. `xcq-test.sh` refuses to start
while a UI-shaped process is running anywhere on the Mac, because its exclusive
tests would wait behind it.

Never run `./xcq` from a checkout with `XCQ_HOME` unset. It would use the
installed queue in `~/.xcq`, and a checkout with a newer schema would migrate
that database in place, after which the installed xcq refuses it (exit 78). Use
a throwaway root with a daemon of its own, in a subshell so that `XCQ_HOME`
does not stay set in your shell. `XCQ_KICKSTART` replaces the `launchctl
kickstart` a client runs when no daemon answers, so a slow daemon here never
starts the installed agent:

```sh
(
  export XCQ_HOME="$(mktemp -d)"
  export XCQ_KICKSTART=/usr/bin/true   # never kickstart the installed agent
  ./xcq daemon --foreground &
  daemon=$!
  sleep 1
  ./xcq run --shared -- echo hello
  kill "$daemon"
)
```

## Using xcq from an AI coding agent

[`skills/xcq/SKILL.md`](skills/xcq/SKILL.md) is an
[Agent Skill](https://docs.claude.com/en/docs/claude-code/skills) that tells a
coding agent such as Claude Code when to go through xcq, which mode to pick,
how to stay inside a tool call's time limit with `submit` and `wait`, and how
to read the exit codes. xcq does not need it to run. To install it for every
project on your Mac:

```sh
mkdir -p ~/.claude/skills/xcq
curl -fsSL https://raw.githubusercontent.com/bppdddqqqq/xcq/main/skills/xcq/SKILL.md \
  -o ~/.claude/skills/xcq/SKILL.md
```

Or put it under one project's `.claude/skills/xcq/` instead.

## Docs

- [docs/usage.md](docs/usage.md): every command and flag, coalescing, `--dd`,
  nesting, the full exit codes, and calling xcq from an agent with a time limit.
- [docs/how-it-works.md](docs/how-it-works.md): the lock, the queue and the
  daemon, scheduling, strangers, process ownership and cleanup, and the one
  invariant not to break.
- [docs/operations.md](docs/operations.md): the service and its log,
  configuration, housekeeping, recovery, permissions, upgrades, and unattended
  runs.

## License

Apache-2.0. See [LICENSE](LICENSE).
