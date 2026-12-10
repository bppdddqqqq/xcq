# Operating xcq

This guide covers the Homebrew service and its log, configuration,
housekeeping, recovering from a stuck job, permissions, the GUI-session rule,
upgrades, and running jobs while nobody is at the Mac. Installing and
uninstalling are in the [README](../README.md#install).

## The service

`brew services start xcq` installs a LaunchAgent with the label
`io.github.bppdddqqqq.xcq`, starts it, and starts it again at every login. It
runs `xcq daemon --foreground`. To see how it is doing:

```sh
xcq status                                                 # "daemon: running" or "not running"
brew services info xcq                                     # Homebrew's view
launchctl print "gui/$(id -u)/io.github.bppdddqqqq.xcq"    # launchd's view, including the last exit
tail -f "$(brew --prefix)/var/log/xcq.log"                 # the daemon's log
```

**When it exits.** launchd restarts the daemon only after a failed exit, never
after a clean one.

| Exit | When | launchd |
|---|---|---|
| `0` | Another daemon already serves the same root. | leaves it stopped |
| `0` | It received SIGTERM or SIGINT. | leaves it stopped |
| `0` | launchd started it outside the GUI login session ([below](#the-gui-session)). | leaves it stopped |
| `1` | Its ticks failed ten times in a row over at least 30 seconds. One good tick resets the count. | restarts it |
| `1` | Its own files are gone, as after an upgrade ([below](#after-an-upgrade)). | restarts it, as the installed version |

A tick that fails once is logged and the daemon carries on; running jobs are
safe meanwhile, because their locks belong to their wrappers.

**Started on demand.** When the daemon is not running, `xcq run`, `xcq submit`
and `xcq wait` (on a job that has not finished) start it with `launchctl
kickstart` and wait up to `XCQ_START_TIMEOUT` seconds for it to answer. That
works only while the service is loaded: after `brew services stop xcq`, those
commands exit 69 until `brew services start xcq`. `status`, `log`, `cancel` and
`prune` never start the daemon.

**The log** is `$(brew --prefix)/var/log/xcq.log`, which receives the daemon's
stdout and stderr. xcq never rotates or truncates it. Lines worth knowing:

| Line | Meaning |
|---|---|
| `xcq: tick failed: …` | One tick raised; the daemon carries on. |
| `xcq: N consecutive tick failures over Ns; exiting 1 for a fresh start` | See the table above. |
| `xcq: a daemon is already running for PATH` | A second copy exited 0. |
| `xcq: not in the GUI login session (…)` | See [The GUI session](#the-gui-session). |
| `xcq: this daemon's own files are gone (an upgrade?); …` | See [After an upgrade](#after-an-upgrade). |
| `xcq: #N exceeded the run ceiling (Ns); terminating` | See [The run ceiling](#the-run-ceiling). |
| `xcq: housekeeping: PASS failed: …` | One housekeeping pass failed; it is retried on the next tick while another pass still has work, and a day later once all are out of work. |

## Configuration

The service does not see your shell's environment. Homebrew merges
`~/.homebrew/services/xcq.env` into the service's environment when it starts
or restarts the service, and keeps the file across upgrades. The file holds
`KEY=value` lines, and lines starting with `#` are comments. If you set
`XDG_CONFIG_HOME`, the file is `$XDG_CONFIG_HOME/homebrew/services/xcq.env`
instead. Homebrew skips the file if it is group- or world-writable.

```sh
# ~/.homebrew/services/xcq.env
XCQ_MAX_RUN=5400
```

```sh
brew services restart xcq
```

The variables that matter to the daemon are `XCQ_MAX_RUN` (the run ceiling),
`XCQ_POLL` (seconds between ticks) and `XCQ_GRANT_TIMEOUT` (how long a grant
may go unclaimed); [usage.md](usage.md#environment-variables) lists them all
with their defaults. Leave `XCQ_HOME` unset for the service: clients use
`~/.xcq` by default, and a client and its daemon must use the same root.

A submitted job does not run in the service's environment. It runs in the
environment recorded when it was submitted.

## Housekeeping

Once a day the daemon cleans up on its own:

- it deletes finished jobs that ended more than 7 days ago, with their
  `jobs/<id>/` directories, as `xcq prune` does;
- it removes `env.json` files that finished jobs still have;
- it removes derived-data lock files (`locks/dd-*.lock`) that no job has taken
  for 7 days, and their holder directories when empty. `machine.lock` is never
  removed.

`xcq prune` by hand does only the first of these.

The work is done in batches of 500 rows or files per pass per tick, until every
pass comes up short, so no single tick stalls. The first run is 24 hours after
the daemon first starts, not at once. The time of the next run is stored in
`queue.db`, so a restart neither runs it early nor puts it off. A pass that
fails is logged and does not fail the tick. It counts as out of work: the next
run is a day later once every pass is, and until then the failing pass is
retried, and logged, on every tick.

Removing a lock file that someone is about to lock could let two processes
each hold an "exclusive" lock on different files at one path. So a lock file is
removed only while the sweep itself holds it exclusively, after checking that
the path still names that file, and a process that takes a lock checks
afterwards that the path still names the file it locked, and opens it afresh if
not.

## How long `env.json` lives

`xcq submit` writes the submitting shell's environment, minus the five
variables listed under [`xcq submit`](usage.md#xcq-submit), to
`jobs/<id>/env.json`, mode `0600`, because the job the daemon starts must run
in it. The file is deleted as soon as the job's wrapper has claimed its turn;
by then the wrapper holds the environment in its own process. It is not
deleted earlier, because a grant that is revoked before the claim is granted
again and the new wrapper reads the file. A job that ends without ever being
claimed (cancelled, superseded or lost while waiting) leaves the file behind
until housekeeping removes it.

Secrets are not filtered out; only those five variables are dropped. A
submitted build can legitimately need a signing identity or an API key, and
dropping one silently would make the job fail in a way nobody could trace to
xcq. So the environment, secrets included,
is on disk in clear from the submit until the claim (or, for a job that never
starts, until housekeeping), under the private root described in
[Permissions](#permissions).

## Recovery

### What the daemon retires on its own

On every tick the daemon looks for rows whose process has died:

- A `running` row is retired as lost when all three of these hold: its wrapper
  is not alive by its exact pid and start time (it is gone, its pid now belongs
  to another process, or it is a zombie); no live process still descends from
  it; and the machine lock is free. If a cancel had been requested, the row
  ends as cancelled instead. There is no short timeout on a running row,
  because a slow build cannot be told from a dead one; the only time limit is
  the [run ceiling](#the-run-ceiling).
- A `granted` row whose wrapper (or, for `xcq run`, whose client) has died is
  lost; one that is simply not claimed within `XCQ_GRANT_TIMEOUT` goes back to
  `waiting`.
- A `waiting` row from `xcq run` whose client has died is lost. A submitted job
  is meant to outlive its submitter and is left alone.
- A `staged` row whose submitter died mid-submit is lost.

One case is retired even though work goes on: a wrapper that is gone while the
job it started is still running. Nothing can trace that job back to the
wrapper, so the turn is retired; if the job is UI-shaped, it then shows up as a
stranger and holds the exclusive slot until it exits.

### Recognising a stuck job

A `running` job that has been held far longer than it could plausibly take is
the shape to look for (`held Ns` in `xcq status`, `held_seconds` in its JSON).

```sh
xcq status --json             # find the job; note "wrapper_pid" and "wrapper_started"
ps -o state= -p WRAPPER_PID   # no output: the pid is gone; "Z": a zombie
ps -o lstart= -p WRAPPER_PID  # not "wrapper_started": the pid is another process now
```

No output, a `Z`, or a different start time each mean the wrapper is gone. If
the row is still `running` a few ticks after that, look at the `machine:` line
of `xcq status`. A held lock means something else still holds it: another
turn, a manual `flock(1)`, a process from an older xcq. That is the third check
correctly declining to retire the row. Only if the lock is free and the row
still has not moved is it a bug worth reporting.

### Plain `xcq cancel`

`xcq cancel ID` flags the job for cancellation and sends SIGTERM to its
wrapper, which passes it to the job. Before signalling, it re-reads the
wrapper's start time, so a pid that now belongs to another process is not
signalled; it prints
`#N flagged for cancellation; wrapper P is gone (nothing signalled)` instead.
Two cases are not checked that way. A `granted` row from `xcq run` that has not
been claimed yet is signalled by its client's pid alone, since no start time is
recorded for it; a grant lasts seconds at most before it is claimed or revoked.
And a wrapper with no recorded start time is not signalled at all, and `cancel`
says so; `cancel --force` retires that row.

For a job that is really stuck, waiting a few ticks and checking `xcq status`
again is usually better than cancelling: the daemon retires a dead turn on its
own.

### `cancel --force`

`xcq cancel --force ID` is the escape hatch for a `running` row that the daemon
has not retired. It does less than a plain cancel, not more: it never signals
anything. It asks the same three questions the daemon asks and retires the row
only if all three say the turn is over. Otherwise it refuses, leaves the job
running untouched, names the check that refused, and exits 75:

```
$ xcq cancel --force 7
#7 not forcing: wrapper 40321 is alive
```

The other refusals are `wrapper N is gone, but it still owns a live process`
and `the machine lock is held (MODE), not free`. The lock is probed afresh for
the refusal message, so a lock released in that moment can produce the
catch-all `a wrapper with this identity was confirmed alive just now, after
this snapshot was taken`; run the command again for the real reason.

- A `running` row with no wrapper identity recorded at all is retired, not
  refused: a wrapper always records both its pid and its start time when it
  claims a turn, so such a row cannot be a live job.
- With several ids, any refusal makes the whole command exit 75, so a script
  cannot read a partial success as a whole one.
- `--force` takes explicit ids and refuses `--all` with exit 64.
- On any state other than `running`, `--force` behaves exactly like a plain
  cancel.

### The run ceiling

The daemon ends a `running` turn that has held the lock for longer than
`XCQ_MAX_RUN` seconds: 3600 by default, `0` or a negative value to disable it.
A value that is not a finite number falls back to the default rather than
switching the ceiling off. Time spent queued does not count; the hold starts
when the wrapper claims the turn, the same start that `xcq status` measures
`held Ns` from. The ceiling is meant for a hung turn, so set it well above your
longest legitimate run.

It goes through the cancel path:

1. It records a cancel with the reason `exceeded the Ns run ceiling
   (XCQ_MAX_RUN)`, so the row ends as cancelled with that reason rather than as
   an unexplained exit.
2. It sends SIGTERM to the wrapper, which passes it to the job.
3. If the row is still `running` 30 seconds later, it sends SIGKILL to the
   turn's own processes, never to the wrapper: a wrapper killed that way would
   run no cleanup and would orphan its job. Killing what the wrapper waits on
   lets the wrapper clean up and record the outcome. This repeats every 30
   seconds while the row is still running.

`xcq run` then exits with the job's status, 143 when SIGTERM ended it, so the
exit code alone does not say that the ceiling did it. The reason is printed
after the job's output:

```
xcq: #12 ended: exceeded the 3600s run ceiling (XCQ_MAX_RUN)
```

A submitted job gets the same line at the end of its log, `xcq status --all`
shows the reason on the row, and `xcq wait` on it exits 75. A row without a
full wrapper identity is skipped, since its wrapper cannot be signalled safely;
the daemon retires such a row by the other path. A restarted daemon has
forgotten which turns it already signalled: it sends SIGTERM again, which is
harmless, and escalates 30 seconds later.

## Permissions

`~/.xcq` is created with mode `0700`, and the daemon tightens an existing root
to `0700` when it starts. Lock files, `daemon.lock` and `env.json` are created
`0600`. Everything else (the queue database, the job logs, the holder records)
sits inside the private root.

The root belongs to one user. Each user who starts the service has their own
root and their own daemon; xcq does not coordinate jobs between users.

## The GUI session

A UI job needs the window server of the logged-in user's GUI session. Homebrew
writes a LaunchAgent that may load in other session types too, and `brew
services` run over SSH (without owning the console) or through `sudo` loads it
outside the GUI session.

So the daemon checks its session before it does anything else. When launchd
starts it as this service in a session other than the GUI login session, it
writes `xcq: not in the GUI login session (…)` to its log and exits 0, so
launchd does not restart it. It does this before it takes `daemon.lock`, so it
can never keep a daemon in the GUI session from starting. Clients also start
the daemon only in the GUI session (`gui/<uid>`).

Start the service from a Terminal in your GUI login session. If it was started
over SSH, run `brew services restart xcq` from a Terminal in the GUI session.

A daemon you start by hand with `xcq daemon --foreground` is not checked.

## After an upgrade

```sh
brew upgrade xcq && brew services restart xcq
```

`brew upgrade` does not restart a running service; it only prints a reminder
to run `brew services restart xcq`. By default it also removes the old
version's files straight away (setting `HOMEBREW_NO_INSTALL_CLEANUP` keeps
them). If you skip the restart, the old
daemon finds on its next tick that its own files are gone, logs it and exits 1,
and launchd starts the installed version, because the service runs xcq through
Homebrew's `opt` path, which follows the upgrade. If the old files were kept,
the old daemon goes on running the old version until you restart it.

- Restarting the daemon does not end running jobs. A `run` job belongs to the
  shell that started it, and a submitted job's wrapper runs in a session of its
  own, with the daemon as its parent and nothing more.
- A queued job runs under the version of xcq whose daemon starts it.
- A newer version may carry `queue.db` forward to a newer schema the first time
  it opens it. That step is one-way: an older xcq then exits 78 against the
  database, so going back to an older version means moving `~/.xcq/queue.db`
  aside as well.

## Unattended runs

`xcq submit` and the daemon exist so that a queued UI run can complete with
nobody at the Mac.

Every job holds a sleep assertion for as long as it runs: its wrapper runs
`caffeinate -dimsu`, tied to the wrapper's own pid, which keeps the display
awake and stops the Mac from idle-sleeping. A submitted job always holds it;
`xcq run` holds it unless given `--no-caffeinate`. xcq does not stop the screen
from locking and does not change power settings.

**Measured once, briefly, on one Mac.** With the screen locked for about a
minute, and with the lid closed on AC power for about a minute, the queue kept
granting and running submitted jobs: a job submitted during each phase reached
`done`, and a long-running job's output kept growing. The locked-screen key
`ioreg` reported matched the pattern in `xcqlib/session.py`. That run does not
show more than that:

- The jobs were plain shell commands, not UI tests. Whether a UI test can run
  while the screen is locked is up to macOS, and has not been measured.
- The long-running job held a sleep assertion throughout, so the Mac was never
  without one, and there was no run without it to compare against.
- For the screen-locked phase, that Mac's AC settings already turned idle sleep
  off, and the phase was shorter than most sleep timers. It shows only that
  locking the screen does not by itself stop the queue.
- The daemon ran from a terminal, not as the Homebrew service.
- Long unattended stretches have not been measured, nor has the lid closed on
  battery power. On battery `caffeinate -s` does not prevent system sleep, so a
  closed lid may put the Mac to sleep.

`xcqlib/session.py` can read the locked-screen and lid-closed conditions from
`ioreg`; nothing in the queue acts on them.

`scripts/measure-unattended.sh` repeats the screen-lock and lid-on-AC
measurements on your own Mac. It needs a person at the Mac, because locking the
screen and closing the lid are physical steps it asks you to take:

```sh
git clone https://github.com/bppdddqqqq/xcq && cd xcq
./scripts/measure-unattended.sh
```

- It runs from a checkout, against a throwaway `XCQ_HOME` and a foreground
  daemon of its own. It never touches `~/.xcq` and is safe to run beside the
  installed service.
- It submits a long-running heartbeat job, then takes you through two phases:
  lock the screen and later unlock it; close the lid on AC power and later open
  it. It says what to do and when. During each phase it submits a fresh job, so
  that "jobs still get granted" is exercised, not assumed, and it samples the
  daemon's state and `ioreg` every few seconds.
- Every wait has a timeout, so it finishes in roughly 10 to 15 minutes even if
  a step is skipped; its header lists the variables that lengthen the
  timeouts. Ctrl-C is safe at any point.
- When it ends it prints the path of its result file (under `$TMPDIR`, in a
  directory named `xcq-unattended-measurement-*`). Per phase, the file says
  whether the condition was detected, whether the fresh job reached `done`,
  and whether the heartbeat kept going. It records the exact locked-screen key
  `ioreg` reported, and one verdict: `the queue kept serving`, `it did not`, or
  `not measured` when no phase was ever detected.
- The file then records the Mac's power source, its idle- and display-sleep
  settings, whether sleep is disabled outright and the number of external
  displays attached, and notes which of them limit what the verdict shows: with
  idle sleep off, the screen-locked phase would likely pass without xcq's
  assertion, and with an external display attached on AC power, a closed lid
  can keep the Mac awake without it.

If the recorded key does not match the pattern in `xcqlib/session.py`, that
pattern needs fixing.
