---
name: xcq
description: Use when running builds, unit tests, UI tests (XCUI, iOS Simulator UI runs) or anything that screenshots or drives the screen on a Mac where xcq is installed, or when a project's scripts or docs mention xcq — before starting the run, when choosing --shared or --exclusive, when a tool call has a time limit, and when xcq exits 64, 69, 75 or 78 or a run seems stuck in the queue.
---

# xcq

xcq is a machine-wide reader-writer lock and queue for test runs on macOS. Two
UI test runs at once corrupt each other, so every run that could collide goes
through xcq. Check that it is there with `command -v xcq` and `xcq status`
(`daemon: running`). If it is missing, say so; do not run UI tests unlocked.

If the project has its own scripts that already call `xcq` (a `test.sh`, a
`preflight.sh`), use those scripts, not the commands inside them.

## Choose the mode

| The job | Mode |
|---|---|
| A macOS XCUI suite | `--exclusive` |
| An iOS UI run (it brings up Simulator.app in the same login session) | `--exclusive` |
| Anything that screenshots, records or drives the UI from outside the app | `--exclusive` |
| Builds, unit suites, linters, everything else | `--shared` |

Exclusive means "needs the screen", not "slow". Do not wrap a whole long gate in
`--exclusive` when only some of its steps drive the UI: lock each step.

Pass `--dd PATH` for the derived-data tree a job builds into
(`xcodebuild -derivedDataPath PATH`); two runs in one tree fail in ways that
look like real test failures. xcq does not pass the path to the command.

## Running under a tool-call time limit

A foreground `xcq run` spends the call's time limit on the queue wait plus the
run. When the limit kills it (usually exit 143) the work is lost. For anything
that might take more than a few minutes, submit and wait in bounded steps:

```sh
id=$(xcq submit --shared --dd .build/dd -- ./scripts/test.sh SomeSuite)
xcq wait --timeout 540 "$id"   # exit 75 + "still waiting": call it again
xcq log "$id"                  # the output
```

A `wait` that times out does not cancel the job; it keeps running and the next
`wait` picks it up. Once the job is done, `wait` exits with the job's own
status. If you can run a tool call in the background, a background `xcq run`
also works.

A submitted job runs with no terminal, in the directory and environment you
submitted from. An identical submission (same repo, branch, commit, mode, `--dd`
and command, clean work tree) supersedes an older one that is still waiting.

## Do not

- **Do not pipe `xcq run` into `grep` or anything else.** A pipeline's status is
  its last command's, so `xcq run … | grep … || true` hides every xcq failure.
  Redirect to a log and read `$?`.
- **Do not add `--wait-timeout` to a gate step** unless the user wants it. It
  turns "someone else is using the screen" into a red run (exit 75) that looks
  like a failure.
- **Do not nest `--exclusive` inside `--shared`.** It is refused with exit 64.
  `--exclusive` around steps that take `--shared` locks is fine.
- **Do not `xcq wait` for a submitted job from inside an exclusive run.** The
  job cannot start until that run ends, so the wait never returns.
- **Do not run `./xcq` from a checkout of xcq itself with `XCQ_HOME` unset.** It
  would use, and could migrate, the live queue in `~/.xcq`.
- **Do not kill processes `xcq status` lists as `stranger:` or `orphan:`**, and
  do not `xcq cancel` other people's jobs. Report them to the user.

## Reading the result

| Exit | Meaning | What to do |
|---|---|---|
| the job's own | The command ran; this is its status. | Treat it as the test result. |
| `64` | Bad command line, `--exclusive` inside `--shared`, or an unknown job id. | Fix the call. |
| `69` | The queue daemon is not running and could not be started. | Tell the user: `brew services start xcq` from a Terminal in their GUI session. |
| `75` | No result: a wait timed out, or the job was cancelled, superseded or lost. Never a test failure. | `xcq status --all` says why the job ended. After `wait --timeout`, just wait again. |
| `78` | The queue database has a newer schema than this xcq understands: a newer xcq opened it. | Tell the user; see "After an upgrade" in `docs/operations.md`. |

## When a run waits a long time

Run `xcq status`. It shows who holds the machine lock and for how long, what is
queued, and `stranger:` lines for UI runs that did not go through xcq (an
exclusive job waits for those to leave). The `queued as #N — held by …` line a
waiting client prints is from when it queued, not live; `xcq status` is the
current answer. Tell the user what the run is waiting behind rather than
cancelling anything.

The full reference is `docs/usage.md` in the xcq repository
(https://github.com/bppdddqqqq/xcq).
