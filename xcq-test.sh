#!/bin/sh
# Tests for xcq — the machine-wide test-run lock.
#
# The positive paths matter less than two properties that are the whole reason
# the tool exists:
#
#   1. An exclusive holder excludes everything; shared holders do not exclude
#      each other. That is the "E2E blocks the machine, unit suites do not"
#      rule. `xcq run` goes through the queue, so the five
#      `t_*_excludes_*` / `t_same_dd_is_exclusive_even_when_shared` /
#      `t_dd_paths_are_normalised` tests below prove the *scheduler's*
#      exclusion (rows in the database, read by sched.grants) rather than
#      the lock directly — making run_claimed take no lock at all leaves
#      them passing. The lock property itself is pinned by
#      xcqlib-test.py's test_the_lock_is_held_while_the_job_runs.
#   2. **The lock is released when the holder dies, by any means.** A lock that
#      leaks on SIGKILL wedges every project on the machine until a human notices,
#      which is strictly worse than no lock at all. `t_kill_releases_the_lock`
#      is the test that pins it, and it is why the implementation uses
#      flock(2) rather than a pid file it writes and tidies up itself.
#
# Every test runs against an $XCQ_HOME under $TMPDIR, so it never touches the
# real ~/.xcq. Two of these suites can run at once ONLY as far as the lock
# and queue go: ~20 tests below require an exclusive grant, and
# the two strangers tests each hold a fake stranger that occupies the
# exclusive slot for its lifetime -- so a second concurrent run of this same
# suite (or any other exclusive `xcq run`) will queue behind it like any
# other exclusive contender, not run truly in parallel.
set -eu
cd "$(dirname "$0")"

XCQ="$PWD/xcq"

# The suite is not hermetic against the machine it runs on: ~20 tests below
# require an exclusive grant, so every one of them fails -- or, worse, hangs
# -- if a UI-shaped process is already running anywhere on the machine when the
# suite starts (a real test run, a leftover Simulator, a stray XCUI runner).
# A run that failed for that reason would look like twenty unrelated
# failures with nothing in common, so the suite refuses to start instead and
# names what was found, since that is exactly the diagnosis a confused
# reader needs.
# A broken check must abort loudly, distinctly from a clean "no strangers":
# folding ANY failure -- an import error, a rename of `daemon.strangers` --
# into "found nothing" would silently disarm the whole check. So stderr is
# captured to its own file (not discarded) and the two cases are told apart
# by the python process's own exit status, read through an `if`, which
# `set -e` does not apply to.
#
# Stderr is not merged into the captured stdout with `2>&1`: a python process
# that exits 0 while writing anything at all to stderr (a DeprecationWarning,
# say) would have that text folded into `xcq_test_strangers_at_startup` and
# reported as "a UI-shaped process is already running" -- wrong on a clean,
# successful check. Stderr is surfaced only when the exit status that came
# with it was non-zero.
xcq_test_strangers_stderr=$(mktemp "${TMPDIR:-/tmp}/xcq-strangers-stderr.XXXXXX")
if xcq_test_strangers_at_startup=$(/usr/bin/python3 -c "
import sys
sys.path.insert(0, '$PWD')
from xcqlib import daemon, procs
for p in daemon.strangers(procs.snapshot(), {}):
    print('  pid %d  %s' % (p.pid, p.command))
" 2>"$xcq_test_strangers_stderr"); then
  xcq_test_strangers_status=0
else
  xcq_test_strangers_status=$?
fi
if [ "$xcq_test_strangers_status" -ne 0 ]; then
  printf 'xcq-test.sh: the startup stranger-check itself failed (exit %s) --\nrefusing to start, since a broken check is not the same thing as "no\nstrangers found":\n%s\n' \
    "$xcq_test_strangers_status" "$(cat "$xcq_test_strangers_stderr")" >&2
  rm -f "$xcq_test_strangers_stderr"
  exit 1
fi
rm -f "$xcq_test_strangers_stderr"
if [ -n "$xcq_test_strangers_at_startup" ]; then
  printf 'xcq-test.sh: refusing to start -- a UI-shaped process is already\nrunning on the machine, and every exclusive-grant test below would fail or\nhang behind it:\n%s\nQuit it, or wait for it to finish, and try again.\n' \
    "$xcq_test_strangers_at_startup" >&2
  exit 1
fi

# Every test gets its own XCQ_HOME, and `xcq run` needs a daemon to grant its
# turn. Rather than starting a daemon in every test body, the suite hands
# ensure_daemon a kickstart command: it inherits XCQ_HOME from whichever test
# is running, so each root gets exactly one daemon, started on first use. This
# also means every test exercises the real auto-start path.
XCQ_TEST_DAEMONS=$(mktemp "${TMPDIR:-/tmp}/xcq-daemons.XXXXXX")
# Every fake stranger a test backgrounds is registered here the instant it
# exists, before anything that could be interrupted -- a Ctrl-C landing
# between backgrounding and a test's own cleanup lines must not leave a
# UI-shaped, unowned process occupying the exclusive slot for the rest of
# the machine's day. Drained by the same EXIT trap and per-test sweep as
# XCQ_TEST_DAEMONS, below.
XCQ_TEST_STRANGERS=$(mktemp "${TMPDIR:-/tmp}/xcq-strangers.XXXXXX")
XCQ_KICKSTART_SH=$(mktemp "${TMPDIR:-/tmp}/xcq-kickstart.XXXXXX")
cat > "$XCQ_KICKSTART_SH" <<'SH'
#!/bin/sh
XCQ_POLL="${XCQ_POLL:-0.05}" "$XCQ_BIN" daemon --foreground \
  >>"$XCQ_HOME/daemon.out" 2>&1 &
echo $! >> "$XCQ_TEST_DAEMONS"
SH
chmod +x "$XCQ_KICKSTART_SH"
XCQ_BIN="$XCQ"
export XCQ_BIN XCQ_TEST_DAEMONS
XCQ_KICKSTART="$XCQ_KICKSTART_SH"
export XCQ_KICKSTART

# Reap every daemon this suite started — the kickstart shim's, and t_daemon's,
# which registers itself in the same file. Each polls a root its test has
# already deleted, so they are harmless but must not outlive the suite: a
# stray daemon ticking at 0.05s is itself a load source that corrupts the
# next run's measurements.
#
# An EXIT trap, not a call at the bottom of the file: an aborting suite (an
# unguarded non-zero exit under `set -eu`) skips every line after the one
# that aborted it, and a trap is the only cleanup shape that still runs then.
#
# It also guarantees a summary. A run aborted on an unguarded `xcq log`
# capture would print *no* summary line at all: a caller reading the tail
# would see nothing and a caller reading only the exit code would see 75 with
# no attribution. Every such site reachable from here is guarded, but the
# guarantee must not depend on having found them all. So: if the
# summary was never printed, this says so, on stdout where the summary would
# have been, with the counts reached before the abort and the exit status that
# caused it.
# Reap every registered daemon and clear the list. Called after EVERY test by
# the runner at the bottom, not only from the EXIT trap, and this is the
# point:
#
#   without it the daemon count climbs (4 -> 27 across one run) and only
#   falls back when the next run starts.
#
# Nothing else stops the kickstart shim's daemons. `t_stop_daemon` only stops
# the one `t_daemon` started, and the ~26 tests that run `xcq run` each
# auto-start a shim daemon through the real `ensure_daemon` path and never
# stop it. Each would then poll its test's deleted root forever —
# `db.connect()` recreates the directory, so it never even errors — at 20
# ticks a second.
#
# The late tests would then run under ~25 self-inflicted daemons: roughly
# 500 extra sqlite transactions a second plus 25 resident interpreters,
# which is how the submit/reconcile/cancel/log tests end up flaky and the
# wall clock swings widely on an unchanged tree.
#
# Safe to do between tests: every test has its own throwaway XCQ_HOME, no
# test needs a previous test's daemon, and any test that wanted its daemon
# stopped inside its own body has already done so (this is then a no-op).
xcq_test_reap_daemons() {
  [ -s "$XCQ_TEST_DAEMONS" ] || return 0
  while read -r p; do kill "$p" 2>/dev/null || true; done < "$XCQ_TEST_DAEMONS"
  : > "$XCQ_TEST_DAEMONS"
}

# Same shape as xcq_test_reap_daemons, for the fake strangers the two
# strangers tests register the instant each pid exists (see
# XCQ_TEST_STRANGERS above): a UI-shaped, unowned process left running by an
# interrupted test is worse than an ordinary leak, so this has to run from
# the EXIT trap too, not only a test's own cleanup lines.
xcq_test_reap_strangers() {
  [ -s "$XCQ_TEST_STRANGERS" ] || return 0
  while read -r p; do kill "$p" 2>/dev/null || true; done < "$XCQ_TEST_STRANGERS"
  : > "$XCQ_TEST_STRANGERS"
}

# Declared before the trap is installed, not after: xcq_test_cleanup reads
# all three, and under `set -u` an abort between the trap and their
# initialisation would make the trap itself error out — losing exactly the
# summary it exists to guarantee.
t_pass=0
t_fail=0
t_summary_printed=0
xcq_test_cleanup() {
  st=$?
  xcq_test_reap_daemons
  xcq_test_reap_strangers
  rm -f "$XCQ_TEST_DAEMONS" "$XCQ_TEST_DAEMONS.keep" "$XCQ_KICKSTART_SH" \
    "$XCQ_TEST_STRANGERS"
  if [ "$t_summary_printed" -eq 0 ]; then
    printf 'SUITE ABORTED (exit %s): every test after the aborting line was skipped\n' \
      "$st" >&2
    printf '\n%s passed, %s failed, SUITE ABORTED before the end\n' \
      "$t_pass" "$t_fail"
    # bash 3.2 (macOS /bin/sh) reports 0 in the EXIT trap after a `set -u`
    # abort; an abort must never look like a pass.
    exit 1
  fi
}
trap xcq_test_cleanup EXIT

# The daemons this suite starts tick at 0.05, so the clients must compute their
# grant-window floor from the same number. Without this export the floor comes
# from POLL_DEFAULT (0.2) and every --wait-timeout 0 probe waits 1.3s for a
# daemon that would have answered in 0.05.
XCQ_POLL=0.05
export XCQ_POLL

t_assert_eq() {
  if [ "$2" = "$3" ]; then
    t_pass=$((t_pass + 1))
  else
    t_fail=$((t_fail + 1))
    printf 'FAIL %s\n  expected: %s\n  actual:   %s\n' "$1" "$3" "$2" >&2
  fi
}

t_assert_contains() {
  if printf '%s' "$2" | /usr/bin/grep -qF "$3"; then
    t_pass=$((t_pass + 1))
  else
    t_fail=$((t_fail + 1))
    printf 'FAIL %s\n  expected to contain: %s\n  actual: %s\n' "$1" "$3" "$2" >&2
  fi
}

# Asserts an absence. Needed because an XCQ_HELD assertion on its own only
# ever checks OUR OWN lock root's entry, which run_claimed always overwrites truthfully
# regardless of whether the filter that is supposed to drop a FOREIGN
# root's entry actually works — so it can never fail.
t_assert_not_contains() {
  if printf '%s' "$2" | /usr/bin/grep -qF "$3"; then
    t_fail=$((t_fail + 1))
    printf 'FAIL %s\n  expected NOT to contain: %s\n  actual: %s\n' "$1" "$3" "$2" >&2
  else
    t_pass=$((t_pass + 1))
  fi
}

# Runs xcq and echoes its exit status. `set -e` would abort on the non-zero
# exits most of these tests are about, so every call is guarded.
t_status_of() {
  if "$@" >/dev/null 2>&1; then echo 0; else echo $?; fi
}

# A fresh, isolated lock root. Echoes its path.
t_new_home() {
  d=$(mktemp -d "${TMPDIR:-/tmp}/xcq-test.XXXXXX")
  # macOS symlinks /var to /private/var; resolve it here so the paths this suite
  # prints match the ones xcq reports.
  (cd "$d" && pwd -P)
}

# Backgrounds an xcq holding a lock, and echoes the wrapper's pid once the lock
# is actually held. Polling for the sentinel rather than sleeping is what keeps
# this suite from being timing-dependent: without it every lock assertion below
# would race the child's startup and pass for the wrong reason.
#
#   t_hold <home> <mode> <sentinel-file> [extra xcq args...]
t_hold() {
  home="$1"; mode="$2"; sentinel="$3"; shift 3
  XCQ_HOME="$home" "$XCQ" run "$mode" "$@" -- \
    /bin/sh -c "touch '$sentinel'; sleep 30" >/dev/null 2>&1 &
  pid=$!
  i=0
  while [ ! -f "$sentinel" ]; do
    i=$((i + 1))
    if [ "$i" -gt 300 ]; then
      printf 'FAIL setup: lock holder never started (%s)\n' "$sentinel" >&2
      exit 1
    fi
    /bin/sleep 0.05
  done
  echo "$pid"
}

# Waits for a pid to leave the process table. Returns non-zero if it outlives
# the budget, so a hang shows up as a failure rather than a stuck suite.
t_reap() {
  i=0
  while kill -0 "$1" 2>/dev/null; do
    i=$((i + 1))
    [ "$i" -gt 200 ] && return 1
    /bin/sleep 0.05
  done
  wait "$1" 2>/dev/null || true
  return 0
}

# --- usage -----------------------------------------------------------------

t_usage_requires_a_mode() {
  home=$(t_new_home)
  st=$(t_status_of env XCQ_HOME="$home" "$XCQ" run -- /usr/bin/true)
  t_assert_eq "run with no mode exits 64" "$st" "64"
  rm -rf "$home"
}

t_usage_rejects_both_modes() {
  home=$(t_new_home)
  st=$(t_status_of env XCQ_HOME="$home" "$XCQ" run --shared --exclusive -- /usr/bin/true)
  t_assert_eq "run with both modes exits 64" "$st" "64"
  rm -rf "$home"
}

t_usage_requires_a_command() {
  home=$(t_new_home)
  st=$(t_status_of env XCQ_HOME="$home" "$XCQ" run --shared --)
  t_assert_eq "run with an empty command exits 64" "$st" "64"
  rm -rf "$home"
}

# --- pass-through ----------------------------------------------------------

t_passes_through_exit_code() {
  home=$(t_new_home)
  st=$(t_status_of env XCQ_HOME="$home" "$XCQ" run --shared -- /bin/sh -c 'exit 42')
  t_assert_eq "the child's exit code is the wrapper's" "$st" "42"
  rm -rf "$home"
}

# A test gate's whole value is its exit status, and a pipe in the way can
# lose one. A wrapper that swallowed a failure would be worse than the pipe,
# because it would look deliberate.
t_passes_through_success() {
  home=$(t_new_home)
  st=$(t_status_of env XCQ_HOME="$home" "$XCQ" run --exclusive -- /usr/bin/true)
  t_assert_eq "a passing child exits 0" "$st" "0"
  rm -rf "$home"
}

t_passes_arguments_verbatim() {
  home=$(t_new_home)
  out=$(XCQ_HOME="$home" "$XCQ" run --shared -- /bin/echo "two words" -x)
  t_assert_eq "arguments survive the wrapper" "$out" "two words -x"
  rm -rf "$home"
}

# --- the lock ---------------------------------------------------------------

t_exclusive_excludes_exclusive() {
  home=$(t_new_home)
  pid=$(t_hold "$home" --exclusive "$home/held")
  st=$(t_status_of env XCQ_HOME="$home" "$XCQ" run --exclusive --wait-timeout 0 -- /usr/bin/true)
  t_assert_eq "exclusive waits behind exclusive" "$st" "75"
  kill -TERM "$pid" 2>/dev/null || true
  t_reap "$pid" || true
  rm -rf "$home"
}

t_exclusive_excludes_shared() {
  home=$(t_new_home)
  pid=$(t_hold "$home" --exclusive "$home/held")
  st=$(t_status_of env XCQ_HOME="$home" "$XCQ" run --shared --wait-timeout 0 -- /usr/bin/true)
  t_assert_eq "shared waits behind exclusive" "$st" "75"
  kill -TERM "$pid" 2>/dev/null || true
  t_reap "$pid" || true
  rm -rf "$home"
}

t_shared_excludes_exclusive() {
  home=$(t_new_home)
  pid=$(t_hold "$home" --shared "$home/held")
  st=$(t_status_of env XCQ_HOME="$home" "$XCQ" run --exclusive --wait-timeout 0 -- /usr/bin/true)
  t_assert_eq "exclusive waits behind shared" "$st" "75"
  kill -TERM "$pid" 2>/dev/null || true
  t_reap "$pid" || true
  rm -rf "$home"
}

# The one combination that must NOT block. If this ever goes red the tool has
# become a global mutex, and every unit suite on the machine is serialised
# behind every other one for no reason.
t_shared_admits_shared() {
  home=$(t_new_home)
  pid=$(t_hold "$home" --shared "$home/held")
  st=$(t_status_of env XCQ_HOME="$home" "$XCQ" run --shared --wait-timeout 0 -- /usr/bin/true)
  t_assert_eq "shared runs alongside shared" "$st" "0"
  kill -TERM "$pid" 2>/dev/null || true
  t_reap "$pid" || true
  rm -rf "$home"
}

t_lock_is_released_on_normal_exit() {
  home=$(t_new_home)
  XCQ_HOME="$home" "$XCQ" run --exclusive -- /usr/bin/true >/dev/null 2>&1
  st=$(t_status_of env XCQ_HOME="$home" "$XCQ" run --exclusive --wait-timeout 0 -- /usr/bin/true)
  t_assert_eq "the lock is free once the holder exits" "$st" "0"
  rm -rf "$home"
}

# The property the whole design rests on. SIGKILL gives the wrapper no chance to
# run a cleanup path, so anything the tool tidies up itself is unavailable here;
# only a kernel-held lock survives this test.
t_kill_releases_the_lock() {
  home=$(t_new_home)
  pid=$(t_hold "$home" --exclusive "$home/held")
  kill -KILL "$pid" 2>/dev/null || true
  if ! t_reap "$pid"; then
    t_fail=$((t_fail + 1))
    printf 'FAIL SIGKILLed holder never left the process table\n' >&2
    rm -rf "$home"
    return
  fi
  st=$(t_status_of env XCQ_HOME="$home" "$XCQ" run --exclusive --wait-timeout 5 -- /usr/bin/true)
  t_assert_eq "SIGKILLing the holder releases the lock" "$st" "0"
  rm -rf "$home"
}

# SIGTERM must not orphan the build. An xcodebuild left running after its lock
# is gone is exactly the collision this tool exists to prevent.
t_sigterm_kills_the_child() {
  home=$(t_new_home)
  marker="$home/child-alive"
  XCQ_HOME="$home" "$XCQ" run --exclusive -- \
    /bin/sh -c "echo \$\$ > '$marker'; sleep 30" >/dev/null 2>&1 &
  pid=$!
  i=0
  while [ ! -s "$marker" ]; do
    i=$((i + 1))
    [ "$i" -gt 300 ] && break
    /bin/sleep 0.05
  done
  child=$(cat "$marker" 2>/dev/null || echo "")
  kill -TERM "$pid" 2>/dev/null || true
  t_reap "$pid" || true
  if [ -n "$child" ]; then
    i=0
    while kill -0 "$child" 2>/dev/null; do
      i=$((i + 1))
      [ "$i" -gt 40 ] && break
      /bin/sleep 0.05
    done
    if kill -0 "$child" 2>/dev/null; then
      t_fail=$((t_fail + 1))
      printf 'FAIL SIGTERM left the child running (pid %s)\n' "$child" >&2
      kill -KILL "$child" 2>/dev/null || true
    else
      t_pass=$((t_pass + 1))
    fi
  else
    t_fail=$((t_fail + 1))
    printf 'FAIL SIGTERM test never captured a child pid\n' >&2
  fi
  rm -rf "$home"
}

# The job exiting is not the job being over. xcodebuild leaves background
# children behind, and one of those still writing into a derived-data tree after
# the lock is released is the collision this tool exists to prevent — with the
# added misery that nothing in `ps` is obviously to blame.
#
# This is not hypothetical coverage: `t_sigterm_kills_the_child` above passes
# through the signal handler alone, so deleting the reaping on the normal-exit
# path was invisible to the whole suite until this test existed.
t_lingering_grandchild_is_reaped() {
  home=$(t_new_home)
  marker="$home/grandchild"
  XCQ_HOME="$home" "$XCQ" run --shared -- \
    /bin/sh -c "sleep 30 & echo \$! > '$marker'; exit 0" >/dev/null 2>&1
  gc=$(cat "$marker" 2>/dev/null || echo "")
  if [ -z "$gc" ]; then
    t_fail=$((t_fail + 1))
    printf 'FAIL grandchild test never captured a pid\n' >&2
    rm -rf "$home"
    return
  fi
  i=0
  while kill -0 "$gc" 2>/dev/null; do
    i=$((i + 1))
    [ "$i" -gt 40 ] && break
    /bin/sleep 0.05
  done
  if kill -0 "$gc" 2>/dev/null; then
    t_fail=$((t_fail + 1))
    printf 'FAIL a background grandchild outlived the lock (pid %s)\n' "$gc" >&2
    kill -KILL "$gc" 2>/dev/null || true
  else
    t_pass=$((t_pass + 1))
  fi
  rm -rf "$home"
}

# --- the derived-data lock --------------------------------------------------
#
# Two shared jobs are allowed to run at once, so the machine lock alone does not
# stop them sharing one derived-data tree. That is not hypothetical here: two
# concurrent preflights sharing .build/preflight-dd produced 428 fake failures
# against 12 real ones. --dd is the guard.

t_same_dd_is_exclusive_even_when_shared() {
  home=$(t_new_home)
  dd="$home/dd"
  pid=$(t_hold "$home" --shared "$home/held" --dd "$dd")
  st=$(t_status_of env XCQ_HOME="$home" "$XCQ" run --shared --dd "$dd" --wait-timeout 0 -- /usr/bin/true)
  t_assert_eq "one derived-data tree admits one job" "$st" "75"
  kill -TERM "$pid" 2>/dev/null || true
  t_reap "$pid" || true
  rm -rf "$home"
}

t_different_dd_runs_concurrently() {
  home=$(t_new_home)
  pid=$(t_hold "$home" --shared "$home/held" --dd "$home/dd-a")
  st=$(t_status_of env XCQ_HOME="$home" "$XCQ" run --shared --dd "$home/dd-b" --wait-timeout 0 -- /usr/bin/true)
  t_assert_eq "separate derived-data trees do not contend" "$st" "0"
  kill -TERM "$pid" 2>/dev/null || true
  t_reap "$pid" || true
  rm -rf "$home"
}

# Two spellings of one tree are one tree. Without this, `.build/preflight-dd`
# and `./.build/preflight-dd` are different locks and the guard above is a
# no-op for the most likely way of tripping it.
t_dd_paths_are_normalised() {
  home=$(t_new_home)
  mkdir -p "$home/dd"
  pid=$(t_hold "$home" --shared "$home/held" --dd "$home/dd")
  st=$(t_status_of env XCQ_HOME="$home" "$XCQ" run --shared --dd "$home/./dd/" --wait-timeout 0 -- /usr/bin/true)
  t_assert_eq "two spellings of one tree collide" "$st" "75"
  kill -TERM "$pid" 2>/dev/null || true
  t_reap "$pid" || true
  rm -rf "$home"
}

# --- re-entrancy ------------------------------------------------------------
#
# Every test here passes --wait-timeout, so a bug in the nesting logic
# fails in five seconds instead of hanging this suite forever. A deadlock test
# that can itself deadlock is not a test.

t_exclusive_nests_inside_exclusive() {
  home=$(t_new_home)
  st=$(t_status_of env XCQ_HOME="$home" "$XCQ" run --exclusive --wait-timeout 5 -- \
        "$XCQ" run --exclusive --wait-timeout 5 -- /usr/bin/true)
  t_assert_eq "exclusive nests inside exclusive" "$st" "0"
  rm -rf "$home"
}

t_shared_nests_inside_shared() {
  home=$(t_new_home)
  st=$(t_status_of env XCQ_HOME="$home" "$XCQ" run --shared --wait-timeout 5 -- \
        "$XCQ" run --shared --wait-timeout 5 -- /usr/bin/true)
  t_assert_eq "shared nests inside shared" "$st" "0"
  rm -rf "$home"
}

t_shared_nests_inside_exclusive() {
  home=$(t_new_home)
  st=$(t_status_of env XCQ_HOME="$home" "$XCQ" run --exclusive --wait-timeout 5 -- \
        "$XCQ" run --shared --wait-timeout 5 -- /usr/bin/true)
  t_assert_eq "shared nests inside exclusive" "$st" "0"
  rm -rf "$home"
}

t_dd_nests_inside_itself() {
  home=$(t_new_home)
  st=$(t_status_of env XCQ_HOME="$home" "$XCQ" run --shared --dd "$home/dd" --wait-timeout 5 -- \
        "$XCQ" run --shared --dd "$home/dd" --wait-timeout 5 -- /usr/bin/true)
  t_assert_eq "one derived-data tree nests inside itself" "$st" "0"
  rm -rf "$home"
}

# The only nesting that cannot be satisfied. It must refuse, not block: the
# outer lock is held for the whole life of the inner job, so waiting for it is
# waiting for yourself. 75 here would mean it hung until the timeout.
t_exclusive_inside_shared_is_refused() {
  home=$(t_new_home)
  st=$(t_status_of env XCQ_HOME="$home" "$XCQ" run --shared --wait-timeout 5 -- \
        "$XCQ" run --exclusive --wait-timeout 5 -- /usr/bin/true)
  t_assert_eq "exclusive inside shared is refused, not blocked" "$st" "64"
  rm -rf "$home"
}

# Re-entrancy is scoped to the lock root, not just the lock name.
#
# Regression pinned here: a project's preflight runs
# under `xcq run --exclusive`, this suite runs underneath it against a throwaway
# XCQ_HOME, and an ancestor's "machine:exclusive" suppressed every acquire in a
# root that held nothing at all — six tests passing their commands through with
# no lock taken. The general form is worse than the test symptom: any job whose
# XCQ_HOME differs from its parent's would run silently unlocked.
t_a_lock_in_another_root_covers_nothing() {
  home_a=$(t_new_home)
  home_b=$(t_new_home)
  pid=$(t_hold "$home_b" --exclusive "$home_b/held")
  st=$(t_status_of env XCQ_HOME="$home_a" "$XCQ" run --exclusive --wait-timeout 5 -- \
        /usr/bin/env XCQ_HOME="$home_b" "$XCQ" run --exclusive --wait-timeout 0 -- /usr/bin/true)
  t_assert_eq "an ancestor's lock in another root covers nothing here" "$st" "75"
  kill -TERM "$pid" 2>/dev/null || true
  t_reap "$pid" || true
  rm -rf "$home_a" "$home_b"
}

# --- status -----------------------------------------------------------------

t_status_reports_free() {
  home=$(t_new_home)
  out=$(XCQ_HOME="$home" "$XCQ" status)
  t_assert_contains "status reports an idle machine" "$out" "free"
  rm -rf "$home"
}

t_status_reports_the_holder() {
  home=$(t_new_home)
  pid=$(t_hold "$home" --exclusive "$home/held" --label "ios-ui-sweep")
  out=$(XCQ_HOME="$home" "$XCQ" status)
  t_assert_contains "status names the mode" "$out" "exclusive"
  t_assert_contains "status names the holder" "$out" "ios-ui-sweep"
  kill -TERM "$pid" 2>/dev/null || true
  t_reap "$pid" || true
  rm -rf "$home"
}

# A holder that died without tidying up leaves its metadata behind. Reporting it
# as a live holder would send someone hunting a process that does not exist.
t_status_ignores_dead_holders() {
  home=$(t_new_home)
  pid=$(t_hold "$home" --exclusive "$home/held" --label "ghost-run")
  kill -KILL "$pid" 2>/dev/null || true
  t_reap "$pid" || true
  out=$(XCQ_HOME="$home" "$XCQ" status)
  t_assert_contains "status reports the machine free again" "$out" "free"
  rm -rf "$home"
}

# --- daemon helpers ---------------------------------------------------------
#
# The daemon under test is always ours, always at a throwaway XCQ_HOME, and
# always polling fast. It is never the installed LaunchAgent: a test that can
# reach the real ~/.xcq is a test that can wedge the real machine.

# Every call site below reads `d=$(t_daemon "$home") || true` — the same
# set -e hazard that t_a_second_daemon_declines_to_start guards against: this
# function can return 1, and an assignment-form command substitution whose
# command exits non-zero aborts the whole SUITE under `set -eu`, not just
# the one test, before the diagnostic below even has a chance to matter.
# `|| true` is safe here specifically because t_daemon echoes the pid on
# BOTH the success and the failure path — so `$d` is always the real
# background pid either way, and a daemon that never came up shows up as an
# ordinary, isolated FAIL from the assertions that follow (`status` will
# say "not running") rather than a silent abort with no summary line.
#
# The convention holds for every capture of `t_daemon` or of `"$XCQ"` in the
# daemon, queue and job tests below (an unguarded
# `out=$(… "$XCQ" log "$id")` would kill a whole run with no summary):
#
#   * `|| true`      where an empty value makes the following assertion fail
#   * `|| echo '?'`  where a sentinel reads better than an empty string
#   * `t_status_of`  where the exit STATUS is the thing being asserted
#
# The earlier lock tests above do not follow it everywhere, so a couple of
# unguarded captures survive up there. That is what makes the EXIT trap's
# summary guarantee load-bearing rather than belt-and-braces: a future abort
# is at least attributed and counted.
t_daemon() {
  home=$1
  XCQ_HOME="$home" XCQ_POLL=0.05 XCQ_GRANT_TIMEOUT=1 "$XCQ" daemon --foreground \
    >"$home/daemon.out" 2>&1 &
  dpid=$!
  # Registered with the EXIT trap's reap list as well as being stopped by
  # the test's own t_stop_daemon. A daemon started here polls forever, so an
  # aborting suite — which skips every t_stop_daemon after the aborting
  # line — would leave one running against a deleted root indefinitely,
  # ticking at 0.05s.
  echo "$dpid" >> "$XCQ_TEST_DAEMONS"
  n=0
  while [ $n -lt 100 ]; do
    if [ -f "$home/queue.db" ] && \
       XCQ_HOME="$home" "$XCQ" status 2>/dev/null | /usr/bin/grep -q 'daemon: running'; then
      echo "$dpid"; return 0
    fi
    n=$((n + 1)); sleep 0.05
  done
  echo "t_daemon: the daemon never came up" >&2
  cat "$home/daemon.out" >&2
  echo "$dpid"; return 1
}

# Waits for a job to reach a state, echoing 'yes' or 'no'. Polling rather than
# sleeping: a fixed sleep here is how a suite becomes flaky on a loaded Mac.
#
# --all, deliberately: cmd_status's default state filter is
# ("waiting","granted","running") only, so a bare `status --json` can never
# show "done"/"lost"/"cancelled" — and tests poll this helper for exactly
# those states. Without --all this helper could not do the one thing its
# name promises for any terminal state.
t_await_state() {
  home=$1; job=$2; want=$3
  n=0
  while [ $n -lt 200 ]; do
    got=$(XCQ_HOME="$home" "$XCQ" status --all --json 2>/dev/null \
          | /usr/bin/python3 -c "
import json,sys
rows = json.load(sys.stdin)['jobs']
print(next((r['state'] for r in rows if r['id'] == $job), '?'))" 2>/dev/null || echo '?')
    [ "$got" = "$want" ] && { echo yes; return 0; }
    n=$((n + 1)); sleep 0.05
  done
  echo no
}

# `wait` alone is not enough: t_daemon runs inside a `$(...)` command
# substitution, which is a subshell, so the daemon it backgrounds with `&` is
# never a direct child of *this* shell — `wait "$1"` on it is a silent no-op
# (swallowed by `|| true`), and a caller that trusted it to block would race
# the daemon's own shutdown. t_reap is this file's existing answer to exactly
# that hazard (see t_hold above, which has the same subshell problem) —
# poll for the pid to actually leave the process table.
# It also drops the pid from the reap list, because xcq_test_reap_daemons
# runs after every test rather than once at the end. A pid this function has
# already watched leave the process table must not be `kill`ed dozens more
# times afterwards: that is a pid-reuse window, and multiplying an accepted
# one by the number of tests is how an accepted risk stops being one.
# `t_reap` has confirmed the process is gone by the time we edit the
# list, so removing it loses nothing.
t_stop_daemon() {
  kill "$1" 2>/dev/null || true
  t_reap "$1" >/dev/null 2>&1 || true
  if [ -s "$XCQ_TEST_DAEMONS" ]; then
    /usr/bin/grep -vx "$1" "$XCQ_TEST_DAEMONS" > "$XCQ_TEST_DAEMONS.keep" \
      || true
    mv "$XCQ_TEST_DAEMONS.keep" "$XCQ_TEST_DAEMONS"
  fi
}

t_daemon_reports_itself_running() {
  home=$(t_new_home)
  d=$(t_daemon "$home") || true
  out=$(XCQ_HOME="$home" "$XCQ" status) || true
  t_assert_contains t_daemon_reports_itself_running "$out" "daemon: running"
  t_stop_daemon "$d"
  out=$(XCQ_HOME="$home" "$XCQ" status) || true
  t_assert_contains t_daemon_reports_itself_running_after "$out" "daemon: not running"
  rm -rf "$home"
}

# The naive `out=$(cmd); rc=$?` shape looks right
# but cannot fail — under this file's `set -eu`, a non-zero exit from an
# assignment-form command substitution aborts the shell before `rc=$?` ever
# runs, so `rc` can only ever read "0" and the failure this assertion
# names (the second daemon returning non-zero instead of declining cleanly)
# would abort the whole SUITE rather than fail one test. `t_status_of`
# exists for exactly this — it wraps the command in an `if`, which `set -e`
# does not apply to — so the exit code is captured through it. The text
# capture is a second, separate invocation, and needs its own guard for the
# same reason: `out=$(cmd 2>&1)` alone is exactly as unsafe, just for the text
# instead of the code, so it too is wrapped as an AND-OR list (`|| true`)
# that `set -e` also does not apply to. With `_single_instance`'s decline
# path mutated to `return 1`, the unwrapped single-line form aborts
# ./xcq-test.sh itself with no output and a daemon left running; this form
# instead reports one clean FAIL.
t_a_second_daemon_declines_to_start() {
  home=$(t_new_home)
  d=$(t_daemon "$home") || true
  rc=$(t_status_of env XCQ_HOME="$home" XCQ_POLL=0.05 "$XCQ" daemon --foreground)
  out=$(XCQ_HOME="$home" XCQ_POLL=0.05 "$XCQ" daemon --foreground 2>&1) || true
  t_assert_eq t_a_second_daemon_declines_to_start_rc "$rc" "0"
  t_assert_contains t_a_second_daemon_declines_to_start "$out" "already running"
  t_stop_daemon "$d"
  rm -rf "$home"
}

# A `waiting` row whose client has already died must never be granted —
# nothing will ever claim it, and if it carried a `held` promise it would be
# a stale orphan. The job is enqueued directly through xcqlib.db (bypassing
# `xcq submit`) with a client_pid that is already dead by construction: the child is spawned,
# waited on to completion, and only then read back.
t_reconcile_reaps_a_waiting_job_whose_client_vanished() {
  home=$(t_new_home)
  /bin/sh -c 'exit 0' &
  dead=$!
  wait "$dead" 2>/dev/null || true
  job=$(XCQ_HOME="$home" PYTHONPATH="$(dirname "$XCQ")" /usr/bin/python3 -c "
from xcqlib import db
conn = db.connect()
print(db.enqueue(conn, mode='shared', kind='run', argv=['/usr/bin/true'],
                  cwd='/tmp', label='ghost', client_pid=$dead))
" 2>/dev/null || echo '?')
  d=$(t_daemon "$home") || true
  got=$(t_await_state "$home" "$job" "lost")
  t_assert_eq t_reconcile_reaps_a_waiting_job_whose_client_vanished "$got" "yes"
  t_stop_daemon "$d"
  rm -rf "$home"
}

# --- the queue: `xcq run` takes its turn from the daemon -------------------
#
# The contract is the same as without a queue: same flags, same streamed
# output, same exit code, same Ctrl-C behaviour. The only difference is that
# a job waits for a grant instead of racing on flock(2) directly.

t_run_waits_for_its_turn_behind_an_exclusive() {
  home=$(t_new_home)
  d=$(t_daemon "$home") || true
  # An exclusive job holding the machine for a second.
  XCQ_HOME="$home" "$XCQ" run --exclusive -- /bin/sleep 1 &
  slow=$!
  n=0; while [ $n -lt 100 ]; do
    XCQ_HOME="$home" "$XCQ" status | /usr/bin/grep -q 'machine: held' && break
    n=$((n + 1)); sleep 0.05
  done
  # A shared job must not start while it is held.
  start=$(/usr/bin/python3 -c 'import time; print(time.time())')
  # t_status_of rather than `|| true`, because here the exit code IS the
  # point (R2). The elapsed-time assertion below cannot tell "waited for
  # its turn, then ran" from "gave up slowly": a `run` that fails after
  # more than 0.4s — which the 60s acquire budget makes entirely possible
  # against a holder the daemon cannot see — sets waited=1 and passes.
  # Asserting the status closes that vacuous pass as well as the abort.
  rc=$(t_status_of env XCQ_HOME="$home" "$XCQ" run --shared -- /usr/bin/true)
  end=$(/usr/bin/python3 -c 'import time; print(time.time())')
  waited=$(/usr/bin/python3 -c "print(1 if $end - $start > 0.4 else 0)")
  t_assert_eq t_run_waits_for_its_turn_behind_an_exclusive "$waited" "1"
  t_assert_eq t_run_waits_for_its_turn_behind_an_exclusive_rc "$rc" "0"
  wait $slow 2>/dev/null || true
  t_stop_daemon "$d"; rm -rf "$home"
}

t_run_still_passes_through_its_exit_code() {
  home=$(t_new_home)
  d=$(t_daemon "$home") || true
  rc=$(t_status_of env XCQ_HOME="$home" "$XCQ" run --shared -- /bin/sh -c 'exit 9')
  t_assert_eq t_run_still_passes_through_its_exit_code "$rc" "9"
  t_stop_daemon "$d"; rm -rf "$home"
}

t_run_records_a_row() {
  home=$(t_new_home)
  d=$(t_daemon "$home") || true
  XCQ_HOME="$home" "$XCQ" run --shared --label mine -- /usr/bin/true || true
  out=$(XCQ_HOME="$home" "$XCQ" status --all) || true
  t_assert_contains t_run_records_a_row "$out" "mine"
  t_assert_contains t_run_records_a_row_state "$out" "done"
  t_stop_daemon "$d"; rm -rf "$home"
}

# XCQ_TURN, the marker an ancestry walk cannot always reach (a
# grandchild that re-setsids is re-parented to pid 1, out of the wrapper's
# chain). The job's own children must inherit it -- runner.py sets it right
# where XCQ_HELD is composed -- so a job that merely echoes it back proves
# the value actually reaches the spawned process's environment, not just
# some intermediate dict.
t_a_run_carries_its_turn_id_in_the_environment() {
  home=$(t_new_home)
  d=$(t_daemon "$home")
  out=$(env XCQ_HOME="$home" "$XCQ" run --shared -- \
    /bin/sh -c 'echo "turn=$XCQ_TURN"' 2>/dev/null || echo '?')
  t_assert_contains t_a_run_carries_its_turn_id_in_the_environment "$out" "turn=1"
  t_stop_daemon "$d"
  rm -rf "$home"
}

t_run_refuses_without_a_daemon() {
  home=$(t_new_home)
  rc=$(t_status_of env XCQ_HOME="$home" XCQ_KICKSTART=/usr/bin/true \
        XCQ_START_TIMEOUT=0.5 \
        "$XCQ" run --shared -- /usr/bin/true)
  t_assert_eq t_run_refuses_without_a_daemon "$rc" "69"
  rm -rf "$home"
}

# This is the test that stands in for the real installed LaunchAgent.
# It cannot bootstrap gui/$UID/<the agent's label> without touching the user's real
# ~/Library/LaunchAgents, which no test may do — so it hands ensure_daemon a
# throwaway XCQ_KICKSTART shim that plays the same role launchctl kickstart
# does in production: start the daemon and return, with the daemon itself
# left running detached.
#
# Every other happy-path test in this file pre-starts its daemon with
# t_daemon before calling `xcq run`, so none of them actually exercises a
# client discovering no daemon and starting one itself. This is the one that
# does — deleting ensure_daemon's subprocess.run call turns this "0" into
# "69".
#
# `pkill -f` cannot find this daemon: a background job's env-var prefix
# (XCQ_HOME=...) is not part of its argv, so a pattern built from it never
# matches (`FOO=bar sleep 30 &` then `pkill -f
# FOO=bar` finds nothing). So the shim records its own child's pid to a
# file, and the test's own cleanup reaps that pid with the suite's existing
# t_stop_daemon/t_reap, the same way t_daemon's own callers do. It also
# appends the pid to $XCQ_TEST_DAEMONS (already exported at the top of this
# file): that is the suite-wide EXIT trap's reap list, a second, independent
# net for the case this test aborts between starting the daemon and
# reaching its own cleanup below.
t_a_client_starts_the_daemon_itself() {
  home=$(t_new_home)
  cat > "$home/kickstart.sh" <<SH
#!/bin/sh
XCQ_HOME="$home" XCQ_POLL=0.05 "$XCQ" daemon --foreground \
  >"$home/daemon.out" 2>&1 &
echo \$! > "$home/daemon.pid"
echo \$! >> "$XCQ_TEST_DAEMONS"
SH
  chmod +x "$home/kickstart.sh"
  rc=$(t_status_of env XCQ_HOME="$home" XCQ_KICKSTART="$home/kickstart.sh" \
        "$XCQ" run --shared -- /usr/bin/true)
  t_assert_eq t_a_client_starts_the_daemon_itself "$rc" "0"
  dpid=$(cat "$home/daemon.pid" 2>/dev/null || echo '')
  [ -n "$dpid" ] && t_stop_daemon "$dpid"
  rm -rf "$home"
}

# ensure_daemon runs once, before enqueue; await_turn must
# re-check it, or a daemon that dies mid-wait strands a client with no
# --wait-timeout waiting forever — hanging with no diagnostic is the exact
# failure locks.py's own design notes argue against. t_hold keeps the
# machine busy so this client actually reaches "waiting" (a job that gets
# granted immediately never exercises await_turn's re-check at all); no
# --wait-timeout on the client itself, so nothing but the daemon re-check
# can ever bound it — a broken re-check can only hang, never time out on its own.
t_run_exits_when_the_daemon_dies_mid_wait_instead_of_hanging() {
  home=$(t_new_home)
  d=$(t_daemon "$home") || true
  pid=$(t_hold "$home" --exclusive "$home/held")
  # `set -eu` is inherited into this backgrounded subshell, so the naive
  # "cmd; echo $? > file" shape aborts the subshell the moment the client
  # exits non-zero (69, the very outcome under test) — before the echo ever
  # runs, leaving no result file behind at all. `if/then/else` is the shape
  # this file already uses elsewhere for exactly this reason.
  ( if env XCQ_HOME="$home" XCQ_KICKSTART=/usr/bin/true XCQ_START_TIMEOUT=0.5 \
          "$XCQ" run --shared -- /usr/bin/true >/dev/null 2>&1; then
      echo 0 > "$home/client_rc"
    else
      echo $? > "$home/client_rc"
    fi ) &
  client=$!
  n=0
  while [ $n -lt 100 ]; do
    XCQ_HOME="$home" "$XCQ" status --all 2>/dev/null \
      | /usr/bin/grep -Eq 'waiting +shared' && break
    n=$((n + 1)); sleep 0.05
  done
  kill -9 "$d" 2>/dev/null || true
  t_reap "$d" >/dev/null 2>&1 || true
  n=0
  while [ $n -lt 100 ]; do
    [ -f "$home/client_rc" ] && break
    n=$((n + 1)); sleep 0.1
  done
  rc=$(cat "$home/client_rc" 2>/dev/null || echo '?')
  t_assert_eq t_run_exits_when_the_daemon_dies_mid_wait_instead_of_hanging "$rc" "69"
  kill -TERM "$pid" 2>/dev/null || true
  t_reap "$pid" || true
  kill -9 "$client" 2>/dev/null || true
  rm -rf "$home"
}

t_a_covered_nesting_never_enters_the_queue() {
  # A fully covered nested run must never take a turn, because it already
  # holds every lock it wants — enqueueing it anyway is the exact deadlock
  # XCQ_HELD exists to prevent (a job queueing behind its own ancestor's
  # lock). The exit code and the inner output alone do not prove this: the
  # scheduler's own separate "a nested job jumps the queue" rule (sched.py)
  # can carry a queued-anyway nested job through to the same rc=0/"inner"
  # result via the slow path, so this also asserts directly that the inner
  # run left no row behind at all — only the outer job's.
  #
  # `rc=$?` after an assignment-form command substitution can
  # only ever read 0 under this file's `set -eu` — a non-zero exit (the
  # natural shape of the very failure this test exists to catch: a
  # broken fully_covered enqueues the inner run behind its own parent,
  # which times out at 75) aborts the whole SUITE at that line, before
  # `rows` is ever computed, rather than failing this one test. Run once,
  # capture the code via an `if` (which `set -e` does not apply to) and the
  # text from the same invocation via a temp file.
  home=$(t_new_home)
  d=$(t_daemon "$home") || true
  outfile=$(mktemp "${TMPDIR:-/tmp}/xcq-covered.XXXXXX")
  if XCQ_HOME="$home" "$XCQ" run --exclusive -- /bin/sh -c "
      XCQ_KICKSTART=/usr/bin/true $XCQ run --shared -- /bin/echo inner" \
      >"$outfile" 2>&1; then
    rc=0
  else
    rc=$?
  fi
  out=$(cat "$outfile") || true
  rm -f "$outfile"
  rows=$(XCQ_HOME="$home" "$XCQ" status --all --json 2>/dev/null \
         | /usr/bin/python3 -c "import json,sys; print(len(json.load(sys.stdin)['jobs']))" 2>/dev/null || echo '?')
  t_stop_daemon "$d"
  t_assert_eq t_a_covered_nesting_never_enters_the_queue_rc "$rc" "0"
  t_assert_contains t_a_covered_nesting_never_enters_the_queue "$out" "inner"
  t_assert_eq t_a_covered_nesting_never_enters_the_queue_rows "$rows" "1"
  rm -rf "$home"
}

# `--wait-timeout` is floored at a few daemon ticks: a turn can only
# ever arrive on a tick, so a literal 0 would always expire before the daemon
# could answer. These two pin both directions of that floor — it must still
# let an idle machine through, and it must not be so generous that a busy one
# drains before the deadline.

t_wait_timeout_zero_still_grants_an_idle_machine() {
  home=$(t_new_home)
  st=$(t_status_of env XCQ_HOME="$home" "$XCQ" run --shared --wait-timeout 0 -- /usr/bin/true)
  t_assert_eq t_wait_timeout_zero_still_grants_an_idle_machine "$st" "0"
  rm -rf "$home"
}

t_wait_timeout_zero_still_refuses_a_busy_machine() {
  home=$(t_new_home)
  pid=$(t_hold "$home" --exclusive "$home/held")
  st=$(t_status_of env XCQ_HOME="$home" "$XCQ" run --shared --wait-timeout 0 -- /usr/bin/true)
  t_assert_eq t_wait_timeout_zero_still_refuses_a_busy_machine "$st" "75"
  kill -TERM "$pid" 2>/dev/null || true
  t_reap "$pid" || true
  rm -rf "$home"
}

# t_run_waits_for_its_turn_behind_an_exclusive above cannot tell
# queue-waiting apart from plain flock-blocking (an elapsed-time assertion
# is true either way), so this is the `xcq run`-level test of the queue's
# headline behaviour: writer preference, end to end. It is deterministic,
# with no timing assertion. Plain flock (no writer preference) would admit
# the second shared job; the queue does not.
t_a_waiting_exclusive_blocks_a_new_shared_end_to_end() {
  home=$(t_new_home)
  d=$(t_daemon "$home") || true
  shared_pid=$(t_hold "$home" --shared "$home/held")
  # An exclusive job cannot be granted while the shared holder is running,
  # so it queues. Wait for ITS OWN row to actually read "waiting" — writer
  # preference is a property of the queue's state, not of elapsed time.
  XCQ_HOME="$home" "$XCQ" run --exclusive -- /bin/sleep 5 >/dev/null 2>&1 &
  exclusive_pid=$!
  n=0; got=no
  while [ $n -lt 100 ]; do
    state=$(XCQ_HOME="$home" "$XCQ" status --all --json 2>/dev/null \
            | /usr/bin/python3 -c "
import json, sys
rows = json.load(sys.stdin)['jobs']
ex = [r for r in rows if r['mode'] == 'exclusive']
print(ex[-1]['state'] if ex else '?')
" 2>/dev/null || echo '?')
    [ "$state" = "waiting" ] && { got=yes; break; }
    n=$((n + 1)); sleep 0.05
  done
  t_assert_eq t_a_waiting_exclusive_blocks_a_new_shared_end_to_end_setup "$got" "yes"
  # The waiting exclusive must also stop a second shared job — a trickle
  # of shared jobs starving a waiting exclusive test run is the whole reason
  # this queue exists.
  rc=$(t_status_of env XCQ_HOME="$home" "$XCQ" run --shared --wait-timeout 0 -- /usr/bin/true)
  t_assert_eq t_a_waiting_exclusive_blocks_a_new_shared_end_to_end "$rc" "75"
  kill -TERM "$shared_pid" 2>/dev/null || true
  t_reap "$shared_pid" || true
  kill -TERM "$exclusive_pid" 2>/dev/null || true
  t_reap "$exclusive_pid" || true
  t_stop_daemon "$d"
  rm -rf "$home"
}

# The daemon cannot see a lock taken outside
# its own queue — an older xcq, a manual flock, a leaked lock — so it will
# still grant a turn for this job. What has to save `xcq run` from hanging
# forever is the acquire budget in runner.run_claimed. It must be
# INDEPENDENT of --wait-timeout, not max()'d with it — a coupled version
# would let a generous --wait-timeout silently extend how long a foreign
# holder can block a granted job. --wait-timeout 5 and XCQ_ACQUIRE_TIMEOUT=1 are
# deliberately different values so a coupled (max()'d) implementation and a
# correctly decoupled one produce different ELAPSED TIMES, not just the
# same exit code — rc=75 either way is exactly why equal values
# (--wait-timeout 1, XCQ_ACQUIRE_TIMEOUT=1, so max(1,1)=1 regardless) could
# not catch the coupling bug. The foreign
# holder sleeps for 8s, comfortably past both the correct ~1s and the
# coupled ~5s, so nothing here races the holder's own release.
t_run_gives_up_on_a_foreign_holder_within_its_acquire_budget() {
  home=$(t_new_home)
  d=$(t_daemon "$home") || true
  XCQ_HOME="$home" /usr/bin/python3 -c "
import sys, os, fcntl, time
sys.path.insert(0, '$PWD')
from xcqlib import locks
fd = os.open(locks.lock_path('machine'), os.O_RDWR | os.O_CREAT, 0o666)
fcntl.flock(fd, fcntl.LOCK_EX)
time.sleep(8)
" &
  foreign=$!
  n=0
  while [ $n -lt 100 ]; do
    XCQ_HOME="$home" "$XCQ" status | /usr/bin/grep -q 'machine: held' && break
    n=$((n + 1)); sleep 0.05
  done
  start=$(/usr/bin/python3 -c 'import time; print(time.time())')
  rc=$(t_status_of env XCQ_HOME="$home" XCQ_ACQUIRE_TIMEOUT=1 \
        "$XCQ" run --shared --wait-timeout 5 -- /usr/bin/true)
  end=$(/usr/bin/python3 -c 'import time; print(time.time())')
  # Generous on purpose (correct is ~1s, coupled/buggy is ~5s) so this isn't
  # a stopwatch race — it only needs to tell "gave up fast" from "waited for
  # the larger of the two budgets", not pin an exact duration.
  #
  # The upper bound alone cannot tell the correct ~1s wait
  # from giving up instantly (~0s) — both are < 3. A lower bound of 0.5s
  # (comfortably under the correct ~1s, comfortably over "instant") is what
  # actually proves the acquire budget was consulted at all, not skipped.
  fast=$(/usr/bin/python3 -c "print(1 if 0.5 < $end - $start < 3 else 0)")
  state=$(XCQ_HOME="$home" "$XCQ" status --all --json 2>/dev/null \
          | /usr/bin/python3 -c "
import json, sys
rows = json.load(sys.stdin)['jobs']
print(rows[-1]['state'] if rows else '?')
" 2>/dev/null || echo '?')
  t_assert_eq t_run_gives_up_on_a_foreign_holder_within_its_acquire_budget "$rc" "75"
  t_assert_eq t_run_gives_up_on_a_foreign_holder_within_its_acquire_budget_fast "$fast" "1"
  t_assert_eq t_run_gives_up_on_a_foreign_holder_within_its_acquire_budget_state "$state" "lost"
  kill -TERM "$foreign" 2>/dev/null || true
  t_reap "$foreign" || true
  t_stop_daemon "$d"
  rm -rf "$home"
}

# --- submit / exec -----------------------------------------------------------

t_submit_runs_the_job_detached() {
  home=$(t_new_home)
  d=$(t_daemon "$home") || true
  id=$(XCQ_HOME="$home" "$XCQ" submit --shared --label detached -- \
        /bin/sh -c "echo hello-from-the-daemon") || true
  t_assert_eq t_submit_prints_an_id "$id" "1"
  got=$(t_await_state "$home" "$id" done)
  t_assert_eq t_submit_runs_the_job_detached "$got" "yes"
  log=$(cat "$home/jobs/$id/stdout.log") || true
  t_assert_contains t_submit_captures_output "$log" "hello-from-the-daemon"
  t_stop_daemon "$d"; rm -rf "$home"
}

t_submit_records_the_exit_code() {
  home=$(t_new_home)
  d=$(t_daemon "$home") || true
  id=$(XCQ_HOME="$home" "$XCQ" submit --shared -- /bin/sh -c 'exit 5') || true
  # Assert this verdict: if the job never reached "done" the test would fall
  # straight through to the JSON parse below and fail there, confusingly.
  # Asserting it here means a hang is reported as a hang.
  got=$(t_await_state "$home" "$id" done)
  t_assert_eq t_submit_records_the_exit_code_reached_done "$got" "yes"
  # --all: a bare `status --json` filters to non-terminal states (see
  # t_await_state's own comment above), and this job is done by now.
  code=$(XCQ_HOME="$home" "$XCQ" status --all --json | /usr/bin/python3 -c "
import json,sys; print(json.load(sys.stdin)['jobs'][0]['exit_code'])" 2>/dev/null || echo '?')
  t_assert_eq t_submit_records_the_exit_code "$code" "5"
  t_stop_daemon "$d"; rm -rf "$home"
}

t_a_submitted_job_takes_the_lock() {
  home=$(t_new_home)
  d=$(t_daemon "$home") || true
  id=$(XCQ_HOME="$home" "$XCQ" submit --exclusive -- /bin/sleep 2) || true
  got=$(t_await_state "$home" "$id" running)
  t_assert_eq t_a_submitted_job_takes_the_lock_running "$got" "yes"
  # The row reaching "running" (claimed) and
  # the wrapper actually taking the flock are two different moments —
  # `db.claim` happens before `locks.acquire` in run_claimed. A single
  # sample would race that window, so poll.
  n=0
  state=""
  while [ $n -lt 100 ]; do
    state=$(XCQ_HOME="$home" "$XCQ" status | /usr/bin/sed -n '1p') || true
    printf '%s' "$state" | /usr/bin/grep -qF 'held (exclusive)' && break
    n=$((n + 1)); sleep 0.05
  done
  t_assert_contains t_a_submitted_job_takes_the_lock "$state" "held (exclusive)"
  XCQ_HOME="$home" "$XCQ" cancel "$id" >/dev/null 2>&1 || true
  t_stop_daemon "$d"; rm -rf "$home"
}

t_a_submitted_job_gets_the_submitters_environment() {
  home=$(t_new_home)
  d=$(t_daemon "$home") || true
  id=$(XCQ_HOME="$home" MARKER=carried-through "$XCQ" submit --shared -- \
        /bin/sh -c 'echo "marker=$MARKER"') || true
  got=$(t_await_state "$home" "$id" done)
  t_assert_eq t_a_submitted_job_gets_the_submitters_environment_reached_done \
    "$got" "yes"
  log=$(cat "$home/jobs/$id/stdout.log") || true
  t_assert_contains t_a_submitted_job_gets_the_submitters_environment \
    "$log" "marker=carried-through"
  t_stop_daemon "$d"; rm -rf "$home"
}

t_a_submitted_job_holds_no_inherited_locks() {
  # Submitting from inside a job must not tell the submitted job it already
  # holds the machine lock — it does not, and believing so would skip the
  # acquire entirely.
  home=$(t_new_home)
  d=$(t_daemon "$home") || true
  id=$(XCQ_HOME="$home" "$XCQ" run --exclusive -- /bin/sh -c \
        "$XCQ submit --shared -- /bin/sh -c 'echo held=\$XCQ_HELD'") || true
  got=$(t_await_state "$home" "$id" done)
  t_assert_eq t_a_submitted_job_holds_no_inherited_locks_reached_done \
    "$got" "yes"
  log=$(cat "$home/jobs/$id/stdout.log") || true
  t_assert_contains t_a_submitted_job_holds_no_inherited_locks "$log" "\"machine\": \"shared\""
  t_stop_daemon "$d"; rm -rf "$home"
}

# The assertion above checks only OUR OWN lock root's entry in XCQ_HELD,
# which run_claimed always overwrites truthfully regardless of whether the
# filter that is supposed to drop a FOREIGN root's entry actually works — it
# can never fail. What can actually leak
# is a different root's entry, carried through verbatim: a submitted job's
# own child, if it happened to run against THAT root, would see it as
# already covered and skip its queue entirely. Simulate the leaked promise
# directly (a real nested-root scenario is exactly what
# t_a_submitted_job_holds_no_inherited_locks already exercises) and assert
# the foreign root's name is absent from what the job's child actually saw.
t_a_submitted_job_drops_a_foreign_lock_root_from_xcq_held() {
  home=$(t_new_home)
  d=$(t_daemon "$home") || true
  id=$(XCQ_HOME="$home" \
       XCQ_HELD='{"/some/other/xcq-root": {"machine": "exclusive"}}' \
       "$XCQ" submit --shared -- /bin/sh -c 'echo held=$XCQ_HELD') || true
  got=$(t_await_state "$home" "$id" done)
  t_assert_eq t_a_submitted_job_drops_a_foreign_lock_root_reached_done \
    "$got" "yes"
  log=$(cat "$home/jobs/$id/stdout.log") || true
  t_assert_not_contains t_a_submitted_job_drops_a_foreign_lock_root_from_xcq_held \
    "$log" "/some/other/xcq-root"
  t_stop_daemon "$d"; rm -rf "$home"
}

# --no-caffeinate is parsed but not wired to anything in cmd_submit —
# accepting it and silently ignoring it would be the worst of the options
# for the one front end whose whole point is an unattended run. It is
# rejected outright, before any daemon or row exists, so this needs neither.
t_submit_rejects_no_caffeinate() {
  home=$(t_new_home)
  st=$(t_status_of env XCQ_HOME="$home" \
        "$XCQ" submit --shared --no-caffeinate -- /bin/true)
  t_assert_eq t_submit_rejects_no_caffeinate "$st" "64"
  rm -rf "$home"
}

# cmd_exec must pass an acquire deadline to run_claimed: without one, a
# submitted job waiting on a foreign flock holder — one the daemon cannot
# see — would sit "running" forever, and the scheduler's rule 1 would wedge
# every OTHER exclusive job behind it too, because a "running" row is never
# revisited on its own. Two independent timeout
# knobs, deliberately given DIFFERENT values (XCQ_GRANT_TIMEOUT=1, forced by
# t_daemon, on the daemon side; XCQ_ACQUIRE_TIMEOUT=3 recorded on the
# SUBMITTING side, which is what actually reaches cmd_exec via env.json) so
# that a fix which read the wrong budget would still show up as a wrong
# elapsed time, not just a right-looking exit code. The foreign holder
# sleeps 8s — comfortably past either budget — so nothing here races its
# own release, and job2 proves the queue itself isn't wedged, not just that
# job1 eventually gives up.
t_a_submitted_job_gives_up_on_a_foreign_holder_within_its_acquire_budget() {
  home=$(t_new_home)
  d=$(t_daemon "$home") || true
  XCQ_HOME="$home" /usr/bin/python3 -c "
import sys, os, fcntl, time
sys.path.insert(0, '$PWD')
from xcqlib import locks
fd = os.open(locks.lock_path('machine'), os.O_RDWR | os.O_CREAT, 0o666)
fcntl.flock(fd, fcntl.LOCK_EX)
time.sleep(8)
" &
  foreign=$!
  n=0
  while [ $n -lt 100 ]; do
    XCQ_HOME="$home" "$XCQ" status | /usr/bin/grep -q 'machine: held' && break
    n=$((n + 1)); sleep 0.05
  done
  start=$(/usr/bin/python3 -c 'import time; print(time.time())')
  id1=$(XCQ_HOME="$home" XCQ_ACQUIRE_TIMEOUT=3 \
        "$XCQ" submit --exclusive -- /bin/true) || true
  id2=$(XCQ_HOME="$home" "$XCQ" submit --exclusive -- /bin/true) || true
  got1=$(t_await_state "$home" "$id1" lost)
  end=$(/usr/bin/python3 -c 'import time; print(time.time())')
  # Generous on purpose (correct is ~3s; hanging until the foreign holder
  # releases is ~8s) — this only needs to tell "gave up on its own budget"
  # from "never gave up", not pin an exact duration.
  #
  # The upper bound alone cannot tell the correct ~3s
  # (acquire_grace) from grant_timeout()'s 1s (t_daemon forces
  # XCQ_GRANT_TIMEOUT=1) nor from giving up instantly — all three are < 6.
  # A lower bound of 2s excludes both wrong-knob-read outcomes while still
  # admitting the correct ~3s.
  fast=$(/usr/bin/python3 -c "print(1 if 2 < $end - $start < 6 else 0)")
  # job2 is the "second job wedged behind it" half of the check: once job1 leaves
  # `running` (whether by giving up or by finishing), the scheduler's rule
  # 1 no longer sees an exclusive job occupying the machine, so job2 must
  # itself reach `running` promptly — it will then sit blocked on the still
  # -live foreign holder for the rest of its own (default, generous) budget,
  # which is exactly the window this poll needs to observe it in.
  got2=$(t_await_state "$home" "$id2" running)
  t_assert_eq t_a_submitted_job_gives_up_on_a_foreign_holder_within_its_acquire_budget \
    "$got1" "yes"
  t_assert_eq t_a_submitted_job_gives_up_on_a_foreign_holder_within_its_acquire_budget_fast \
    "$fast" "1"
  t_assert_eq t_a_submitted_job_gives_up_on_a_foreign_holder_within_its_acquire_budget_not_wedged \
    "$got2" "yes"
  kill -TERM "$foreign" 2>/dev/null || true
  t_reap "$foreign" || true
  # job2 unblocks the instant the foreign holder releases and runs to
  # completion on its own (writing to $home the whole time) — waiting for
  # it here is what keeps the cleanup below from racing those writes.
  # Without this wait, `rm -rf` below intermittently fails with "Directory
  # not empty" and, under this file's `set -eu`, takes the whole suite down
  # with it rather than just this one test.
  t_await_state "$home" "$id2" done >/dev/null
  t_stop_daemon "$d"
  rm -rf "$home" 2>/dev/null || true
}

# Killing the daemon must not touch a job it already spawned — the daemon is
# that job's parent and nothing more (runner.py's own docstring).
t_a_submitted_job_survives_the_daemons_death() {
  home=$(t_new_home)
  d=$(t_daemon "$home") || true
  id=$(XCQ_HOME="$home" "$XCQ" submit --shared -- \
        /bin/sh -c 'sleep 1; echo survived-daemon-kill') || true
  got=$(t_await_state "$home" "$id" running)
  t_assert_eq t_a_submitted_job_survives_the_daemons_death_running "$got" "yes"
  kill -9 "$d" 2>/dev/null || true
  t_reap "$d" >/dev/null 2>&1 || true
  got=$(t_await_state "$home" "$id" done)
  t_assert_eq t_a_submitted_job_survives_the_daemons_death "$got" "yes"
  log=$(cat "$home/jobs/$id/stdout.log") || true
  t_assert_contains t_a_submitted_job_survives_the_daemons_death_output \
    "$log" "survived-daemon-kill"
  rm -rf "$home"
}

# --- wait / log / cancel -----------------------------------------------------

t_wait_returns_the_jobs_exit_code() {
  home=$(t_new_home)
  d=$(t_daemon "$home") || true
  id=$(XCQ_HOME="$home" "$XCQ" submit --shared -- /bin/sh -c 'exit 4') || true
  # A bare `wait` has no default deadline — bound it so a
  # bug that stops the job ever reaching a terminal state hangs
  # this one test's 10s instead of the whole suite forever.
  rc=$(t_status_of env XCQ_HOME="$home" "$XCQ" wait --timeout 10 "$id")
  t_assert_eq t_wait_returns_the_jobs_exit_code "$rc" "4"
  t_stop_daemon "$d"; rm -rf "$home"
}

t_wait_on_a_cancelled_job_is_75() {
  home=$(t_new_home)
  d=$(t_daemon "$home") || true
  block=$(XCQ_HOME="$home" "$XCQ" submit --exclusive -- /bin/sleep 5) || true
  t_await_state "$home" "$block" running >/dev/null
  queued=$(XCQ_HOME="$home" "$XCQ" submit --shared -- /bin/true) || true
  XCQ_HOME="$home" "$XCQ" cancel "$queued" >/dev/null || true
  rc=$(t_status_of env XCQ_HOME="$home" "$XCQ" wait "$queued")
  t_assert_eq t_wait_on_a_cancelled_job_is_75 "$rc" "75"
  XCQ_HOME="$home" "$XCQ" cancel "$block" >/dev/null || true
  t_stop_daemon "$d"; rm -rf "$home"
}

t_cancel_kills_a_running_job() {
  home=$(t_new_home)
  d=$(t_daemon "$home") || true
  id=$(XCQ_HOME="$home" "$XCQ" submit --shared -- /bin/sleep 30) || true
  t_await_state "$home" "$id" running >/dev/null
  XCQ_HOME="$home" "$XCQ" cancel "$id" >/dev/null || true
  got=$(t_await_state "$home" "$id" cancelled)
  t_assert_eq t_cancel_kills_a_running_job "$got" "yes"
  t_assert_eq t_cancel_releases_the_lock \
    "$(XCQ_HOME="$home" "$XCQ" status | /usr/bin/sed -n '1p')" "machine: free"
  # cmd_wait's ternary encodes "a job that never ran is not a job that
  # failed". Only a job cancelled WHILE RUNNING can tell it from a plain
  # pass-through of the exit code: db.finish writes state='cancelled'
  # together with the real (SIGTERM-derived, 143) exit code, so dropping the
  # ternary would return 143 here instead of 75. This job is exactly that
  # case.
  rc=$(t_status_of env XCQ_HOME="$home" "$XCQ" wait --timeout 10 "$id")
  t_assert_eq t_cancel_kills_a_running_job_wait_reports_75 "$rc" "75"
  t_stop_daemon "$d"; rm -rf "$home"
}

# A submit-kind wrapper's own process group contains
# only the wrapper itself (daemon.spawn_submitted's start_new_session=
# True + locks.spawn's own setsid on the job it execs), so killpg(pid) and
# kill(pid) are indistinguishable by construction here — the actual
# group-teardown property is already pinned elsewhere, by
# t_sigterm_kills_the_child and t_lingering_grandchild_is_reaped. What
# THIS test pins: cancel's signal actually reaches a live, running
# submitted job at all — not vacuous (a mutation that skips signalling
# entirely reddens all three assertions below).
t_cancel_signal_reaches_a_running_submitted_job() {
  home=$(t_new_home)
  d=$(t_daemon "$home") || true
  marker="$home/grandchild-alive"
  id=$(XCQ_HOME="$home" "$XCQ" submit --shared -- /bin/sh -c \
        "( while :; do touch $marker; sleep 0.1; done ) & sleep 30") || true
  t_await_state "$home" "$id" running >/dev/null
  n=0; while [ $n -lt 60 ] && [ ! -f "$marker" ]; do n=$((n+1)); sleep 0.05; done
  XCQ_HOME="$home" "$XCQ" cancel "$id" >/dev/null || true
  t_await_state "$home" "$id" cancelled >/dev/null
  rm -f "$marker"; sleep 0.5
  t_assert_eq t_cancel_signal_reaches_a_running_submitted_job \
    "$([ -f "$marker" ] && echo alive || echo reaped)" "reaped"
  t_stop_daemon "$d"; rm -rf "$home"
}

# A run-kind job's wrapper IS the `xcq run` client process itself — never
# `setsid`'d anywhere, so it is not its own process group's leader (under a
# non-interactive shell, `xcq run`'s own pid is not its pgid). killpg on the
# wrapper's pid would address a process group this job does not own;
# os.kill only needs a pid, so it works here regardless of group
# membership. This cancels a run-kind job while it's actually running and
# checks both that the row reaches `cancelled` AND that the real child
# process is gone — not just that something stopped.
t_cancel_kills_a_running_run_kind_job() {
  home=$(t_new_home)
  marker="$home/run-kind-child-alive"
  XCQ_HOME="$home" "$XCQ" run --shared -- \
    /bin/sh -c "echo \$\$ > '$marker'; sleep 30" >/dev/null 2>&1 &
  client_pid=$!
  i=0
  while [ ! -s "$marker" ]; do
    i=$((i + 1))
    [ "$i" -gt 300 ] && break
    /bin/sleep 0.05
  done
  child=$(cat "$marker" 2>/dev/null || echo "")
  id=$(XCQ_HOME="$home" "$XCQ" status --all --json 2>/dev/null \
       | /usr/bin/python3 -c "
import json, sys
rows = json.load(sys.stdin)['jobs']
print(rows[-1]['id'] if rows else '?')" 2>/dev/null || echo '?')
  got=$(t_await_state "$home" "$id" running)
  t_assert_eq t_cancel_kills_a_running_run_kind_job_running "$got" "yes"
  XCQ_HOME="$home" "$XCQ" cancel "$id" >/dev/null || true
  got=$(t_await_state "$home" "$id" cancelled)
  t_assert_eq t_cancel_kills_a_running_run_kind_job "$got" "yes"
  if [ -n "$child" ]; then
    i=0
    while kill -0 "$child" 2>/dev/null; do
      i=$((i + 1))
      [ "$i" -gt 40 ] && break
      /bin/sleep 0.05
    done
    if kill -0 "$child" 2>/dev/null; then
      t_fail=$((t_fail + 1))
      printf 'FAIL cancel left a run-kind child running (pid %s)\n' "$child" >&2
      kill -KILL "$child" 2>/dev/null || true
    else
      t_pass=$((t_pass + 1))
    fi
  else
    t_fail=$((t_fail + 1))
    printf 'FAIL run-kind cancel test never captured a child pid\n' >&2
  fi
  kill -9 "$client_pid" 2>/dev/null || true
  wait "$client_pid" 2>/dev/null || true
  rm -rf "$home"
}

# The end-to-end half of TestCancelForce's refusal case -- this
# suite's own daemon and a real `xcq submit --exclusive -- sleep 30` are a
# turn `daemon.dead_turn_reason` cannot call dead by any of its three
# predicates, so `cancel --force` against it must refuse (exit 75) rather
# than retire the row out from under a job that is genuinely still
# running.
t_cancel_force_refuses_a_live_run() {
  home=$(t_new_home)
  # Unguarded under `set -eu`, this assignment-form substitution would abort
  # the whole suite with no summary if t_daemon ever returned 1 -- see the
  # convention documented above t_daemon.
  d=$(t_daemon "$home") || true
  id=$(env XCQ_HOME="$home" "$XCQ" submit --exclusive -- /bin/sleep 30 \
        2>/dev/null || echo '?')
  t_await_state "$home" "$id" running >/dev/null
  rc=$(t_status_of env XCQ_HOME="$home" "$XCQ" cancel --force "$id")
  t_assert_eq t_cancel_force_refuses_a_live_run "$rc" "75"
  env XCQ_HOME="$home" "$XCQ" cancel "$id" >/dev/null 2>&1 || true
  t_stop_daemon "$d"
  rm -rf "$home"
}

t_log_prints_the_jobs_output() {
  home=$(t_new_home)
  d=$(t_daemon "$home") || true
  id=$(XCQ_HOME="$home" "$XCQ" submit --shared -- /bin/echo written-to-the-log) || true
  # Bounded, same reasoning as above.
  XCQ_HOME="$home" "$XCQ" wait --timeout 10 "$id" >/dev/null 2>&1 || true
  # `|| true`: unguarded, this capture would abort the whole run with no
  # summary line if the job had been marked `lost` before its wrapper was
  # ever spawned (no log, so `log` exits 75 and `set -e` kills the suite).
  # The product prevents that (see db.enqueue's `staged`) — the guard is
  # here because a test must report a product failure, not become one.
  out=$(XCQ_HOME="$home" "$XCQ" log "$id") || true
  t_assert_contains t_log_prints_the_jobs_output "$out" "written-to-the-log"
  t_stop_daemon "$d"; rm -rf "$home"
}

# `log`'s exit codes. A job that does not exist is 64, as for `wait` and
# `cancel` with the same argv — a retry loop told 75 ("temporary, try
# again") about a typo'd id would spin forever. 75 is kept for the genuinely temporary case, which is
# what EX_TEMPFAIL means. No daemon in either test: neither needs one, and
# an exit-code contract should not depend on one.

t_log_for_an_unknown_job_is_64() {
  home=$(t_new_home)
  st=$(t_status_of env XCQ_HOME="$home" "$XCQ" log 7)
  t_assert_eq t_log_for_an_unknown_job_is_64 "$st" "64"
  # And it must not have created a directory for a job that never existed:
  # reaching the log through db.jobs_dir would create one for any id a caller
  # typed — and `prune` has no row to judge that by.
  t_assert_eq t_log_for_an_unknown_job_creates_nothing \
    "$([ -e "$home/jobs/7" ] && echo present || echo absent)" "absent"
  rm -rf "$home"
}

t_log_before_any_output_is_75() {
  home=$(t_new_home)
  # A real row with no wrapper spawned yet, made directly rather than by
  # racing a daemon: the state under test is "queued, nothing written", and
  # arranging it through a live daemon would be a timing bet.
  XCQ_HOME="$home" PYTHONPATH="$(dirname "$XCQ")" /usr/bin/python3 -c "
from xcqlib import db
conn = db.connect()
db.enqueue(conn, mode='shared', kind='submit', argv=['/usr/bin/true'],
            cwd='/tmp', label='nolog')" >/dev/null
  st=$(t_status_of env XCQ_HOME="$home" "$XCQ" log 1)
  t_assert_eq t_log_before_any_output_is_75 "$st" "75"
  rm -rf "$home"
}

# --- coalescing ---------------------------------------------------------

t_submit_supersedes_an_identical_queued_job() {
  home=$(t_new_home); repo="$home/repo"
  mkdir -p "$repo" && (cd "$repo" && git init -q -b main \
    && git config user.email t@example.com && git config user.name T \
    && echo one > f && git add f && git commit -qm one)
  d=$(t_daemon "$home") || true
  block=$(XCQ_HOME="$home" "$XCQ" submit --exclusive -- /bin/sleep 5) || true
  t_await_state "$home" "$block" running >/dev/null
  first=$(cd "$repo" && XCQ_HOME="$home" "$XCQ" submit --shared -- /bin/true) || true
  err="$home/second.err"
  second=$(cd "$repo" && XCQ_HOME="$home" "$XCQ" submit --shared -- /bin/true 2>"$err") || true
  got=$(t_await_state "$home" "$first" cancelled)
  t_assert_eq t_submit_supersedes_an_identical_queued_job "$got" "yes"
  t_assert_eq t_submit_keeps_the_newer_job \
    "$(t_await_state "$home" "$second" waiting)" "yes"
  # The stderr notice is the only part of this an operator actually sees —
  # pin it, not just the database's own state.
  t_assert_contains t_submit_supersedes_an_identical_queued_job \
    "$(cat "$err")" "xcq: superseded #$first"
  XCQ_HOME="$home" "$XCQ" cancel "$block" "$second" >/dev/null || true
  t_stop_daemon "$d"; rm -rf "$home"
}

t_a_dirty_tree_is_never_superseded() {
  home=$(t_new_home); repo="$home/repo"
  mkdir -p "$repo" && (cd "$repo" && git init -q -b main \
    && git config user.email t@example.com && git config user.name T \
    && echo one > f && git add f && git commit -qm one && echo two > f)
  d=$(t_daemon "$home") || true
  block=$(XCQ_HOME="$home" "$XCQ" submit --exclusive -- /bin/sleep 5) || true
  t_await_state "$home" "$block" running >/dev/null
  first=$(cd "$repo" && XCQ_HOME="$home" "$XCQ" submit --shared -- /bin/true) || true
  second=$(cd "$repo" && XCQ_HOME="$home" "$XCQ" submit --shared -- /bin/true) || true
  # Supersede runs inside the second submit on
  # an autocommit connection, so the row is already final by the time
  # `second=$(...)` returns above — no sleep needed, no timing dependence.
  state=$(XCQ_HOME="$home" "$XCQ" status --json | /usr/bin/python3 -c "
import json,sys
rows = {r['id']: r['state'] for r in json.load(sys.stdin)['jobs']}
print(rows.get($first, '?'))" 2>/dev/null || echo '?')
  t_assert_eq t_a_dirty_tree_is_never_superseded "$state" "waiting"
  XCQ_HOME="$home" "$XCQ" cancel "$block" "$first" "$second" >/dev/null || true
  t_stop_daemon "$d"; rm -rf "$home"
}

# --- reconciliation, and surviving a dead daemon ----------------------------
#
# The properties that make the daemon safe to kill. A running job's wrapper
# is its own session leader (`start_new_session=True` in
# daemon.spawn_submitted), so it outlives a killed daemon and still writes
# its own outcome. A wrapper that itself dies is reconciled to `lost`, and
# its lock is already gone by then — flock releases on death, not on
# anything reconcile does. And a `run` client that dies while queued must
# not leave its row parked forever: nobody is left to ever claim it, so
# `reconcile` retires it to `lost` rather than leaving it for `sched.grants`
# to keep re-offering a turn nobody will take.

t_a_running_job_survives_the_daemon_dying() {
  home=$(t_new_home)
  d=$(t_daemon "$home") || true
  id=$(XCQ_HOME="$home" "$XCQ" submit --shared -- /bin/sh -c 'sleep 2; exit 6') || true
  t_await_state "$home" "$id" running >/dev/null
  # t_reap, not wait: t_daemon backgrounds the real daemon inside a $(...)
  # command substitution, a subshell, so it is never a direct child of
  # *this* shell — `wait "$d"` here is a documented silent no-op (see
  # t_stop_daemon's own comment above), and without t_reap the "no daemon
  # at all" premise below would be unverified.
  kill -9 "$d" 2>/dev/null || true; t_reap "$d" >/dev/null 2>&1 || true
  # No daemon is running now. The wrapper must still finish and record itself.
  # --all: a bare `status --json` filters to waiting/granted/running, so
  # once this job finishes it drops out of that view entirely and this
  # loop would poll an empty jobs list forever — see t_await_state's own
  # docstring, which names this exact trap.
  n=0; state='?'
  while [ $n -lt 100 ]; do
    state=$(XCQ_HOME="$home" "$XCQ" status --all --json 2>/dev/null | /usr/bin/python3 -c "
import json,sys
print(next(iter([r['state'] for r in json.load(sys.stdin)['jobs']]), '?'))" 2>/dev/null || echo '?')
    [ "$state" = "done" ] && break
    n=$((n + 1)); sleep 0.1
  done
  t_assert_eq t_a_running_job_survives_the_daemon_dying "$state" "done"
  code=$(XCQ_HOME="$home" "$XCQ" status --all --json 2>/dev/null | /usr/bin/python3 -c "
import json,sys; print(json.load(sys.stdin)['jobs'][0]['exit_code'])" 2>/dev/null || echo '?')
  t_assert_eq t_a_running_job_survives_the_daemon_dying_code "$code" "6"
  rm -rf "$home"
}

t_a_killed_wrapper_is_reconciled_as_lost() {
  home=$(t_new_home)
  d=$(t_daemon "$home") || true
  id=$(XCQ_HOME="$home" "$XCQ" submit --shared -- /bin/sleep 30) || true
  t_await_state "$home" "$id" running >/dev/null
  wpid=$(XCQ_HOME="$home" "$XCQ" status --json 2>/dev/null | /usr/bin/python3 -c "
import json,sys; print(json.load(sys.stdin)['jobs'][0]['wrapper_pid'])" 2>/dev/null || echo '?')
  kill -9 "$wpid" 2>/dev/null || true
  got=$(t_await_state "$home" "$id" lost)
  t_assert_eq t_a_killed_wrapper_is_reconciled_as_lost "$got" "yes"
  t_assert_eq t_a_killed_wrapper_releases_the_lock \
    "$(XCQ_HOME="$home" "$XCQ" status 2>/dev/null | /usr/bin/sed -n '1p' || echo '?')" "machine: free"
  t_stop_daemon "$d"; rm -rf "$home"
}

# `daemon.dead_turn_reason`'s (pid, started) identity check against a
# real process table -- the one thing no fabricated snapshot can prove,
# because it is about `ps` and the kernel, not about this project's own code.
# Claims a turn for a pid that is genuinely alive (this very shell's own
# python3 subprocess) but under a `wrapper_started` that is NOT that
# process's real start time -- the same shape a recycled pid produces.
# A bare liveness probe would call this alive forever, because
# `os.kill(pid, 0)` (`locks.alive`) does not check identity at all, only
# "does a signal reach this pid".
t_a_recycled_wrapper_pid_does_not_keep_a_turn_alive() {
  home=$(t_new_home)
  out=$(XCQ_HOME="$home" /usr/bin/python3 -c "
import sys, os
sys.path.insert(0, '$PWD')
from xcqlib import db, daemon, procs
conn = db.connect()
job = db.enqueue(conn, mode='exclusive', kind='submit', argv=['/usr/bin/true'],
                 cwd='/tmp', label='t')
db.grant(conn, job)
db.claim(conn, job, os.getpid(), 'A START TIME THAT IS NOT OURS')
row = db.get(conn, job)
print(daemon.dead_turn_reason(row, procs.snapshot()) is not None)
" 2>/dev/null || echo '?')
  t_assert_eq t_a_recycled_wrapper_pid_does_not_keep_a_turn_alive "$out" "True"
  rm -rf "$home"
}

# The end-to-end shape: a real daemon, a real spawned wrapper, a real
# `kill -9`, reconciled through a live `tick()` rather than a fabricated
# table -- proves `reconcile` actually wires `dead_turn_reason` and
# `db.retire_dead` together, not just that the two functions are each
# correct in isolation.
t_a_killed_wrappers_turn_is_retired_and_the_lock_is_free() {
  home=$(t_new_home)
  d=$(t_daemon "$home") || true
  id=$(env XCQ_HOME="$home" "$XCQ" submit --exclusive -- /bin/sleep 30 \
        2>/dev/null || echo '?')
  t_await_state "$home" "$id" running >/dev/null
  pid=$(env XCQ_HOME="$home" "$XCQ" status --all --json 2>/dev/null \
        | /usr/bin/python3 -c "
import json, sys
print([j['wrapper_pid'] for j in json.load(sys.stdin)['jobs']
       if j['id'] == $id][0])" 2>/dev/null || echo '?')
  kill -9 "$pid" 2>/dev/null || true
  verdict=$(t_await_state "$home" "$id" lost)
  t_assert_eq t_a_killed_wrappers_turn_is_retired "$verdict" "yes"
  probe=$(env XCQ_HOME="$home" "$XCQ" status 2>/dev/null | /usr/bin/sed -n '1p' \
          || echo '?')
  t_assert_contains t_a_killed_wrappers_turn_frees_the_lock "$probe" "free"
  t_stop_daemon "$d"
  rm -rf "$home"
}

t_a_dead_client_does_not_park_the_queue() {
  home=$(t_new_home)
  d=$(t_daemon "$home") || true
  # A `run` client that dies while queued behind an exclusive job. The
  # victim itself must be --exclusive: `sched.grants`
  # grants every eligible *shared* waiting job in one batch, so a
  # permanently-parked *shared* phantom never blocks a different shared job
  # from being granted alongside it — a dead client can only actually park
  # the queue via rule 3's writer preference, which a waiting *exclusive*
  # job invokes and a shared one does not.
  block=$(XCQ_HOME="$home" "$XCQ" submit --exclusive -- /bin/sleep 2) || true
  t_await_state "$home" "$block" running >/dev/null
  XCQ_HOME="$home" "$XCQ" run --exclusive -- /bin/sleep 30 >/dev/null 2>&1 &
  victim=$!
  sleep 0.4
  kill -9 "$victim" 2>/dev/null || true
  # The victim's own job id — the only kind=run, mode=exclusive row this
  # test ever creates.
  n=0; vid='?'
  while [ $n -lt 100 ]; do
    vid=$(XCQ_HOME="$home" "$XCQ" status --all --json 2>/dev/null | /usr/bin/python3 -c "
import json,sys
rows = json.load(sys.stdin)['jobs']
print(next((r['id'] for r in rows if r['kind'] == 'run' and r['mode'] == 'exclusive'), '?'))" 2>/dev/null || echo '?')
    [ "$vid" != "?" ] && break
    n=$((n + 1)); sleep 0.05
  done
  # Once the exclusive job ends, a fresh job must still get through, and
  # the dead client's own row must be reconciled to
  # `lost` — not merely "the queue moved", which this test could report
  # green even with `reconcile` gutted entirely, since a batch-granted
  # shared job doesn't need the victim's row to change state at all.
  # /usr/bin/true, not /bin/true: the latter does not exist on macOS.
  rc=$(t_status_of env XCQ_HOME="$home" "$XCQ" run --shared --wait-timeout 10 -- /usr/bin/true)
  t_assert_eq t_a_dead_client_does_not_park_the_queue "$rc" "0"
  got=$(t_await_state "$home" "$vid" lost)
  t_assert_eq t_a_dead_client_is_reconciled_to_lost "$got" "yes"
  t_stop_daemon "$d"; rm -rf "$home"
}

# --- prune -------------------------------------------------------------

# `prune` is the only command that deletes rows and
# unlinks files, so an argv it doesn't recognise must be rejected (exit 64)
# rather than silently pruning on the 7-day default — the error runs in the
# destructive direction for every other command. No daemon needed: usage
# validation happens before `cmd_prune` ever connects to the database.
t_prune_rejects_unknown_options() {
  home=$(t_new_home)
  st=$(t_status_of env XCQ_HOME="$home" "$XCQ" prune --dyas 90)
  t_assert_eq t_prune_rejects_unknown_options "$st" "64"
  rm -rf "$home"
}

t_prune_rejects_a_stray_positional() {
  home=$(t_new_home)
  st=$(t_status_of env XCQ_HOME="$home" "$XCQ" prune 90)
  t_assert_eq t_prune_rejects_a_stray_positional "$st" "64"
  rm -rf "$home"
}

# A negative (or non-finite) --days puts the
# cutoff in the future, pruning every terminal row and log on the machine,
# including one that finished a second ago.
t_prune_rejects_a_negative_days() {
  home=$(t_new_home)
  st=$(t_status_of env XCQ_HOME="$home" "$XCQ" prune --days -1)
  t_assert_eq t_prune_rejects_a_negative_days "$st" "64"
  rm -rf "$home"
}

t_prune_drops_old_history_only() {
  home=$(t_new_home)
  d=$(t_daemon "$home") || true
  # /usr/bin/true, not /bin/true: the latter does not exist on macOS, so
  # the job would reach `done` only via locks.spawn's OSError fallback
  # (exit 127) — a job that never actually ran, standing in for one that did.
  id=$(XCQ_HOME="$home" "$XCQ" submit --shared -- /usr/bin/true) || true
  t_await_state "$home" "$id" done >/dev/null
  # Backdate it by 30 days, then prune.
  XCQ_HOME="$home" /usr/bin/python3 -c "
import sys, time; sys.path.insert(0, '$PWD')
from xcqlib import db
conn = db.connect()
conn.execute('UPDATE jobs SET ended_at=? WHERE id=?', (time.time() - 30*86400, $id))"
  live=$(XCQ_HOME="$home" "$XCQ" submit --shared -- /bin/sleep 5) || true
  out=$(XCQ_HOME="$home" "$XCQ" prune) || true
  # t_assert_eq, not t_assert_contains:
  # "1 job" is also a substring of "pruned 21 jobs".
  t_assert_eq t_prune_drops_old_history_only "$out" "pruned 1 job"
  rows=$(XCQ_HOME="$home" "$XCQ" status --all --json 2>/dev/null | /usr/bin/python3 -c "
import json,sys; print(len(json.load(sys.stdin)['jobs']))" 2>/dev/null || echo '?')
  t_assert_eq t_prune_keeps_the_live_job "$rows" "1"
  XCQ_HOME="$home" "$XCQ" cancel "$live" >/dev/null || true
  t_stop_daemon "$d"; rm -rf "$home"
}

t_a_zombie_is_not_alive() {
  # A zombie is still in `ps`, which is exactly what os.kill(pid, 0) cannot
  # see — and a wrapper that became one would wedge the queue forever.
  home=$(t_new_home)
  out=$(XCQ_HOME="$home" /usr/bin/python3 -c "
import os, sys, time
sys.path.insert(0, '$PWD')
from xcqlib import procs
pid = os.fork()
if pid == 0:
    os._exit(0)
time.sleep(0.3)                      # child is dead, never waited: a zombie
snap = procs.snapshot()
print(snap[pid].state, procs.alive(pid, snap[pid].started, snap))
os.waitpid(pid, 0)
" 2>/dev/null || echo '?')
  t_assert_contains t_a_zombie_is_not_alive "$out" "Z False"
  rm -rf "$home"
}

# --- strangers ---------------------------------------------------------------
#
# A real process whose argv genuinely matches, so the detector's own parsing
# is exercised end to end, not just the pure unit above it. Two traps here:
#
#   - a copy of `sleep` invoked as `"$fake" test 30` DIES IMMEDIATELY: macOS's
#     sleep validates every positional argument as a time interval regardless
#     of position, so the literal token "test" makes it print "invalid time
#     interval: test" and exit 1 within milliseconds. A `ps` snap taken even
#     50ms later (this suite's own XCQ_POLL) already finds it gone, so the
#     test passed or failed on a pure timing race, never on the detector's
#     actual behaviour.
#   - backgrounding the fake from inside a helper invoked via `$(...)`
#     hangs the substitution: the
#     background job inherits that pipe's write end and holds it open, so
#     the substitution blocks until the whole background subtree exits --
#     exactly the trap `t_hold` and `t_daemon` already dodge by redirecting
#     explicitly.
#
# So: a plain script that carries the UI-shaped argv itself (its own
# filename, "xcodebuild"; "test" as the literal argument, matching a real
# `xcodebuild test ...` invocation's shape) and just sleeps, backgrounded
# directly in each test body with its streams redirected away from any
# capture -- no intervening function/command-substitution to hang on.

# --- reaping the turn's own descendants --------------------------------------

# `locks.spawn` kills the job's PROCESS GROUP, TERM then KILL, on every exit
# path -- t_lingering_grandchild_is_reaped (above) pins that.
# What a process-group kill structurally cannot reach is a child that called
# `setsid` and left the group. This is that child.
#
# The construction is deliberate in two places, both of which were measured
# rather than reasoned about:
#
#  1. The intermediate shell waits for the marker file before exiting. The
#     naive form `... & exit 0` races: the shell
#     exits immediately, `locks.spawn`'s killpg fires while the python child
#     is still in the job's process group and has not yet reached its
#     `os.setsid()` call, and the grandchild dies to the group kill. Built
#     that way the test passes -- for entirely the wrong reason, having
#     never constructed a setsid escapee at all (the marker file is never
#     even written).
#
#  2. It asserts on the grandchild being GONE, and the failure it guards
#     against is not hypothetical. Without `reap_turn`, the grandchild
#     survives the job's exit with `ppid 1` -- and that ppid is the whole
#     reason `reap_turn` cannot be ancestry-only:
#     children are reparented to pid 1 at their parent's `exit()`, so by the
#     time `run_claimed`'s `finally` runs, the escapee's chain no longer
#     reaches this wrapper. `ps eww` on it shows `XCQ_TURN=1`, which is
#     what does reach it.
t_a_setsid_grandchild_is_reaped_on_release() {
  home=$(t_new_home)
  d=$(t_daemon "$home") || true
  marker="$home/grandchild-alive"
  id=$(env XCQ_HOME="$home" "$XCQ" submit --shared -- \
        /bin/sh -c "/usr/bin/python3 -c \"
import os, time
os.setsid()
open('$marker', 'w').write(str(os.getpid()))
time.sleep(30)
\" & while [ ! -f '$marker' ]; do sleep 0.05; done; exit 0" 2>/dev/null \
        || echo '?')
  t_await_state "$home" "$id" done >/dev/null
  # The job has exited. Its setsid'd grandchild left the process group, so
  # locks.spawn's killpg never reached it.
  gpid=$(cat "$marker" 2>/dev/null || echo '')
  if [ -n "$gpid" ]; then
    echo "$gpid" >> "$XCQ_TEST_STRANGERS"
  fi
  # The reaper TERMs and only then KILLs after a grace, and the wrapper
  # writes its outcome row after signalling -- so "done" does not mean the
  # signal has been delivered and reaped yet. Poll rather than sampling
  # once: a bare `kill -0` here is a race that would report a flake as a
  # failure.
  alive=yes
  if [ -z "$gpid" ]; then
    alive=no-pid
  else
    i=0
    while [ $i -lt 100 ]; do
      if kill -0 "$gpid" 2>/dev/null; then
        i=$((i + 1)); sleep 0.05
      else
        alive=no; break
      fi
    done
  fi
  t_assert_eq t_a_setsid_grandchild_is_reaped_on_release "$alive" "no"
  [ -n "$gpid" ] && kill -9 "$gpid" 2>/dev/null || true
  t_stop_daemon "$d"
  rm -rf "$home"
}

t_an_exclusive_job_waits_for_a_stranger() {
  home=$(t_new_home)
  d=$(t_daemon "$home") || true
  fake="$home/xcodebuild"
  # 8s, not 30: long enough for --wait-timeout 2 below (and for a slow CI
  # box), short enough that any stranger this suite fails to reap for
  # whatever reason self-expires quickly rather than sitting on the
  # exclusive slot for half a minute.
  printf '#!/bin/sh\nsleep 8\n' > "$fake"
  chmod +x "$fake"
  "$fake" test >/dev/null 2>&1 &
  stranger=$!
  # Registered the instant the pid exists, before anything else: a Ctrl-C
  # landing here is exactly the case XCQ_TEST_STRANGERS exists for.
  echo "$stranger" >> "$XCQ_TEST_STRANGERS"
  # The script's `sleep 8` is its own child, not exec'd in its place, and it
  # is not the process-group leader (measured: its pgid is this suite's own,
  # not its own pid) -- so `kill "$stranger"` alone kills the wrapper but
  # orphans the sleep underneath it. Captured now, while it is still a child
  # of a pid we know, so cleanup can reap it too: not UI-shaped once
  # orphaned (its own command is just "sleep 8", no "xcodebuild" in it) so
  # it cannot itself become a later test's stranger, but a leak is a leak.
  # A short poll, not a bare capture: immediately after backgrounding, the
  # wrapper has not always forked its own `sleep` child yet, and an empty
  # capture here is the same as never having found it -- cleanup would then
  # kill only the wrapper and still orphan the child (measured: a bare
  # capture with no delay found nothing at all).
  child=""
  i=0
  while [ -z "$child" ] && [ $i -lt 20 ]; do
    child=$(pgrep -P "$stranger" 2>/dev/null | head -1) || true
    i=$((i + 1))
    [ -z "$child" ] && /bin/sleep 0.05
  done
  [ -n "${child:-}" ] && echo "$child" >> "$XCQ_TEST_STRANGERS"
  rc=$(t_status_of env XCQ_HOME="$home" "$XCQ" run --exclusive \
        --wait-timeout 2 -- /usr/bin/true)
  t_assert_eq t_an_exclusive_job_waits_for_a_stranger "$rc" "75"
  kill "$stranger" 2>/dev/null || true
  [ -n "${child:-}" ] && kill "$child" 2>/dev/null || true
  t_reap "$stranger" >/dev/null 2>&1 || true
  [ -n "${child:-}" ] && { t_reap "$child" >/dev/null 2>&1 || true; } || true
  t_stop_daemon "$d"
  rm -rf "$home"
}

# A waiting exclusive client must say more than "queued as #N (M waiting)" /
# "gave up waiting for a turn" when a stranger, not a tracked xcq turn, holds
# the exclusive slot. `t_an_exclusive_job_waits_for_a_stranger` a few lines
# up proves the *wait itself* (exit 75) but asserts nothing about what is
# printed while it happens. The fake stranger must be a script that actually
# stays alive (`"$fake" test 20 &` with `fake` a copy of `/bin/sleep` would
# race its invalid-interval usage error, exiting in ~3ms with no stranger
# ever holding anything), so this uses the same shape as above: a script
# named `xcodebuild`, run with a `test` argv token, backgrounded for 8s.
t_a_waiting_exclusive_job_names_the_stranger() {
  home=$(t_new_home)
  d=$(t_daemon "$home") || true
  fake="$home/xcodebuild"
  printf '#!/bin/sh\nsleep 8\n' > "$fake"
  chmod +x "$fake"
  "$fake" test >/dev/null 2>&1 &
  stranger=$!
  echo "$stranger" >> "$XCQ_TEST_STRANGERS"
  # Same "wait for the sleep grandchild to exist" poll as the test above,
  # and the same reason: cleanup below must reap it too, not just the
  # wrapper, or it leaks (harmlessly, since "sleep 8" alone is never
  # UI-shaped -- but a leak is a leak).
  child=""
  i=0
  while [ -z "$child" ] && [ $i -lt 20 ]; do
    child=$(pgrep -P "$stranger" 2>/dev/null | head -1) || true
    i=$((i + 1))
    [ -z "$child" ] && /bin/sleep 0.05
  done
  [ -n "${child:-}" ] && echo "$child" >> "$XCQ_TEST_STRANGERS"
  err=$(mktemp "${TMPDIR:-/tmp}/xcq-stderr.XXXXXX")
  # Not `t_status_of`: it discards both streams, and the whole point of
  # this test is what landed on stderr. Not `rc=$(cmd; echo $?)` either --
  # that runs `cmd` as a non-final statement of a subshell under `set -eu`,
  # and a `cmd` that exits 75 (as this one always does here) trips the
  # subshell's own `-e` before `echo $?` ever runs, which aborts the whole
  # suite with exactly that status. An `if`/`else` is the one construct
  # `-e` does not apply to its tested command, which is the same reason
  # `t_status_of` above is written the way it is.
  if XCQ_HOME="$home" "$XCQ" run --exclusive --wait-timeout 2 \
        -- /usr/bin/true >/dev/null 2>"$err"; then
    rc=0
  else
    rc=$?
  fi
  t_assert_eq t_a_waiting_exclusive_job_names_the_stranger "$rc" "75"
  out=$(cat "$err" 2>/dev/null) || out=""
  # Another project's xcodebuild can start while this runs (the startup
  # guard only sees what was already there), and then the line is the plural
  # "strangers hold it: ", with ours somewhere in the list. Either way ours
  # must be named by pid.
  case $out in
    *"strangers hold it: "*)
      t_assert_contains t_a_waiting_exclusive_job_names_the_stranger "$out" \
        " $stranger " ;;
    *)
      t_assert_contains t_a_waiting_exclusive_job_names_the_stranger "$out" \
        "a stranger holds it: $stranger " ;;
  esac
  t_assert_contains t_a_waiting_exclusive_job_names_the_stranger "$out" \
    "xcodebuild test"
  rm -f "$err"
  kill "$stranger" 2>/dev/null || true
  [ -n "${child:-}" ] && kill "$child" 2>/dev/null || true
  t_reap "$stranger" >/dev/null 2>&1 || true
  [ -n "${child:-}" ] && { t_reap "$child" >/dev/null 2>&1 || true; } || true
  t_stop_daemon "$d"
  rm -rf "$home"
}

t_a_shared_job_ignores_a_stranger() {
  home=$(t_new_home)
  d=$(t_daemon "$home") || true
  fake="$home/xcodebuild"
  printf '#!/bin/sh\nsleep 8\n' > "$fake"
  chmod +x "$fake"
  "$fake" test >/dev/null 2>&1 &
  stranger=$!
  echo "$stranger" >> "$XCQ_TEST_STRANGERS"
  # A short poll, not a bare capture: immediately after backgrounding, the
  # wrapper has not always forked its own `sleep` child yet, and an empty
  # capture here is the same as never having found it -- cleanup would then
  # kill only the wrapper and still orphan the child (measured: a bare
  # capture with no delay found nothing at all).
  child=""
  i=0
  while [ -z "$child" ] && [ $i -lt 20 ]; do
    child=$(pgrep -P "$stranger" 2>/dev/null | head -1) || true
    i=$((i + 1))
    [ -z "$child" ] && /bin/sleep 0.05
  done
  [ -n "${child:-}" ] && echo "$child" >> "$XCQ_TEST_STRANGERS"
  rc=$(t_status_of env XCQ_HOME="$home" "$XCQ" run --shared \
        --wait-timeout 5 -- /usr/bin/true)
  t_assert_eq t_a_shared_job_ignores_a_stranger "$rc" "0"
  kill "$stranger" 2>/dev/null || true
  [ -n "${child:-}" ] && kill "$child" 2>/dev/null || true
  t_reap "$stranger" >/dev/null 2>&1 || true
  [ -n "${child:-}" ] && { t_reap "$child" >/dev/null 2>&1 || true; } || true
  t_stop_daemon "$d"
  rm -rf "$home"
}

# --- run --------------------------------------------------------------------
#
# A loop rather than bare calls, so that every test is followed by
# xcq_test_reap_daemons without each test body having to do it — the tests
# that run `xcq run` each leak a shim daemon otherwise. See
# xcq_test_reap_daemons for why that matters.
# `set -e` applies as usual: a test that exits non-zero still aborts the
# suite, and the EXIT trap still reports it.

# Ctrl-C while a granted run waits on a lock the daemon
# cannot see. The daemon grants the turn, the foreign flock holder blocks the
# acquire, and SIGINT lands in run_claimed's wait -- which must end the run
# cleanly (exit 130, row `cancelled`), not raise KeyboardInterrupt (a
# traceback, killed by the re-raised signal) and leave the row `running`. The client is started from Python, not a `&`: a
# non-interactive sh starts background jobs with SIGINT ignored, and Python
# only installs its KeyboardInterrupt handler when it is not, so a `&` plus
# `kill -INT` here would test nothing. Every command expected to fail is
# guarded; the driver prints the client's exit status.
t_ctrl_c_during_the_acquire_wait_is_130() {
  home=$(t_new_home)
  d=$(t_daemon "$home") || true
  XCQ_HOME="$home" /usr/bin/python3 -c "
import sys, os, fcntl, time
sys.path.insert(0, '$PWD')
from xcqlib import locks
fd = os.open(locks.lock_path('machine'), os.O_RDWR | os.O_CREAT, 0o666)
fcntl.flock(fd, fcntl.LOCK_EX)
time.sleep(20)
" &
  foreign=$!
  n=0
  while [ $n -lt 100 ]; do
    XCQ_HOME="$home" "$XCQ" status | /usr/bin/grep -q 'machine: held' && break
    n=$((n + 1)); sleep 0.05
  done
  rc=$(XCQ_HOME="$home" XCQ_ACQUIRE_TIMEOUT=30 /usr/bin/python3 -c "
import json, signal, subprocess, sys, time
p = subprocess.Popen(
    ['$XCQ', 'run', '--exclusive', '--', 'sleep', '30'],
    stderr=open('$home/client.err', 'w'),
    preexec_fn=lambda: signal.signal(signal.SIGINT, signal.SIG_DFL))
# 'running' is the claim; the acquire wait follows it within milliseconds.
for _ in range(200):
    out = subprocess.run(['$XCQ', 'status', '--all', '--json'],
                         capture_output=True, text=True).stdout
    if any(r['state'] == 'running' for r in json.loads(out)['jobs']):
        break
    time.sleep(0.05)
time.sleep(0.5)
p.send_signal(signal.SIGINT)
try:
    rc = p.wait(timeout=10)
except subprocess.TimeoutExpired:
    p.kill(); rc = 'hung'
print(rc)
" 2>/dev/null || echo '?')
  err=$(cat "$home/client.err" 2>/dev/null || echo '')
  state=$(XCQ_HOME="$home" "$XCQ" status --all --json 2>/dev/null \
          | /usr/bin/python3 -c "
import json, sys
rows = json.load(sys.stdin)['jobs']
print(rows[-1]['state'] if rows else '?')
" 2>/dev/null || echo '?')
  reason=$(XCQ_HOME="$home" "$XCQ" status --all --json 2>/dev/null \
          | /usr/bin/python3 -c "
import json, sys
rows = json.load(sys.stdin)['jobs']
print(rows[-1]['reason'] if rows else '?')
" 2>/dev/null || echo '?')
  # A Python child killed by a signal reports -N; one that exited via
  # sys.exit(128+N) reports 128+N. Only the latter is the clean shape.
  t_assert_eq t_ctrl_c_during_the_acquire_wait_is_130 "$rc" "130"
  t_assert_not_contains t_ctrl_c_during_the_acquire_wait_no_traceback "$err" "Traceback"
  t_assert_eq t_ctrl_c_during_the_acquire_wait_state "$state" "cancelled"
  # A SIGINT before the claim also gives 130 and `cancelled`, from
  # `await_turn`'s handler. These two say it reached the lock wait and was
  # ended by the handler that covers it.
  t_assert_contains t_ctrl_c_during_the_acquire_wait_reached_it "$err" \
    "xcq: waiting for machine"
  t_assert_eq t_ctrl_c_during_the_acquire_wait_reason "$reason" \
    "interrupted before the job started"
  kill -TERM "$foreign" 2>/dev/null || true
  t_reap "$foreign" || true
  t_stop_daemon "$d"
  rm -rf "$home"
}

# A run the daemon ends at XCQ_MAX_RUN exits 143 like any
# SIGTERM, so the caller must be told why. XCQ_MAX_RUN is exported only
# around the daemon's start, which is where the ceiling is read; the daemon
# is the shell's child and keeps the value after the unset. Every command
# expected to fail is guarded.
t_the_ceiling_names_itself_to_the_caller() {
  home=$(t_new_home)
  XCQ_MAX_RUN=2
  export XCQ_MAX_RUN
  d=$(t_daemon "$home") || true
  unset XCQ_MAX_RUN
  t0=$(date +%s)
  rc=0
  XCQ_HOME="$home" "$XCQ" run --shared -- sleep 30 2>"$home/client.err" \
    >/dev/null || rc=$?
  elapsed=$(( $(date +%s) - t0 ))
  err=$(cat "$home/client.err" 2>/dev/null || echo '')
  t_assert_eq t_the_ceiling_names_itself_exit "$rc" "143"
  t_assert_contains t_the_ceiling_names_itself_reason "$err" \
    "ended: exceeded the 2s run ceiling"
  fast=no
  [ "$elapsed" -lt 40 ] && fast=yes
  t_assert_eq t_the_ceiling_names_itself_fast "$fast" "yes"
  t_stop_daemon "$d"
  rm -rf "$home"
}

# `./xcq-test.sh t_name ...` runs only the named shell tests and skips the
# Python suite; with no arguments everything runs. A name that is not a
# defined t_* function is refused before anything runs.
t_filtered=$#
if [ "$t_filtered" -gt 0 ]; then
  for t in "$@"; do
    case $t in
      t_*) ;;
      *) printf 'xcq-test.sh: not a test name: %s\n' "$t" >&2
         t_summary_printed=1; exit 64 ;;
    esac
    if ! command -v "$t" >/dev/null 2>&1; then
      printf 'xcq-test.sh: no such test: %s\n' "$t" >&2
      t_summary_printed=1; exit 64
    fi
  done
else
  set -- \
  t_usage_requires_a_mode \
  t_usage_rejects_both_modes \
  t_usage_requires_a_command \
  t_passes_through_exit_code \
  t_passes_through_success \
  t_passes_arguments_verbatim \
  t_exclusive_excludes_exclusive \
  t_exclusive_excludes_shared \
  t_shared_excludes_exclusive \
  t_shared_admits_shared \
  t_lock_is_released_on_normal_exit \
  t_kill_releases_the_lock \
  t_sigterm_kills_the_child \
  t_lingering_grandchild_is_reaped \
  t_same_dd_is_exclusive_even_when_shared \
  t_different_dd_runs_concurrently \
  t_dd_paths_are_normalised \
  t_exclusive_nests_inside_exclusive \
  t_shared_nests_inside_shared \
  t_shared_nests_inside_exclusive \
  t_dd_nests_inside_itself \
  t_exclusive_inside_shared_is_refused \
  t_a_lock_in_another_root_covers_nothing \
  t_status_reports_free \
  t_status_reports_the_holder \
  t_status_ignores_dead_holders \
  t_daemon_reports_itself_running \
  t_a_second_daemon_declines_to_start \
  t_reconcile_reaps_a_waiting_job_whose_client_vanished \
  t_run_waits_for_its_turn_behind_an_exclusive \
  t_run_still_passes_through_its_exit_code \
  t_run_records_a_row \
  t_a_run_carries_its_turn_id_in_the_environment \
  t_run_refuses_without_a_daemon \
  t_a_client_starts_the_daemon_itself \
  t_run_exits_when_the_daemon_dies_mid_wait_instead_of_hanging \
  t_a_covered_nesting_never_enters_the_queue \
  t_wait_timeout_zero_still_grants_an_idle_machine \
  t_wait_timeout_zero_still_refuses_a_busy_machine \
  t_a_waiting_exclusive_blocks_a_new_shared_end_to_end \
  t_run_gives_up_on_a_foreign_holder_within_its_acquire_budget \
  t_submit_runs_the_job_detached \
  t_submit_records_the_exit_code \
  t_a_submitted_job_takes_the_lock \
  t_a_submitted_job_gets_the_submitters_environment \
  t_a_submitted_job_holds_no_inherited_locks \
  t_a_submitted_job_drops_a_foreign_lock_root_from_xcq_held \
  t_submit_rejects_no_caffeinate \
  t_a_submitted_job_gives_up_on_a_foreign_holder_within_its_acquire_budget \
  t_a_submitted_job_survives_the_daemons_death \
  t_wait_returns_the_jobs_exit_code \
  t_wait_on_a_cancelled_job_is_75 \
  t_cancel_kills_a_running_job \
  t_cancel_signal_reaches_a_running_submitted_job \
  t_cancel_kills_a_running_run_kind_job \
  t_cancel_force_refuses_a_live_run \
  t_log_prints_the_jobs_output \
  t_log_for_an_unknown_job_is_64 \
  t_log_before_any_output_is_75 \
  t_submit_supersedes_an_identical_queued_job \
  t_a_dirty_tree_is_never_superseded \
  t_a_running_job_survives_the_daemon_dying \
  t_a_killed_wrapper_is_reconciled_as_lost \
  t_a_recycled_wrapper_pid_does_not_keep_a_turn_alive \
  t_a_killed_wrappers_turn_is_retired_and_the_lock_is_free \
  t_a_dead_client_does_not_park_the_queue \
  t_prune_rejects_unknown_options \
  t_prune_rejects_a_stray_positional \
  t_prune_rejects_a_negative_days \
  t_prune_drops_old_history_only \
  t_a_zombie_is_not_alive \
  t_an_exclusive_job_waits_for_a_stranger \
  t_a_waiting_exclusive_job_names_the_stranger \
  t_a_shared_job_ignores_a_stranger \
  t_a_setsid_grandchild_is_reaped_on_release \
  t_ctrl_c_during_the_acquire_wait_is_130 \
  t_the_ceiling_names_itself_to_the_caller
fi

for t in "$@"; do
  "$t"
  xcq_test_reap_daemons
  xcq_test_reap_strangers
done

# The pure units live in a Python suite; run it here so `./xcq-test.sh` stays
# the one command that runs everything.
if [ "$t_filtered" -gt 0 ]; then
  :
elif ./xcqlib-test.py >/tmp/xcq-unit.$$ 2>&1; then
  t_pass=$((t_pass + 1))
else
  t_fail=$((t_fail + 1))
  printf 'FAIL xcqlib-test.py\n' >&2
  cat /tmp/xcq-unit.$$ >&2
fi
rm -f /tmp/xcq-unit.$$

# t_summary_printed BEFORE the printf, not after: if the printf itself is
# what fails (a closed stdout, a full disk), the EXIT trap must not then
# print a second, contradictory summary.
t_summary_printed=1
printf '\n%s passed, %s failed\n' "$t_pass" "$t_fail"
[ "$t_fail" -eq 0 ]
