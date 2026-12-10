#!/bin/sh
# Measures whether xcq's queue keeps serving a SUBMITTED job while the screen
# is locked, and while the lid is closed on AC power — the question
# docs/operations.md's *Unattended runs* section discusses. Read that first.
#
# This script does not lock the screen or close the lid itself — those are
# physical acts you perform while it runs and tells you what to do, when.
# Nothing here can do them from a non-interactive session, and the project's
# testing rules forbid trying (no Accessibility-API driving, no simulating
# physical input).
#
# SAFE TO RUN alongside the real installed queue:
#   - Everything below runs against a throwaway XCQ_HOME (a fresh mktemp -d)
#     and its OWN foreground `xcq daemon --foreground` process.
#   - It never reads or writes the real ~/.xcq.
#   - It makes no `launchctl` call: XCQ_KICKSTART is set to /usr/bin/true, so
#     when the throwaway daemon's heartbeat goes stale (exactly what a locked
#     screen or closed lid can cause) `xcq submit` does not kickstart the
#     installed xcq LaunchAgent. That agent is never touched.
#   - It runs no destructive command and deletes nothing outside its own
#     throwaway output directory.
#
# Usage:
#   ./scripts/measure-unattended.sh        (from a checkout of the repository)
#
# Bounded runtime: two phases (screen-locked, lid-closed-on-AC), each capped
# at a detect timeout + a fixed dwell + a revert timeout — roughly 10-15
# minutes by default even if you never touch the keyboard. Override with
# XCQ_MEASURE_DETECT_TIMEOUT / XCQ_MEASURE_DWELL / XCQ_MEASURE_REVERT_TIMEOUT
# (seconds) if you need more time to react to a prompt. Ctrl-C at any point
# is safe — the EXIT trap cancels the measurement's jobs, stops the throwaway
# daemon and says where the partial result was kept.
#
# Reading the result: see $OUTDIR/result.txt, named on exit. It states, per
# phase, whether the condition was detected, whether a job SUBMITTED DURING
# that phase reached `done`, whether the daemon kept reporting itself alive
# throughout, the exact ioreg key text observed for a locked screen, and one
# final line: "the queue kept serving" or "it did not". It also records the
# Mac's power source, sleep settings and external displays, with notes on what
# each one means for that final line.
set -eu
cd "$(dirname "$0")/.."
ROOT="$PWD"
XCQ="$ROOT/xcq"

DETECT_TIMEOUT="${XCQ_MEASURE_DETECT_TIMEOUT:-120}"
DWELL="${XCQ_MEASURE_DWELL:-30}"
REVERT_TIMEOUT="${XCQ_MEASURE_REVERT_TIMEOUT:-120}"
SAMPLE_INTERVAL=3

OUTDIR=$(mktemp -d "${TMPDIR:-/tmp}/xcq-unattended-measurement-XXXXXX")
XCQ_HOME_DIR="$OUTDIR/xcq-home"
# Replaces the `launchctl kickstart` a client runs when no daemon answers, so
# a stale heartbeat can never start the installed agent.
XCQ_KICKSTART=/usr/bin/true
export XCQ_KICKSTART
mkdir -p "$XCQ_HOME_DIR"
LOG="$OUTDIR/samples.log"
RESULT="$OUTDIR/result.txt"
PHASES="$OUTDIR/phases.txt"
: > "$LOG"
: > "$PHASES"

daemon_pid=""

cleanup() {
  st=$?
  # Cancel every unfinished job in the throwaway queue first: the heartbeat
  # job's wrapper does not stop with the daemon, and would otherwise run on,
  # holding its sleep assertion, for the rest of its 20 minutes.
  if [ -n "$daemon_pid" ]; then
    XCQ_HOME="$XCQ_HOME_DIR" "$XCQ" cancel --all >/dev/null 2>&1 || true
  fi
  if [ -n "$daemon_pid" ] && kill -0 "$daemon_pid" 2>/dev/null; then
    kill "$daemon_pid" 2>/dev/null || true
  fi
  printf '\nmeasurement ended (exit %s). Output kept at: %s\n' "$st" "$OUTDIR" >&2
  if [ -f "$RESULT" ]; then
    printf 'result: %s\n' "$RESULT" >&2
  fi
}
# INT and TERM exit, and the exit runs cleanup once: a handler that returned
# would resume the script into its next phase with the daemon already gone.
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

echo "xcq unattended measurement — $(date -u +%Y-%m-%dT%H:%M:%SZ)"
echo "throwaway output directory: $OUTDIR"
echo "this never touches the real ~/.xcq and never kickstarts the installed agent."
echo

# --- helpers -----------------------------------------------------------

probe_value() {
  # kind: locked | lid  ->  prints True / False / None (xcqlib.session's own
  # answer) or ERROR if the probe itself raised.
  kind="$1"
  PYTHONPATH="$ROOT" /usr/bin/python3 -c "
from xcqlib import session
if '$kind' == 'locked':
    print(session.screen_locked())
else:
    print(session.lid_closed())
" 2>/dev/null || echo "ERROR"
}

raw_console_users() {
  /usr/sbin/ioreg -n Root -d1 2>/dev/null \
    | /usr/bin/grep -o 'IOConsoleUsers.*' | head -c 500 || true
}

xcq_status_json() {
  XCQ_HOME="$XCQ_HOME_DIR" "$XCQ" status --json --all 2>/dev/null || echo '{}'
}

daemon_field() {
  xcq_status_json | /usr/bin/python3 -c "
import json, sys
try:
    print(json.load(sys.stdin).get('daemon', '?'))
except Exception:
    print('parse-error')
" 2>/dev/null || echo "?"
}

job_state() {
  id="$1"
  xcq_status_json | /usr/bin/python3 -c "
import json, sys
target = '$id'
try:
    d = json.load(sys.stdin)
    found = 'not-found'
    for j in d.get('jobs', []):
        if str(j.get('id')) == target:
            found = j.get('state', '?')
            break
    print(found)
except Exception:
    print('parse-error')
" 2>/dev/null || echo "?"
}

submit_probe_job() {
  label="$1"
  out=$(XCQ_HOME="$XCQ_HOME_DIR" "$XCQ" submit --shared --label "$label" \
        -- /bin/date 2>>"$OUTDIR/submit.err") || out=""
  printf '%s' "$out"
}

heartbeat_lines() {
  XCQ_HOME="$XCQ_HOME_DIR" "$XCQ" log "$HEARTBEAT_ID" 2>/dev/null \
    | wc -l | tr -d ' ' || echo "0"
}

sample() {
  label="$1"
  ts=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  d=$(daemon_field)
  locked=$(probe_value locked)
  lid=$(probe_value lid)
  raw=$(raw_console_users)
  {
    printf '[%s] %-24s daemon=%-14s locked=%-6s lid=%-6s\n' \
      "$ts" "$label" "$d" "$locked" "$lid"
    printf '    raw: %s\n' "$raw"
  } >> "$LOG"
}

# wait_until KIND WANT TIMEOUT LABEL — polls probe_value(KIND) until it
# equals WANT, sampling every SAMPLE_INTERVAL and never exceeding TIMEOUT.
# Returns 0 if reached, 1 on timeout (never hangs; a skipped or missed
# physical step just makes this phase report "not detected").
wait_until() {
  kind="$1"; want="$2"; timeout="$3"; label="$4"
  elapsed=0
  while [ "$elapsed" -lt "$timeout" ]; do
    v=$(probe_value "$kind")
    sample "$label"
    if [ "$v" = "$want" ]; then
      return 0
    fi
    sleep "$SAMPLE_INTERVAL"
    elapsed=$((elapsed + SAMPLE_INTERVAL))
  done
  return 1
}

# --- start a throwaway daemon, never the real one -----------------------

XCQ_HOME="$XCQ_HOME_DIR" XCQ_POLL=0.3 "$XCQ" daemon --foreground \
  >>"$OUTDIR/daemon.out" 2>&1 &
daemon_pid=$!
sleep 1
if ! kill -0 "$daemon_pid" 2>/dev/null; then
  echo "error: the throwaway daemon did not start; see $OUTDIR/daemon.out" >&2
  exit 1
fi
printf 'throwaway daemon started: pid %s, XCQ_HOME=%s\n' "$daemon_pid" "$XCQ_HOME_DIR"

# A long-running job submitted once at the top, so its progress across both
# phases shows whether the daemon and the job's own wrapper kept making
# progress throughout — not just whether a snapshot query answers "running".
cat > "$OUTDIR/heartbeat.sh" <<'SH'
#!/bin/sh
i=0
while [ "$i" -lt 600 ]; do
  date +%s
  i=$((i + 1))
  sleep 2
done
SH
chmod +x "$OUTDIR/heartbeat.sh"
HEARTBEAT_ID=$(XCQ_HOME="$XCQ_HOME_DIR" "$XCQ" submit --shared --label heartbeat \
  -- "$OUTDIR/heartbeat.sh" 2>>"$OUTDIR/submit.err") || HEARTBEAT_ID=""
if [ -z "$HEARTBEAT_ID" ]; then
  echo "error: could not submit the heartbeat job; see $OUTDIR/submit.err" >&2
  exit 1
fi
printf 'heartbeat job submitted: #%s (runs up to 20 minutes, one line every 2s)\n' \
  "$HEARTBEAT_ID"

# --- the Mac's own context -----------------------------------------------
# Whether the Mac would have stayed awake without the jobs' own sleep
# assertion depends on its settings, so the result records them: a phase
# that passes on a Mac that never sleeps anyway says little about xcq.

# pm_setting SOURCE KEY: KEY's value under "SOURCE Power:" in
# `pmset -g custom` (SOURCE is AC or Battery), or "?" when not listed.
pm_setting() {
  pmset -g custom 2>/dev/null | awk -v src="$1 Power:" -v key="$2" '
    /^[A-Za-z].*Power:$/ { cur = $0; next }
    cur == src && $1 == key { print $2; found = 1; exit }
    END { if (!found) print "?" }'
}

power_source() {
  if pmset -g batt 2>/dev/null | /usr/bin/grep -q "AC Power"; then
    echo AC
  else
    echo battery
  fi
}

# Online displays that are not the built-in one, or "?" when
# system_profiler gives no answer.
external_displays() {
  system_profiler -json SPDisplaysDataType 2>/dev/null | /usr/bin/python3 -c '
import json, sys
try:
    data = json.load(sys.stdin)
except ValueError:
    print("?")
    sys.exit(0)
n = 0
for gpu in data.get("SPDisplaysDataType", []):
    for d in gpu.get("spdisplays_ndrvs", []):
        if d.get("spdisplays_connection_type") == "spdisplays_internal":
            continue
        if d.get("spdisplays_online", "spdisplays_yes") != "spdisplays_yes":
            continue
        n += 1
print(n)' 2>/dev/null || echo "?"
}

start_power=$(power_source)
start_displays=$(external_displays)

echo
echo "--- baseline (screen unlocked, lid open) ---"
i=0
while [ "$i" -lt 3 ]; do
  sample "baseline"
  sleep "$SAMPLE_INTERVAL"
  i=$((i + 1))
done
baseline_hb=$(heartbeat_lines)
printf 'baseline heartbeat line count: %s\n' "$baseline_hb"

# --- one phase: lock/close, dwell, submit a fresh probe job, unlock/open ---

run_phase() {
  phase="$1"        # short name, used as a label prefix
  kind="$2"          # locked | lid
  do_prompt="$3"
  undo_prompt="$4"

  echo
  echo "=== Phase: $phase ==="
  echo "$do_prompt"
  printf '(waiting up to %ss for it to be detected)\n' "$DETECT_TIMEOUT"
  if wait_until "$kind" True "$DETECT_TIMEOUT" "$phase-waiting"; then
    detected=yes
    if [ "$kind" = locked ]; then
      # Captured right at the moment detection succeeded, not grepped back
      # out of the whole log afterward — a mis-timed grep could otherwise
      # attribute an unlocked sample to "the observed locked key spelling".
      raw_console_users > "$OUTDIR/locked-key-observed.txt" || true
    fi
  else
    detected=no
    echo "not detected within ${DETECT_TIMEOUT}s — continuing, this phase is incomplete" >&2
  fi

  hb_before=$(heartbeat_lines)
  probe_id=$(submit_probe_job "$phase-probe")
  printf 'submitted a fresh probe job during this phase: #%s\n' "$probe_id"

  dwell_elapsed=0
  while [ "$dwell_elapsed" -lt "$DWELL" ]; do
    sample "$phase-dwell"
    sleep "$SAMPLE_INTERVAL"
    dwell_elapsed=$((dwell_elapsed + SAMPLE_INTERVAL))
  done

  probe_state=$(job_state "$probe_id")
  hb_after=$(heartbeat_lines)

  echo "$undo_prompt"
  printf '(waiting up to %ss for it to be detected)\n' "$REVERT_TIMEOUT"
  if wait_until "$kind" False "$REVERT_TIMEOUT" "$phase-reverting"; then
    reverted=yes
  else
    reverted=no
    echo "revert not detected within ${REVERT_TIMEOUT}s — continuing" >&2
  fi

  # Three outcomes, not two — "served"/"failed" say nothing about a phase
  # nobody actually put the machine into: if the condition was never
  # detected (the physical step was skipped, or timed out), this phase
  # measured nothing, and must not read as either a pass or a failure.
  if [ "$detected" != yes ]; then
    phase_verdict="not-measured"
  elif [ "$probe_state" = done ] && [ "$hb_after" -gt "$hb_before" ]; then
    phase_verdict="served"
  else
    phase_verdict="failed"
  fi

  {
    echo "## Phase: $phase"
    echo "- condition ($kind) detected within ${DETECT_TIMEOUT}s: $detected"
    echo "- fresh probe job #$probe_id, submitted while $kind, state after ${DWELL}s dwell: $probe_state"
    echo "- heartbeat job progress during phase: $hb_before -> $hb_after lines"
    echo "- condition reverted within ${REVERT_TIMEOUT}s: $reverted"
    echo "- phase verdict: $phase_verdict"
    echo
  } >> "$PHASES"
}

run_phase "screen-locked" locked \
  "LOCK THE SCREEN NOW (Ctrl-Cmd-Q) and leave it locked." \
  "UNLOCK THE SCREEN NOW."

lid_power=$(power_source)
lid_displays=$(external_displays)
if [ "$lid_power" != AC ]; then
  echo
  echo "warning: pmset -g batt does not report AC Power." >&2
  echo "         connect the charger before the lid phase — on battery," >&2
  echo "         caffeinate -s does not prevent system sleep, so a closed lid" >&2
  echo "         may put the Mac to sleep." >&2
fi

run_phase "lid-closed" lid \
  "CLOSE THE LID NOW, on AC power." \
  "OPEN THE LID NOW."

# --- write the result -------------------------------------------------

ac_sleep=$(pm_setting AC sleep)
batt_sleep=$(pm_setting Battery sleep)
ac_dsleep=$(pm_setting AC displaysleep)
batt_dsleep=$(pm_setting Battery displaysleep)
sleep_disabled=$(pmset -g 2>/dev/null | awk '$1 == "SleepDisabled" { print $2; f = 1 } END { if (!f) print 0 }')
if [ "$start_power" = AC ]; then
  locked_sleep=$ac_sleep
else
  locked_sleep=$batt_sleep
fi

total_samples=$(/usr/bin/grep -c '^\[' "$LOG" 2>/dev/null || echo 0)
bad_daemon=$(/usr/bin/grep '^\[' "$LOG" 2>/dev/null | /usr/bin/grep -v 'daemon=running' | wc -l | tr -d ' ')
locked_key=""
if [ -f "$OUTDIR/locked-key-observed.txt" ]; then
  locked_key=$(cat "$OUTDIR/locked-key-observed.txt")
fi

# Three outcomes, matching each phase's own — the one thing a hurried reader
# must not be able to mistake for another: a phase nobody actually put the
# machine into ("not measured") is not the same finding as one that was
# measured and failed, so the verdict line must word them differently.
# `grep -c PATTERN FILE || echo 0` double-prints on zero matches: `grep -c`
# already prints "0" to stdout even as it exits 1 (its "no lines selected"
# convention), and `||` then runs regardless, printing a second "0" — the
# captured value becomes the two-line "0\n0", and `[ "$x" -gt 0 ]` below
# then fails with "integer expression expected" on most runs. Piping into
# `wc -l` instead, like the sibling `bad_daemon` line above, avoids the
# whole trap: `wc -l` always exits 0 and prints one count, whatever grep's
# own exit status was.
failed_count=$(/usr/bin/grep '^- phase verdict: failed' "$PHASES" 2>/dev/null | wc -l | tr -d ' ')
served_count=$(/usr/bin/grep '^- phase verdict: served' "$PHASES" 2>/dev/null | wc -l | tr -d ' ')

if [ "$failed_count" -gt 0 ] || [ "$bad_daemon" -gt 0 ]; then
  overall="it did not"
elif [ "$served_count" -gt 0 ]; then
  overall="the queue kept serving"
else
  overall="not measured — no phase was ever detected (nobody performed the physical step, or it timed out); re-run and perform the lock/lid steps promptly when prompted"
fi

{
  echo "xcq unattended measurement — result"
  echo "run at: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "XCQ_HOME (throwaway): $XCQ_HOME_DIR"
  echo
  echo "baseline heartbeat line count: $baseline_hb"
  echo "daemon-status samples: $total_samples total, $bad_daemon NOT reporting \"running\""
  echo
  cat "$PHASES"
  echo "## Locked-screen key spelling observed"
  if [ -n "$locked_key" ]; then
    printf '%s\n' "$locked_key"
    echo "(compare against xcqlib/session.py's _LOCK pattern; if the observed"
    echo " key text does not match, that pattern needs a fix, not this result.)"
  else
    echo "not observed — the screen-locked phase never detected a lock, so"
    echo "no locked IOConsoleUsers sample was ever captured."
  fi
  echo
  echo "## Overall finding"
  echo "$overall"
  echo
  echo "## The Mac's context (read the finding against it)"
  echo "power source: $start_power at the start, $lid_power before the lid phase"
  echo "external displays: $start_displays at the start, $lid_displays before the lid phase"
  echo "idle sleep (minutes, 0 = never): AC $ac_sleep, battery $batt_sleep"
  echo "display sleep (minutes, 0 = never): AC $ac_dsleep, battery $batt_dsleep"
  echo "SleepDisabled: $sleep_disabled"
  echo
  echo "What this run does not show:"
  echo "- The jobs are plain shell commands, not UI tests: whether a UI test can"
  echo "  run while the screen is locked is not measured here."
  echo "- The heartbeat job holds a sleep assertion throughout, so the Mac is"
  echo "  never without one; there is no run without it to compare against."
  echo "- Each phase is short (a ${DWELL}-second dwell once the condition is"
  echo "  detected), shorter than most sleep timers, and the daemon runs from this"
  echo "  terminal, not as the installed service."
  if [ "$locked_sleep" = 0 ]; then
    echo "- Idle sleep is off on the power source the run started on, so the"
    echo "  screen-locked phase would likely have passed without xcq's assertion."
  fi
  if [ "$sleep_disabled" = 1 ]; then
    echo "- SleepDisabled is 1: the Mac does not sleep on lid close either, so"
    echo "  neither phase tests xcq's assertion."
  fi
  if [ "$lid_displays" != 0 ]; then
    echo "- An external display was attached (or the count is unknown) before the"
    echo "  lid phase: a closed lid with an external display, on AC power, can keep"
    echo "  the Mac awake without xcq's assertion, so the lid phase may say little"
    echo "  about xcq."
  fi
  if [ "$lid_power" != AC ]; then
    echo "- The lid phase ran on battery power, where caffeinate -s does not"
    echo "  prevent system sleep."
  fi
  echo
  echo "full sample log: $LOG"
} > "$RESULT"

echo
echo "=== done ==="
cat "$RESULT"
