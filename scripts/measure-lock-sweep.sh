#!/bin/sh
# Stress test for the dd lock sweep: can a sweep running flat out ever
# let two processes hold one lock exclusively at the same time?
#
# For DURATION seconds (default 60), 8 holder processes loop
# `locks.acquire("dd-stress", exclusive)` and `locks.write_holder`, as
# `runner.run_claimed` does, hold the lock 1-5 ms, remove the holder record
# and close the lock, while one sweeper process loops
# `locks.sweep_unused(max_age=0, ...)`, so every lock file is a sweep
# candidate the moment nobody holds it. A holder that gets the lock creates
# `inside/<pid>`, lists `inside/`, and counts an overlap if any other pid is
# there, then removes its own entry before closing the lock. The count must
# be 0, and the script exits 1 if it is not or if any child failed.
#
# --without-inode-check runs the holders with `acquire` minus the two things the
# sweep relies on: no re-check after flock and no mtime bump. That is done
# only in this script's processes, by patching `locks._names_this_inode` to
# always say yes and `os.utime` to do nothing (the bump would otherwise
# raise on a path the sweep had just unlinked); the files on disk are not
# touched. That run shows whether this test can see the race at all.
# If it also reports 0, it cannot, and the deterministic unit test
# `test_a_swept_inode_is_never_held_beside_its_replacement` is the evidence.
#
# The holders poll with LOCK_NB every 1 ms rather than xcq's 0.2 s, set on
# `locks.POLL_SECONDS` inside this script only, so they spend their time
# contending rather than sleeping.
#
# Safe to run anywhere: XCQ_HOME is a fresh temporary directory (never
# ~/.xcq) that is removed afterwards, no daemon is started, and every
# process it starts is killed and reaped before it exits, including on
# SIGINT, SIGTERM or SIGHUP. The shell execs Python, so a signal sent to
# this script's pid reaches the process that does that cleanup.
#
# Usage: ./scripts/measure-lock-sweep.sh [--without-inode-check] [DURATION]
set -eu

XCQ_ROOT=$(cd "$(dirname "$0")/.." && pwd)
CHECK=on
if [ "${1:-}" = "--without-inode-check" ]; then
  CHECK=off
  shift
fi
DURATION="${1:-60}"

exec /usr/bin/python3 - "$XCQ_ROOT" "$CHECK" "$DURATION" <<'PY'
import os
import random
import shutil
import signal
import sys
import tempfile
import time
import traceback

root, check, duration = sys.argv[1], sys.argv[2], float(sys.argv[3])
home = tempfile.mkdtemp(prefix="xcq-lock-sweep.")
os.environ["XCQ_HOME"] = home
sys.path.insert(0, root)
from xcqlib import locks  # noqa: E402


def stop(signum, _frame):
    raise SystemExit(128 + signum)


for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
    signal.signal(sig, stop)

HOLDERS = 8
NAME = "dd-stress"
inside = os.path.join(home, "inside")
results = os.path.join(home, "results")
os.makedirs(inside)
os.makedirs(results)
end = time.time() + duration


def holder():
    locks.POLL_SECONDS = 0.001
    real_check = locks._names_this_inode
    retries = [0]

    def counting_check(fd, path):
        ok = real_check(fd, path)
        if not ok:
            retries[0] += 1
        return ok

    if check == "on":
        locks._names_this_inode = counting_check
    else:
        locks._names_this_inode = lambda fd, path: True
        os.utime = lambda *args, **kwargs: None
    sys.stderr = open(os.devnull, "w")   # acquire's "waiting for" lines
    me = os.path.join(inside, str(os.getpid()))
    iterations = overlaps = 0
    while time.time() < end:
        fd = locks.acquire(NAME, True, None, "stress")
        try:
            record = locks.write_holder(NAME, "exclusive", "stress", ["-"])
            open(me, "w").close()
            if len(os.listdir(inside)) > 1:
                overlaps += 1
            time.sleep(random.uniform(0.001, 0.005))
            os.unlink(me)
            locks._unlink(record)
        finally:
            os.close(fd)
        iterations += 1
    return "holder %d %d %d" % (iterations, overlaps, retries[0])


def sweeper():
    passes = removed = 0
    while time.time() < end:
        removed += len(locks.sweep_unused(max_age=0, limit=10))
        passes += 1
    return "sweeper %d %d" % (passes, removed)


children = []
parent = os.getpid()
try:
    for role in [holder] * HOLDERS + [sweeper]:
        pid = os.fork()
        if pid == 0:
            code = 1
            try:
                line = role()
                code = 0
            except BaseException:
                line = "failed " + traceback.format_exc()
            finally:
                with open(os.path.join(results, str(os.getpid())), "w") as f:
                    f.write(line + "\n")
                os._exit(code)
        children.append(pid)
    failed = 0
    for pid in list(children):
        _, status = os.waitpid(pid, 0)
        children.remove(pid)
        failed += status != 0

    iterations = overlaps = retries = passes = removed = 0
    shown = False
    for entry in os.listdir(results):
        with open(os.path.join(results, entry)) as f:
            text = f.read()
        if text.startswith("failed "):
            if not shown:
                sys.stderr.write("a child failed:\n%s" % text[len("failed "):])
                shown = True
            continue
        kind, *nums = text.split()
        nums = [int(n) for n in nums]
        if kind == "holder":
            iterations += nums[0]
            overlaps += nums[1]
            retries += nums[2]
        else:
            passes, removed = nums
    print("inode check:      %s" % check)
    print("duration:         %ds, %d holders, 1 sweeper" % (duration, HOLDERS))
    print("holder iterations: %d" % iterations)
    if check == "on":
        print("inode retries:    %d   (acquire found its file swept and"
              " reopened)" % retries)
    print("sweeper passes:   %d, lock files removed: %d" % (passes, removed))
    print("overlaps:         %d" % overlaps)
    print("children failed:  %d" % failed)
    code = 1 if failed or (check == "on" and overlaps) else 0
finally:
    if os.getpid() == parent:
        for pid in children:
            try:
                os.kill(pid, signal.SIGKILL)
            except OSError:
                pass
        for pid in children:
            try:
                os.waitpid(pid, 0)
            except OSError:
                pass
        shutil.rmtree(home, ignore_errors=True)
sys.exit(code)
PY
