"""Is anyone home: screen-lock and lid state, for unattended runs.

Read from ioreg rather than from CoreGraphics, because /usr/bin/python3 has
no PyObjC and this tool's only dependency is the system interpreter.

Both probes can answer None — "could not tell" — and a caller must never
treat that as a reason to hold a job. A diagnostic that stops the queue when
its own parsing breaks is worse than no diagnostic.

The queue has been measured once, briefly, on one Mac, with plain shell
commands as jobs: it kept serving with the screen locked and with the lid
closed on AC power, and that run's locked session reported
CGSSessionScreenIsLocked, which _LOCK matches. UI tests with the screen
locked, long unattended stretches and battery power have not been measured.
docs/operations.md, *Unattended runs*, says what that run does and does not
show, and how to repeat it with scripts/measure-unattended.sh.
"""

import re
import subprocess

TIMEOUT = 5

_SESSION_SPLIT = re.compile(r"\},\s*\{")
_ON_CONSOLE = re.compile(r'kCGSSessionOnConsoleKey"?\s*=\s*Yes')
_LOCK = re.compile(r'ScreenIsLocked(?:Key)?"?\s*=\s*(Yes|No)')


def _ioreg(*args):
    try:
        out = subprocess.run(("/usr/sbin/ioreg",) + args,
                             stdout=subprocess.PIPE,
                             stderr=subprocess.DEVNULL, timeout=TIMEOUT)
    except (OSError, subprocess.SubprocessError):
        return None
    if out.returncode != 0:
        return None
    return out.stdout.decode("utf-8", "replace")


def parse_screen_locked(text):
    """True, False, or None when there is no console session to read.

    Scoped to the session that owns the console: with fast user switching
    an IOConsoleUsers array holds several, and a switched-out session's
    lock state says nothing about the display in front of the machine.

    The lock key is matched by pattern rather than by one exact spelling,
    because Apple has published it both as CGSSessionScreenIsLocked and as
    kCGSSessionScreenIsLockedKey. That matters more than it looks: absence
    of the key means unlocked — which is what macOS reports with the
    screen unlocked — so a spelling the pattern failed to match would read
    as "unlocked" on no evidence at all, the one direction a caller cannot
    detect.
    """
    if text is None or "IOConsoleUsers" not in text:
        return None
    for line in text.splitlines():
        if "IOConsoleUsers" not in line:
            continue
        for chunk in _SESSION_SPLIT.split(line):
            if _ON_CONSOLE.search(chunk):
                found = _LOCK.search(chunk)
                return bool(found and found.group(1) == "Yes")
        return None
    return None


def parse_lid_closed(text):
    """True, False, or None on a Mac with no clamshell."""
    if not text:
        return None
    for line in text.splitlines():
        if "AppleClamshellState" in line:
            return line.rstrip().endswith("Yes")
    return None


def screen_locked():
    return parse_screen_locked(_ioreg("-n", "Root", "-d1"))


def lid_closed():
    return parse_lid_closed(_ioreg("-r", "-k", "AppleClamshellState", "-d", "4"))
