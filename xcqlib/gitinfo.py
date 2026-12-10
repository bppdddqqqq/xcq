"""What tree a job is about, so a superseded run can be dropped.

The identity of a gate run is (repo, branch, commit, command). Two submits
that agree on all four are the same question asked twice, and answering the
older one is twenty-five minutes spent on a result nobody wants.

A dirty worktree has no identity at all, which is why coalesce_key() returns
None for one: the commit is not the whole input, so two jobs at that commit
are not the same job. Coalescing them would drop a run whose uncommitted
changes were the entire point.
"""

import hashlib
import os
import subprocess

TIMEOUT = 10


def _git(cwd, *args):
    """One git command, or None. Never raises, never hangs.

    A git that is slow, absent, or sitting on a corrupt index must cost a
    submit its coalesce key, not its ability to run.
    """
    try:
        out = subprocess.run(
            ("/usr/bin/git", "-C", cwd) + args,
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            timeout=TIMEOUT,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if out.returncode != 0:
        return None
    return out.stdout.decode("utf-8", "replace").rstrip("\n")


def describe(cwd):
    """Describe the git tree at cwd.

    Returns a dict with four keys:
    - repo: realpath to git root, or None if not in a repo
    - branch: symbolic ref name (e.g. "main"), or None if not in a repo
    - commit_sha: 40-char commit SHA, or None if not in a repo or unborn branch
    - dirty: 0 if clean, 1 if dirty (modified files, untracked files, or git
      commands that fail or hang; "not knowing is not clean")

    A non-directory or non-git-repo gets the blank shape:
    {"repo": None, "branch": None, "commit_sha": None, "dirty": 0}
    """
    blank = {"repo": None, "branch": None, "commit_sha": None, "dirty": 0}
    if not os.path.isdir(cwd):
        return blank
    root = _git(cwd, "rev-parse", "--show-toplevel")
    if not root:
        return blank
    status = _git(cwd, "status", "--porcelain")
    return {
        "repo": os.path.realpath(root),
        "branch": _git(cwd, "rev-parse", "--abbrev-ref", "HEAD"),
        "commit_sha": _git(cwd, "rev-parse", "HEAD"),
        # None (the command failed) counts as dirty: not knowing is not clean.
        "dirty": 1 if status is None or status else 0,
    }


def coalesce_key(info, argv, mode=None, dd=None):
    """The default supersession key, or None to never coalesce.
 `mode` and `dd` join the key alongside repo/branch/commit/argv. Two
submissions of the identical command are not the same question if they differ
in lock mode, or in which --dd tree they run against — coalescing across --dd
would silently drop a queued run against a tree the caller explicitly asked
for, and a project that passes --dd per worktree and per gate step relies on
that. Omitted (None) is its own distinct value, same as an empty string, so
callers that never pass them get
    the plain repo/branch/commit/argv key.
    """
    if not info.get("repo") or not info.get("commit_sha") or info.get("dirty"):
        return None
    parts = [info["repo"], info.get("branch") or "", info["commit_sha"],
             mode or "", dd or ""]
    parts.extend(argv)
    return hashlib.sha1("\x00".join(parts).encode("utf-8")).hexdigest()
