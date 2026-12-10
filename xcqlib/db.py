"""The queue's storage.

SQLite because the queue has to survive a reboot, a daemon crash and a
`kill -9`, and because it is the only database /usr/bin/python3 already has.
WAL mode because the daemon and every client write this file concurrently:
without it a reader blocks a writer and a busy gate turns into a lock queue
of its own.

Every SQL statement in the project lives here. No other module in `xcqlib`
imports sqlite3 (the test suite's own fixtures do, to build fixtures this
module has no reason to build itself).
"""

import json
import os
import shutil
import sqlite3
import sys
import time

from . import locks

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
  id               INTEGER PRIMARY KEY AUTOINCREMENT,
  state            TEXT    NOT NULL,
  mode             TEXT    NOT NULL,
  kind             TEXT    NOT NULL,
  dd               TEXT,
  argv             TEXT    NOT NULL,
  cwd              TEXT    NOT NULL,
  label            TEXT    NOT NULL,
  held             TEXT    NOT NULL DEFAULT '{}',
  repo             TEXT,
  branch           TEXT,
  commit_sha       TEXT,
  dirty            INTEGER NOT NULL DEFAULT 0,
  coalesce_key     TEXT,
  client_pid       INTEGER,
  wrapper_pid      INTEGER,
  wrapper_started  TEXT,
  cancel_requested INTEGER NOT NULL DEFAULT 0,
  enqueued_at      REAL    NOT NULL,
  granted_at       REAL,
  started_at       REAL,
  ended_at         REAL,
  exit_code        INTEGER,
  reason           TEXT
);
CREATE INDEX IF NOT EXISTS jobs_by_state ON jobs(state);
CREATE INDEX IF NOT EXISTS jobs_by_key ON jobs(coalesce_key);
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
"""

# `db.py`'s tables are all `CREATE TABLE IF NOT EXISTS`, so a column added
# to `SCHEMA` never reaches an already-installed `queue.db` on its own. The
# daemon runs from the installed tree and its `queue.db` outlives upgrades,
# so an old daemon and a new `xcq` binary — or the reverse — can meet the
# same database at any moment. This constant, `connect`'s write-on-create
# below and the refusal right after it handle the "old code meets a database
# a newer version already wrote a higher version into" direction by
# refusing outright. `_migrate` (below `connect`) is what actually carries
# an older, existing database — schema_version 1's included — forward to
# what `SCHEMA` now describes; see its own docstring for why every step
# there has to be idempotent.
SCHEMA_VERSION = 2


class IncompatibleSchema(Exception):
    """queue.db's schema_version is newer than this checkout understands.

    Deliberately narrow: refuses only a *newer* database, never an older
    one. That is not a gap — `_migrate` (below `connect`) is what owns the
    older direction, carrying an old database forward in place, so an
    old database meeting new code is `_migrate`'s job, not this exception's.
    See SCHEMA_VERSION's own comment for why the *newer* direction is the
    one worth catching early instead.
    """


TERMINAL = ("done", "cancelled", "lost")

# Every state a row can be in, for the one caller that wants all of them
# (`cli.cmd_status --all`). `staged` belongs here and nowhere else: it is
# deliberately invisible to `sched.grants`, to `--all` cancel/wait, and to
# the daemon's own `by_state` calls — see `enqueue`'s `staged` and
# `publish` below.
STATES = TERMINAL + ("staged", "waiting", "granted", "running")


def path():
    return os.path.join(locks.home(), "queue.db")


BUSY_TIMEOUT_MS = 10000
CONNECT_TIMEOUT = 10.0


def _enter_wal(conn, deadline):
    """Switch this database to WAL, retrying while someone else has it locked.

    The one statement in this module the busy timeout does not cover.
    Converting a rollback-journal database to WAL needs exclusive access,
    and when another connection is holding a write lock — which is exactly
    what a *second* process doing this same conversion holds — SQLite
    answers SQLITE_BUSY without ever invoking the busy handler. Measured
    typically 0.000s: that refusal comes back at once, against ~0.67s of
    patient waiting for a conflict the busy handler *does* cover (a plain
    reader). So
    a retry is the only thing that works. Over 15 trials per row, on a
    brand-new `$XCQ_HOME` with N processes connecting at once:

        busy_timeout set after (the old shape)  2 procs: 12 failed / 30
        busy_timeout set first                  2 procs: 13 failed / 30
        this retry                          2, 4 and 8 procs: 0 failed / 210

    Without it the loser of that race dies on an unhandled
    `sqlite3.OperationalError: database is locked` — and it is the *daemon*
    that dies most visibly, at startup, leaving `ensure_daemon` to exit 69
    and every client on the machine with no queue. It fires only on a first
    connect: once the database is in WAL the pragma is a no-op that cannot
    be busy, so this loop costs a live installation nothing.
    """
    while True:
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            return
        except sqlite3.OperationalError:
            if time.time() >= deadline:
                raise
            time.sleep(0.02)


def connect():
    """A connection in autocommit mode, with the schema applied.

    isolation_level=None turns off Python's implicit transactions: every
    statement here is a single atomic UPDATE whose WHERE clause carries the
    precondition, so an implicit transaction would only add a way to hold a
    write lock while a client is busy doing something else.
    """
    locks.make_root()
    conn = sqlite3.connect(path(), timeout=CONNECT_TIMEOUT, isolation_level=None)
    conn.row_factory = sqlite3.Row
    # busy_timeout first, so every statement below this line — the schema
    # script included — waits out a concurrent writer instead of raising.
    conn.execute("PRAGMA busy_timeout=%d" % BUSY_TIMEOUT_MS)
    _enter_wal(conn, time.time() + CONNECT_TIMEOUT)
    conn.execute("PRAGMA synchronous=NORMAL")
    # Read *before* the schema script runs, because the script itself creates
    # `jobs`: after it, "does this database already have a jobs table" can no
    # longer be asked. An existing `jobs` table is the only evidence that this
    # is an installation rather than a brand-new file, and a pre-`meta`
    # database has no other mark of its own age at all.
    pre_existing = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='jobs'"
    ).fetchone() is not None
    conn.executescript(SCHEMA)
    # INSERT OR IGNORE: only a database with no schema_version row yet gets
    # one written; a database some other writer already versioned keeps
    # whatever it recorded, however old or new.
    #
    # **What gets backfilled depends on `pre_existing`, and the difference is
    # the whole point**. Backfilling SCHEMA_VERSION unconditionally
    # would stamp an *already-installed, pre-`meta`* database as v2 while its
    # `jobs` table is still v1-shaped. `stored < SCHEMA_VERSION` is then
    # false, `_migrate` never runs, the `ALTER` never lands, and the very
    # next `claim` dies on `no such column: wrapper_started`. A comment
    # claiming such a database is "backfilled to it, never as 'newer'" would
    # be exactly the assertion-the-code-does-not-implement class that counts
    # as a real defect. So: a table that was already
    # there is recorded as the oldest version this checkout can migrate from
    # (1) and carried forward by `_migrate`; only a genuinely new file is
    # stamped at SCHEMA_VERSION.
    #
    # Two processes creating one brand-new database at once can have the
    # loser read `pre_existing` True (the winner's `executescript` already
    # committed) and stamp '1'. That is safe rather than merely tolerable:
    # `_migrate` then runs against a database whose `jobs` table already has
    # every v2 column, so its guarded `ALTER` is skipped, its scrub matches
    # no rows in an empty table, and it writes the version back to 2.
    conn.execute(
        "INSERT OR IGNORE INTO meta (key, value) VALUES ('schema_version', ?)",
        (str(1 if pre_existing else SCHEMA_VERSION),))
    row = conn.execute(
        "SELECT value FROM meta WHERE key='schema_version'").fetchone()
    stored = int(row["value"])
    if stored > SCHEMA_VERSION:
        raise IncompatibleSchema(
            "%s has schema_version %d, but this xcq checkout only"
            " understands up to %d. This checkout (or the daemon serving"
            " from it, if it's the one you mean to fix) is older than"
            " whatever last wrote that database — update it before"
            " connecting again." % (path(), stored, SCHEMA_VERSION))
    if stored < SCHEMA_VERSION:
        _migrate(conn, stored)
    return conn


def _migrate(conn, stored):
    """Bring an older database up to SCHEMA_VERSION, in place.

    `CREATE TABLE IF NOT EXISTS` is a no-op against an existing table, so a
    column added to SCHEMA never reaches a database that already exists — and
    ~/.xcq/queue.db already exists and is being served. Every step here must be
    idempotent, because connect() runs on every single command — and safe
    under concurrency, because more than one process can reach this at once
    (the daemon and a client racing the very first v2 connect against the
    same, still-v1 database, say).

    The guarded `ALTER` is two statements — a `PRAGMA table_info` read, then
    the `ALTER` — and as separate autocommit statements two processes
    racing this function could TOCTOU each other. `busy_timeout` (set in
    `connect`, before this ever runs) covers the *lock* a losing process
    waits on just fine; the hazard is what the loser does *after* winning
    that wait — it would go on to run its own `ALTER` against a column the
    winner had, by then, already added, and `sqlite3.OperationalError:
    duplicate column name` is not a case anything here catches. Measured on
    a typical run: dozens of failures in ~170 concurrent first-v2 connects,
    every one that error, never `database is locked` — proof the lock itself
    was never the problem. `BEGIN IMMEDIATE` makes the read and the write
    one transaction: a losing process's `BEGIN IMMEDIATE` is what waits out
    `busy_timeout`, and by the time it gets the lock and issues its own
    `PRAGMA table_info` read, that read happens *inside* its own
    transaction, after the winner's `ALTER` has already committed — so it
    sees the column the winner just added and skips its own `ALTER`, rather
    than reading a now-stale answer from before it ever waited.
    """
    conn.execute("BEGIN IMMEDIATE")
    try:
        if stored < 2:
            columns = [r["name"] for r in
                       conn.execute("PRAGMA table_info(jobs)")]
            if "wrapper_started" not in columns:
                conn.execute("ALTER TABLE jobs ADD COLUMN wrapper_started TEXT")
            # A row already `running` under v1 has a
            # `wrapper_pid` but no `wrapper_started` at all -- v1 never
            # recorded it, and the ALTER just above only adds the column,
            # it cannot backfill a value nobody ever observed. Both halves
            # of the identity are required for daemon.dead_turn_reason to
            # judge a running row at all (it declines outright on a NULL
            # `started`), and reconcile's own belt-and-braces guard for a
            # NULL identity only covers `wrapper_pid IS NULL` -- not
            # this shape, a real pid paired with no started time. Left
            # alone, such a row would be unretirable by any code path, a
            # wedge.
            # Marked here, once, while the migration already holds the
            # write lock for the schema change itself -- not left for a
            # running daemon to notice later, because the daemon's own
            # belt-and-braces guard (reconcile, see there) is a backstop
            # for a row this migration didn't reach, not a substitute for
            # scrubbing what a v1 database already has on disk.
            conn.execute(
                "UPDATE jobs SET state='lost', ended_at=?, reason="
                "'carried across the v1->v2 schema migration with no"
                " wrapper_started recorded'"
                " WHERE state='running' AND wrapper_started IS NULL",
                (time.time(),))
        # Preconditioned on the value actually being behind, like every
        # other writer in this module carries its precondition in its own
        # WHERE — without it, a v2 process that read stored=1 and is then
        # overtaken by a v3 process here would write '2' over '3',
        # downgrading the recorded version and silently disarming
        # IncompatibleSchema's refusal for every later v2 reader.
        conn.execute(
            "UPDATE meta SET value=? WHERE key='schema_version'"
            " AND CAST(value AS INTEGER) < ?",
            (str(SCHEMA_VERSION), SCHEMA_VERSION))
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise


def enqueue(conn, *, mode, kind, argv, cwd, label, dd=None, held=None,
            repo=None, branch=None, commit_sha=None, dirty=0,
            coalesce_key=None, client_pid=None, staged=False):
    """Insert a row. `staged=True` inserts it NOT schedulable yet.

    A row's id is what names its `jobs/<id>/` directory, so anything a job
    needs on disk can only be written after the INSERT that allocates the
    id — and without staging that would make the row schedulable before its
    own `env.json` existed. The daemon would grant it, spawn its wrapper,
    find no environment recorded and mark the job `lost`: the caller's run
    silently did not happen. `staged` is the state that closes that
    window, and `publish` is how a submitter says the row is now complete.
    Nothing schedules a `staged` row, because no `by_state` caller asks
    for it.
    """
    cur = conn.execute(
        "INSERT INTO jobs (state, mode, kind, dd, argv, cwd, label, held,"
        " repo, branch, commit_sha, dirty, coalesce_key, client_pid,"
        " enqueued_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        ("staged" if staged else "waiting",
         mode, kind, dd, json.dumps(argv), cwd, label,
         json.dumps(held or {}), repo, branch, commit_sha, int(dirty),
         coalesce_key, client_pid, time.time()),
    )
    return cur.lastrowid


def publish(conn, job_id):
    """staged -> waiting: this row is complete and may now be scheduled.

    Preconditioned like every other writer here, and `False` means
    something else moved the row out of `staged` first. There are **two
    legitimate causes**, and a caller must not report them as one thing:

      - **superseded** (`state='cancelled'`): a newer submission with the
        same coalesce key retired this row while its `env.json` was being
        written. Routine, and the honest answer to the submitter is exit
        75 (EX_TEMPFAIL), the code for "superseded": a later
        identical submission has taken over, and nothing is wrong.
      - **swept** (`state='lost'`): `reconcile` judged this row's
        submitter dead. For a submitter that is still running to reach
        this call, that is an anomaly (its own pid must have looked dead),
        not a routine outcome.

    They write different states, so the row's own `state` distinguishes
    them and no reason-string matching is needed. That holds because
    `supersede` and `lose_staged` are the only other writers that currently
    reach a `staged` row — `mark`'s guard (`NOT IN terminal`) would permit
    a third — so it is a property of the callers, not of the schema.
    `cli.cmd_submit` therefore branches on the state it actually finds and
    reports anything else as an anomaly, rather than assuming one of two.
    """
    cur = conn.execute(
        "UPDATE jobs SET state='waiting' WHERE id=? AND state='staged'",
        (job_id,))
    return cur.rowcount == 1


def lose_staged(conn, job_id, reason=None):
    """Retire a `staged` row whose submitter died before publishing it.

    Its own precondition rather than `mark`'s: `mark`'s guard (NOT IN
    terminal) would also stamp `lost` over a row that reached `waiting`
    between the liveness check and this write, which is exactly the
    healthy case. `state='staged'` makes a lost race report itself as a
    no-op instead of silently discarding a live job.
    """
    cur = conn.execute(
        "UPDATE jobs SET state='lost', reason=COALESCE(?, reason),"
        " ended_at=? WHERE id=? AND state='staged'",
        (reason, time.time(), job_id))
    return cur.rowcount == 1


def get(conn, job_id):
    return conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()


def by_state(conn, states):
    marks = ",".join("?" * len(states))
    return conn.execute(
        "SELECT * FROM jobs WHERE state IN (%s) ORDER BY id" % marks,
        tuple(states),
    ).fetchall()


def jobs_dir(job_id):
    d = os.path.join(locks.make_root(), "jobs", str(job_id))
    os.makedirs(d, exist_ok=True)
    return d


def job_log_path(job_id):
    """Where a job's captured output lives — without creating anything.

    `jobs_dir` has a side effect, and a reader must not have it: reaching a
    log through it would create `jobs/<id>/` for any id a caller typed, job
    or no job — a directory `prune` then has no row to judge, and never
    removes. See `prune`'s own docstring.
    """
    return os.path.join(locks.home(), "jobs", str(job_id), "stdout.log")


def env_path(job_id):
    """Where a submitted job's environment lives — creating nothing."""
    return os.path.join(locks.home(), "jobs", str(job_id), "env.json")


def discard_env(job_id):
    """Remove a job's `env.json`. True if a file was removed.

    Already gone is False, not an error; any other OSError propagates.
    """
    try:
        os.unlink(env_path(job_id))
    except FileNotFoundError:
        return False
    return True


def terminal_envs(conn, limit):
    """Ids of terminal rows whose `env.json` still exists, up to `limit`.

    The state test is SQL; the existence test is a stat per row, outside it.
    """
    out = []
    if limit <= 0:
        return out
    marks = ",".join("?" * len(TERMINAL))
    for row in conn.execute(
            "SELECT id FROM jobs WHERE state IN (%s) ORDER BY id" % marks,
            TERMINAL):
        if os.path.exists(env_path(row["id"])):
            out.append(row["id"])
            if len(out) >= limit:
                break
    return out


def journal_mode(conn):
    """The journal mode actually in effect. Exists so the test that pins WAL
    goes through this module rather than issuing its own SQL."""
    return conn.execute("PRAGMA journal_mode").fetchone()[0]


def grant(conn, job_id):
    conn.execute(
        "UPDATE jobs SET state='granted', granted_at=?"
        " WHERE id=? AND state='waiting'", (time.time(), job_id))


def claim(conn, job_id, wrapper_pid, wrapper_started):
    """granted -> running, atomically. False means the grant is gone.

    The WHERE clause is the whole safety property: a revoked or re-granted
    turn affects no rows, so two wrappers can never both believe they own
    one turn. A client whose claim fails goes back to waiting.

    `wrapper_started` is required, not defaulted: a default would let a
    caller record half an identity, and `turn_owners` requires the column
    to be non-NULL, so such a turn would own nothing and `dead_turn_reason`
    would decline to retire it — a wedge, reintroduced quietly.
    A missing pid or start time raises ValueError before the row is touched.
    """
    if wrapper_pid is None or wrapper_started is None:
        raise ValueError("claim needs both the wrapper pid and its start time")
    cur = conn.execute(
        "UPDATE jobs SET state='running', started_at=?, wrapper_pid=?,"
        " wrapper_started=? WHERE id=? AND state='granted'",
        (time.time(), wrapper_pid, wrapper_started, job_id))
    return cur.rowcount == 1


def revoke(conn, job_id):
    """waiting <- granted: give up a grant nobody claimed.

    Clears both halves of the wrapper identity together, not just
    `wrapper_pid` — `turn_owners` happens to gate on `wrapper_pid IS NOT
    NULL` today, and the next `claim`/`record_wrapper` overwrites both
    columns together anyway, so a stray leftover `wrapper_started` is
    harmless in practice. But the pair should stay symmetric on its own
    terms rather than lean on that gating implicitly.
    """
    conn.execute(
        "UPDATE jobs SET state='waiting', granted_at=NULL, wrapper_pid=NULL,"
        " wrapper_started=NULL WHERE id=? AND state='granted'", (job_id,))


def finish(conn, job_id, exit_code):
    """Record the outcome. Returns the terminal state written, or the state
    already there if this row is no longer running.

    The precondition matters: run_claimed writes `lost` itself on the
    refusal path, and a caller that then called finish unconditionally
    would stamp `done` with exit code 64 over it.
    """
    row = get(conn, job_id)
    if row is None:
        return None
    if row["state"] in TERMINAL:
        return row["state"]
    state = "cancelled" if row["cancel_requested"] else "done"
    conn.execute(
        "UPDATE jobs SET state=?, exit_code=?, ended_at=?"
        " WHERE id=? AND state='running'",
        (state, exit_code, time.time(), job_id))
    return state


def mark(conn, job_id, state, reason=None, *, if_state=None, if_wrapper=None,
         keep_reason=False):
    """Move a row to a new state — but never out of a terminal one.

    `record_wrapper` and `finish` both carry this guard already; this was
    the last unguarded writer. Without it, a race between two callers (a
    tick's own reconcile pass and a concurrent finish, say) could stamp a
    freshly-`done` row back to `lost`, silently discarding the real outcome
    `finish` had just recorded.

    `if_state`, when given, is an iterable of the states this write requires
    the row to *still* be in — narrowing the WHERE rather than trusting a
    state the caller read earlier. `daemon._views` needs it: it decides
    "safe to mark lost" from a row snapshotted at the top of the tick, and
    without this, the write could land after the row moved on (`granted` ->
    `running`, claimed by its wrapper) between that read and this call,
    stamping `lost` over a row a live wrapper is, at that moment, taking the
    machine lock for. Returns whether the row actually matched, so a caller
    that cares can tell "moved on since" from "written".

    `if_wrapper`, when given, is a `(wrapper_pid, wrapper_started)` pair
    ANDed into the same `WHERE`: the `cancel_requested` sibling of
    `db.retire_dead` in `daemon.reconcile` could have relied on
    `if_state=("running",)` alone. That happens to be
    safe (nothing else changes a row's wrapper identity while it stays
    `running`), but "happens to be" is not enough: a writer's own
    precondition should say so, not lean on an invariant proven true
    elsewhere. Optional because most callers (the
    unreadable-row sweep in `_views`, `finish`'s own state-only transitions)
    have no wrapper identity to check at all.

    `keep_reason`, when True, lets a reason already on the row win over
    `reason` (`COALESCE(reason, ?)` rather than `COALESCE(?, reason)`).
    For `daemon.reconcile` retiring a row a cancel was requested against:
    `request_cancel` wrote *why* it was cancelled -- the run ceiling's
    reason, say -- and the dead-wrapper reason reconcile computes is only
    how the turn ended. Every other caller keeps the new reason winning.
    """
    state_clause = " AND state NOT IN ('done','cancelled','lost')"
    params = [state, reason, time.time(), job_id]
    if if_state is not None:
        placeholders = ",".join("?" * len(if_state))
        state_clause += " AND state IN (%s)" % placeholders
        params.extend(if_state)
    wrapper_clause = ""
    if if_wrapper is not None:
        wrapper_clause = " AND wrapper_pid=? AND wrapper_started=?"
        params.extend(if_wrapper)
    reason_sql = "COALESCE(reason, ?)" if keep_reason else "COALESCE(?, reason)"
    cur = conn.execute(
        "UPDATE jobs SET state=?, reason=" + reason_sql + ", ended_at=?"
        " WHERE id=?" + state_clause + wrapper_clause,
        params)
    return cur.rowcount == 1


def retire_dead(conn, job_id, wrapper_pid, wrapper_started, reason):
    """running -> lost, for a turn whose wrapper is provably gone.

    The pair is in the WHERE, not read from a snapshot: the failure mode is
    exactly this shape
    tick, landing on a row that had moved on -- and it could stamp `lost`
    over a live job whose wrapper was mid-acquire. `claim` is the only
    writer that ever sets `wrapper_pid`/`wrapper_started`, and it requires
    `state='granted'` to do it, so nothing changes either column while a
    row stays `running` -- but this precondition costs nothing to keep
    anyway, and it is what makes a row that moved on since the caller
    computed `reason` (`daemon.dead_turn_reason`) a no-op
    here rather than a write against a row already governed by a different
    `reason`.
    """
    cur = conn.execute(
        "UPDATE jobs SET state='lost', ended_at=?, reason=?"
        " WHERE id=? AND state='running'"
        "   AND wrapper_pid=? AND wrapper_started=?",
        (time.time(), reason, job_id, wrapper_pid, wrapper_started))
    return cur.rowcount == 1


def request_cancel(conn, job_id, reason=None):
    """Flag a job for cancellation — but never a job already terminal.

    `cli.cmd_cancel` sets this flag BEFORE it signals anything, deliberately:
    the wrapper writes its own outcome (`finish` reads this column), so the
    flag must already be visible by the time it does, or a cancelled job
    lands as a mystery `done` with whatever exit status the signal produced.
    The precondition mirrors `mark`'s: a job that already finished keeps
    whatever outcome it already recorded, rather than being re-flagged after
    the fact by a cancel that lost the race.
    """
    conn.execute(
        "UPDATE jobs SET cancel_requested=1, reason=COALESCE(?, reason)"
        " WHERE id=? AND state NOT IN ('done','cancelled','lost')",
        (reason, job_id))


def cancel_if_waiting(conn, job_id, reason=None):
    """Cancel a row, but only if it is still exactly `waiting`.

    `mark`'s guard (`state NOT IN ('done','cancelled',
    'lost')`) is too wide for this call site. Between `cmd_cancel`'s read
    and this write, the daemon may have granted the turn and the wrapper
    may have claimed it — moving the row to `running`, a live job holding
    the machine lock. `mark` would still stamp `cancelled` over that
    silently (`running` is not terminal), after which `finish` sees an
    already-terminal row and never records the job's real outcome. The
    precondition here is `state='waiting'` exactly, so the caller's
    rowcount says whether the cancel actually landed on a still-queued row
    (1) or the row moved on and the caller must fall through to the signal
    path instead (0).
    """
    cur = conn.execute(
        "UPDATE jobs SET state='cancelled', reason=COALESCE(?, reason),"
        " ended_at=? WHERE id=? AND state='waiting'",
        (reason, time.time(), job_id))
    return cur.rowcount == 1


def supersede(conn, coalesce_key, keep_id):
    """Cancel older QUEUED-OR-STAGED jobs sharing `keep_id`'s coalesce key.
    Returns the ids actually cancelled.

    Three restrictions, each load-bearing, all enforced by one UPDATE's
    WHERE clause rather than a prior SELECT followed by a separate write:
    a row this races against (the daemon granting it, say, between a read
    and a write) must be judged by what the UPDATE itself actually touches,
    not by a state this call saw a moment earlier — the same reasoning
    `cancel_if_waiting` above already carries.

      - no key means no supersession: `coalesce_key` returns None for a
        dirty tree, and a None here must never match another row's None —
        SQL's own `NULL <> NULL` would already refuse that, but the
        explicit guard also skips the query entirely for the common case;
      - `state IN ('waiting','staged')` — never `running`, and never
        `granted` either. Killing work already in flight is `cancel`'s
        business, not a side effect of submitting; a granted-but-unclaimed
        turn is the daemon's to revoke, and stopping one goes through
        `cancel_requested` + `cancel_before_claim` (see `cli.cmd_exec`),
        not a second seam here. A stale `granted` row left alone simply
        runs — safe, if not ideal.

        `staged` is in this clause because a row is `staged` from its INSERT
        until its `env.json` lands. Matching only `state='waiting'` would
        let two concurrent same-key submits both run: the newer one
        would supersede nothing, because the older row was still `staged`,
        and the older one would then publish itself and run anyway. With
        `staged` included the window shrinks from the duration of an
        `env.json` write to ~0.

        The consequence is deliberate: the older submitter's `publish` now
        returns `False` and its `cmd_submit` reports 75, which is the right
        answer — 75 covers "superseded", and a submitter whose job a newer
        identical one has already retired should be told so rather than run
        anyway. See `publish` for how the caller tells that apart from the
        staged sweep;
      - `id<keep_id`, so submitting an older job can never retire the
        newer one already queued.

    RETURNING hands back exactly the rows this statement changed, so the
    result reflects reality rather than a stale read.
    """
    if not coalesce_key:
        return []
    cur = conn.execute(
        "UPDATE jobs SET state='cancelled',"
        " reason='superseded by #' || ?, ended_at=?"
        " WHERE state IN ('waiting','staged') AND coalesce_key=? AND id<?"
        " RETURNING id",
        (keep_id, time.time(), coalesce_key, keep_id))
    return sorted(row["id"] for row in cur.fetchall())


def cancel_before_claim(conn, job_id, reason=None):
    """Cancel a granted-but-not-yet-claimed row before it can ever run.

    `cmd_exec` must not run a job that was cancelled
    while it sat granted — the precondition here (`state='granted' AND
    cancel_requested=1`) is what makes that atomic against `claim` itself.
    `claim`'s own precondition is `state='granted'`; whichever of the two
    writes lands first flips the row out of `granted` and makes the other
    one's precondition fail, so a claim and a cancellation racing for the
    same granted turn cannot both win the row. A row already `running`
    belongs to the wrapper already executing it — that wrapper's own
    `finish()` owns the outcome, so this deliberately leaves it alone.
    """
    cur = conn.execute(
        "UPDATE jobs SET state='cancelled', reason=COALESCE(?, reason),"
        " ended_at=? WHERE id=? AND state='granted' AND cancel_requested=1",
        (reason, time.time(), job_id))
    return cur.rowcount == 1


def record_wrapper(conn, job_id, pid, started):
    """Note the pid and start time the daemon spawned for a granted job.

    The state guard is the point: a second spawn of the same job — possible
    when a daemon dies between granting and recording — must not overwrite
    the identity of the wrapper that actually won the claim, because the
    next reconcile would then find a dead pid on a live job and mark it
    lost.
    """
    conn.execute(
        "UPDATE jobs SET wrapper_pid=?, wrapper_started=?"
        " WHERE id=? AND state='granted'",
        (pid, started, job_id))


def turn_owners(conn):
    """{(wrapper_pid, wrapper_started): job_id} for every live turn.

    Exactly the `owners` argument procs.owner_of takes. Terminal rows are
    excluded: a finished turn owns nothing, and leaving it in would let its
    pid — possibly recycled by then — claim a stranger's process.
    """
    marks = ",".join("?" * len(TERMINAL))
    rows = conn.execute(
        "SELECT id, wrapper_pid, wrapper_started FROM jobs"
        " WHERE state NOT IN (%s)"
        "   AND wrapper_pid IS NOT NULL AND wrapper_started IS NOT NULL"
        % marks, TERMINAL)
    return {(r["wrapper_pid"], r["wrapper_started"]): r["id"] for r in rows}


def set_held(conn, job_id, held, *, if_held_was=None):
    """Rewrite a row's `held` promise — used to drop only the parts that
    have gone stale, keeping any that are still good.

    `daemon.view` only sanitises the scheduler's own copy of the row; the
    wrapper re-reads `job["held"]` from the database itself when it runs,
    so a stale promise left there would still make it skip the acquire,
    even after the scheduler stopped trusting it. Rewriting rather than
    always blanking the whole column matters: a row can hold more than one
    lock (derived data plus the machine lock), and blanking all of it
    because only one of those promises went stale would also erase a
    promise that is still genuinely good — the wrapper would then try to
    acquire a lock its own live ancestor already holds, which is the
    reentrancy deadlock the lock layer exists to prevent.

    `if_held_was`, when given, is the exact `held` column text the caller
    read earlier — a compare-and-swap precondition, in keeping with the
    module's rule that every writer's precondition lives in its own WHERE.
    The write is monotone (`kept` is always a
    subset of the `held` it was computed from, so it can only ever retire
    a promise, never grant one) and has a single writer today
    (`daemon._rewrite_stale_held`), so this narrows an accepted residual
    rather than fixing an observed bug: without it, a row whose `held`
    changed between the caller's read and this write would have that
    change overwritten by a value computed from the stale snapshot — and
    since the write only ever retires entries, the only harm is retiring
    one that is, by the time this lands, genuinely good again, pushing
    `runner.run_claimed` to actually acquire a lock its own live ancestor
    already holds.
    """
    if if_held_was is not None:
        conn.execute("UPDATE jobs SET held=? WHERE id=? AND held=?",
                     (json.dumps(held), job_id, if_held_was))
    else:
        conn.execute("UPDATE jobs SET held=? WHERE id=?",
                     (json.dumps(held), job_id))


def get_meta(conn, key):
    """The `meta` value stored under `key`, or None if there is none."""
    row = conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
    return None if row is None else row["value"]


def set_meta(conn, key, value):
    conn.execute(
        "INSERT INTO meta (key, value) VALUES (?, ?)"
        " ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, value))


def heartbeat(conn, pid):
    conn.execute(
        "INSERT INTO meta (key, value) VALUES ('heartbeat', ?)"
        " ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (json.dumps({"pid": pid, "at": time.time()}),))


def daemon_beat(conn):
    row = conn.execute(
        "SELECT value FROM meta WHERE key='heartbeat'").fetchone()
    if not row:
        return None
    try:
        return json.loads(row["value"])
    except ValueError:
        return None


def daemon_alive(conn, max_age=5.0):
    """Is a daemon serving this lock root right now?

    Both halves are needed. The pid alone goes stale across a reboot and can
    be recycled; the timestamp alone cannot tell a stopped daemon from a
    clock that jumped.
    """
    beat = daemon_beat(conn)
    if not beat:
        return False
    try:
        pid = int(beat["pid"])
    except (KeyError, TypeError, ValueError):
        return False
    return locks.alive(pid) and (time.time() - float(beat["at"])) < max_age


# Age, in days, past which `prune` drops a terminal row by default. The
# daemon's lock sweep uses the same age for an unused lock file.
PRUNE_DAYS = 7


def prune(conn, days=PRUNE_DAYS, limit=None):
    """Drop terminal rows older than `days`, and their log directories.

    At most `limit` rows per call, oldest id first; None is no limit. The
    daemon's housekeeping passes one, so a single tick never faces the
    whole backlog; `xcq prune` does not.

    The precondition is the sharpest in the project on purpose, and — unlike
    every other writer in this module — it is not enough to carry it only in
    the prior SELECT: it is repeated on the DELETE itself.
    `db.mark` stamps `ended_at` for *any* state it is called with, not only a
    terminal one, and `db.revoke` moves a row `granted -> waiting` without
    clearing `ended_at` — so a row this SELECT saw as terminal a moment ago
    can legitimately not be terminal any more by the time this function gets
    to it. Reading `cur.rowcount` off the guarded DELETE, rather than trusting
    the earlier SELECT, is what makes the row-and-directory pair atomic in
    the only order that is safe: a `waiting`/`granted`/`running` row's job
    could still be running, and pruning it would delete a live job's
    directory (its log, mid-write) out from under it.

    The DELETE runs before the `rmtree`, not after: only a row this DELETE
    itself actually removed is one this function will ever look at again —
    once gone, `prune` has no other handle on that directory. Doing the
    filesystem removal first and deleting the row unconditionally afterwards
    would let an `rmtree` failure silently
    orphan the directory forever, `env.json` (mode 0600, holding the
    submitter's whole environment) included. Failing to remove the
    directory here is not swallowed either: `shutil.rmtree` is called
    without `ignore_errors`, and a `FileNotFoundError` (already gone) is the
    only outcome treated as success — anything else is logged once, by id,
    matching this project's own convention (`daemon._views`) for a
    per-row failure that must stay visible rather than vanish silently.

    Deliberately does NOT touch a `jobs/<id>` directory that has no row at
    all. `db.jobs_dir` creates the directory for any id it is given, so a
    caller that reaches a log through it for an id it has not checked
    manufactures exactly that: `cmd_log` validates the row first and reads
    through `job_log_path`, which creates nothing. An orphaned directory
    still has no `ended_at` to be old by, and this function's rows list is
    exactly database rows, so sweeping the directory tree for orphans would
    be a second, separate, on-disk-directed pass — still not asked for
    here.
    """
    cutoff = time.time() - days * 86400
    rows = conn.execute(
        "SELECT id FROM jobs WHERE state IN ('done','cancelled','lost')"
        " AND ended_at IS NOT NULL AND ended_at < ? ORDER BY id LIMIT ?",
        # A negative LIMIT is SQLite's "no limit".
        (cutoff, -1 if limit is None else limit)).fetchall()
    pruned = 0
    for row in rows:
        cur = conn.execute(
            "DELETE FROM jobs WHERE id=? AND state IN"
            " ('done','cancelled','lost')", (row["id"],))
        if cur.rowcount == 0:
            continue  # raced out of a terminal state since the SELECT above
        pruned += 1
        d = os.path.join(locks.home(), "jobs", str(row["id"]))
        try:
            shutil.rmtree(d)
        except FileNotFoundError:
            pass  # nothing to remove — not a failure
        except OSError as e:
            sys.stderr.write(
                "xcq: could not remove job #%s's directory: %r\n"
                % (row["id"], e))
    return pruned
