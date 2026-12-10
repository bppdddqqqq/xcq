#!/usr/bin/python3
"""Unit tests for the parts of xcq that are pure or nearly so.

The end-to-end suite is xcq-test.sh; this one exists because a scheduler is
a function, and testing a function through a daemon, a clock and a temp
directory tests the harness more than the function.
"""

import contextlib
import errno
import fcntl
import io
import json
import os
import re
import shutil
import signal
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.realpath(__file__)))

import xcqlib  # noqa: E402
from xcqlib import cli  # noqa: E402
from xcqlib import daemon  # noqa: E402
from xcqlib import db  # noqa: E402
from xcqlib import gitinfo  # noqa: E402
from xcqlib import locks  # noqa: E402
from xcqlib import procs  # noqa: E402
from xcqlib import runner  # noqa: E402
from xcqlib import sched  # noqa: E402
from xcqlib import session  # noqa: E402


def git(repo, *args):
    subprocess.run(("git", "-C", repo) + args, check=True,
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


class TempHome(unittest.TestCase):
    """Every test gets its own XCQ_HOME, so none can see the real ~/.xcq."""

    def setUp(self):
        self.home = tempfile.mkdtemp(prefix="xcq-unit.")
        self._old = os.environ.get("XCQ_HOME")
        os.environ["XCQ_HOME"] = self.home
        # daemon.tick's throttled (snap, owners) cache is a module-level
        # global, correct in production (one daemon process per XCQ_HOME)
        # but not across independent tests sharing one Python interpreter --
        # see daemon._reset_snapshot_cache's own docstring.
        daemon._reset_snapshot_cache()

    def tearDown(self):
        if self._old is None:
            os.environ.pop("XCQ_HOME", None)
        else:
            os.environ["XCQ_HOME"] = self._old
        shutil.rmtree(self.home, ignore_errors=True)


class TestDB(TempHome):
    def job(self, conn, **over):
        fields = dict(
            mode="shared", kind="run", argv=["/bin/true"], cwd="/tmp",
            label="true",
        )
        fields.update(over)
        return db.enqueue(conn, **fields)

    def test_claim_refuses_a_missing_wrapper_start(self):
        conn = db.connect()
        job_id = self.job(conn)
        db.grant(conn, job_id)
        with self.assertRaises(ValueError):
            db.claim(conn, job_id, os.getpid(), None)
        self.assertEqual(db.get(conn, job_id)["state"], "granted")

    def test_enqueue_returns_increasing_ids(self):
        conn = db.connect()
        first = self.job(conn)
        second = self.job(conn)
        self.assertEqual((first, second), (1, 2))

    def test_a_new_row_is_waiting(self):
        conn = db.connect()
        row = db.get(conn, self.job(conn))
        self.assertEqual(row["state"], "waiting")
        self.assertIsNone(row["exit_code"])

    def test_argv_round_trips_verbatim(self):
        conn = db.connect()
        argv = ["/bin/echo", "--flag", "a b", "-- not a separator"]
        row = db.get(conn, self.job(conn, argv=argv))
        self.assertEqual(json.loads(row["argv"]), argv)

    def test_by_state_is_ordered_by_id(self):
        """Ordered by id across states, not grouped by state.

        One state cannot discriminate this: the covering index yields
        (state, rowid), which for a single value already is id order. Two
        states make the index's state-major order observable, and that is
        how by_state is actually called — ("granted", "running") and the
        terminal set.
        """
        conn = db.connect()
        first = self.job(conn)
        second = self.job(conn)
        third = self.job(conn)
        conn.execute("UPDATE jobs SET state='done' WHERE id=?", (second,))
        got = [r["id"] for r in db.by_state(conn, ("done", "waiting"))]
        self.assertEqual(got, [first, second, third])

    def test_the_database_is_in_wal_mode(self):
        """A characterisation test, deliberately.

        WAL is here so a client polling its own row does not stall behind the
        daemon's write. That benefit is not reproducible in a single-process
        unit test, so this pins the setting rather than pretending to prove
        the behaviour it buys.
        """
        conn = db.connect()
        self.assertEqual(db.journal_mode(conn), "wal")

    def test_two_connections_can_both_write(self):
        first, second = db.connect(), db.connect()
        self.job(first)
        self.job(second)
        self.assertEqual(len(db.by_state(first, ("waiting",))), 2)

    def test_the_database_survives_a_reopen(self):
        job_id = self.job(db.connect())
        self.assertEqual(db.get(db.connect(), job_id)["label"], "true")

    def test_a_fresh_database_is_written_at_the_current_schema_version(self):
        """A brand-new `queue.db` gets a `schema_version` row so a later,
        newer checkout connecting to it can tell it is not ahead of what
        that checkout understands."""
        conn = db.connect()
        row = conn.execute(
            "SELECT value FROM meta WHERE key='schema_version'").fetchone()
        self.assertEqual(int(row["value"]), db.SCHEMA_VERSION)

    def test_an_already_installed_database_with_no_schema_version_is_backfilled(self):
        """A database created before `schema_version` existed has no row at
        all, not merely an old value. `connect` must treat that as "at most
        this version", not refuse it, and leave it versioned for next
        time."""
        conn = db.connect()
        conn.execute("DELETE FROM meta WHERE key='schema_version'")
        conn2 = db.connect()
        row = conn2.execute(
            "SELECT value FROM meta WHERE key='schema_version'").fetchone()
        self.assertEqual(int(row["value"]), db.SCHEMA_VERSION)

    def test_connect_refuses_a_database_a_newer_checkout_already_versioned(self):
        """The direction this guards: a database some newer code already
        wrote a higher schema_version into meeting an older checkout —
        deliberately narrow, to that one direction."""
        conn = db.connect()
        conn.execute(
            "UPDATE meta SET value=? WHERE key='schema_version'",
            (str(db.SCHEMA_VERSION + 1),))
        with self.assertRaises(db.IncompatibleSchema):
            db.connect()


class TestMigration(TempHome):
    """The v1 -> v2 migration. Installed v1 databases exist, so 'the column
    is in SCHEMA' is not the same claim as 'the column exists'."""

    V1_JOBS = (
        "CREATE TABLE jobs ("
        " id INTEGER PRIMARY KEY AUTOINCREMENT,"
        " state TEXT NOT NULL, mode TEXT NOT NULL, kind TEXT NOT NULL,"
        " dd TEXT, argv TEXT NOT NULL, cwd TEXT NOT NULL, label TEXT NOT NULL,"
        " held TEXT NOT NULL DEFAULT '{}', repo TEXT, branch TEXT,"
        " commit_sha TEXT, dirty INTEGER NOT NULL DEFAULT 0,"
        " coalesce_key TEXT, client_pid INTEGER, wrapper_pid INTEGER,"
        " cancel_requested INTEGER NOT NULL DEFAULT 0,"
        " enqueued_at REAL NOT NULL, granted_at REAL, started_at REAL,"
        " ended_at REAL, exit_code INTEGER, reason TEXT)"
    )

    def v1_database(self):
        """A column-accurate v1 database with one row in it.

        Column-accurate, not byte-accurate: it omits `jobs_by_state` and
        `jobs_by_key` (harmless — `connect()`'s SCHEMA creates both with
        `CREATE INDEX IF NOT EXISTS`), so don't trust this fixture for
        anything about the indexes.
        """
        conn = sqlite3.connect(db.path(), isolation_level=None)
        conn.execute(self.V1_JOBS)
        conn.execute("CREATE TABLE meta (key TEXT PRIMARY KEY,"
                     " value TEXT NOT NULL)")
        conn.execute("INSERT INTO meta (key, value)"
                     " VALUES ('schema_version', '1')")
        conn.execute(
            "INSERT INTO jobs (state, mode, kind, argv, cwd, label,"
            " enqueued_at) VALUES ('done','shared','run','[]','/tmp','old',?)",
            (time.time(),))
        conn.close()

    def columns(self, conn):
        return [r["name"] for r in conn.execute("PRAGMA table_info(jobs)")]

    def test_a_fresh_database_has_wrapper_started(self):
        conn = db.connect()
        self.assertIn("wrapper_started", self.columns(conn))

    def test_a_v1_database_gains_the_column_and_keeps_its_rows(self):
        self.v1_database()
        conn = db.connect()
        self.assertIn("wrapper_started", self.columns(conn))
        rows = list(conn.execute("SELECT label, wrapper_started FROM jobs"))
        self.assertEqual([r["label"] for r in rows], ["old"])
        self.assertIsNone(rows[0]["wrapper_started"])

    def test_the_migration_bumps_the_stored_version(self):
        self.v1_database()
        conn = db.connect()
        row = conn.execute(
            "SELECT value FROM meta WHERE key='schema_version'").fetchone()
        self.assertEqual(int(row["value"]), 2)

    def test_migrating_twice_is_a_no_op(self):
        """connect() runs on every command, so the migration must be
        idempotent rather than something a first-run flag protects."""
        self.v1_database()
        db.connect().close()
        conn = db.connect()
        self.assertEqual(self.columns(conn).count("wrapper_started"), 1)

    def test_a_database_from_the_future_is_still_refused(self):
        """The refusal of a too-new database holds alongside the migration."""
        conn = db.connect()
        conn.execute("UPDATE meta SET value='99' WHERE key='schema_version'")
        conn.close()
        with self.assertRaises(db.IncompatibleSchema):
            db.connect()

    def test_migrate_itself_guards_a_column_that_already_exists(self):
        """`_migrate`'s own `PRAGMA table_info` guard, not merely
        `connect()`'s outer `stored < SCHEMA_VERSION` check.

        `connect()` only calls `_migrate` while the stored version is
        behind, and `_migrate`'s own last statement is the version write —
        so in the healthy path `_migrate` never runs twice against one
        `stored` value, and `test_migrating_twice_is_a_no_op` above never
        exercises this guard at all (two `connect()` calls; one
        migration). The guard earns its keep in the *unhealthy* path this
        docstring calls out: a process that dies between the `ALTER` and
        the version `UPDATE` leaves `stored` at its old value, so the next
        `connect()` retries `_migrate` with the column already present.
        Calling `_migrate` directly twice at the same `stored` reproduces
        exactly that retried, previously-interrupted migration without
        needing to actually kill a process mid-migration.
        """
        self.v1_database()
        conn = sqlite3.connect(db.path(), isolation_level=None)
        conn.row_factory = sqlite3.Row
        db._migrate(conn, 1)
        db._migrate(conn, 1)
        self.assertEqual(self.columns(conn).count("wrapper_started"), 1)

    def test_a_v1_running_row_is_retired_by_the_migration(self):
        """Every row already `running` under v1 has a `wrapper_pid` but --
        v1 never recorded any such thing -- no `wrapper_started` at all.
        Left alone, that row is unretirable by any code path after the
        upgrade: `daemon.dead_turn_reason` declines outright on a NULL
        `started`, and there is no `not locks.alive(wrapper_pid)` fallback.
        The migration itself, not a running daemon's tick, is what must
        scrub a row that already has this shape on disk.
        """
        conn = sqlite3.connect(db.path(), isolation_level=None)
        conn.execute(self.V1_JOBS)
        conn.execute("CREATE TABLE meta (key TEXT PRIMARY KEY,"
                     " value TEXT NOT NULL)")
        conn.execute("INSERT INTO meta (key, value)"
                     " VALUES ('schema_version', '1')")
        conn.execute(
            "INSERT INTO jobs (state, mode, kind, argv, cwd, label,"
            " wrapper_pid, enqueued_at, started_at)"
            " VALUES ('running','exclusive','submit','[]','/tmp','wedged',"
            " 999999, ?, ?)", (time.time(), time.time()))
        conn.close()

        conn = db.connect()
        row = conn.execute(
            "SELECT * FROM jobs WHERE label='wedged'").fetchone()
        self.assertEqual(row["state"], "lost")
        self.assertIsNotNone(row["ended_at"])

    def pre_meta_database(self):
        """A v1-shaped `jobs` table and **no `meta` table at all**.

        The gap `v1_database` above cannot see: it writes its own
        `schema_version 1`, so it only ever exercises the "recorded, and
        behind" path. An installation that predates `meta` records nothing,
        and `connect()` has to decide what such a database *is* from the
        only evidence there is -- that `jobs` was already there.
        """
        conn = sqlite3.connect(db.path(), isolation_level=None)
        conn.execute(self.V1_JOBS)
        conn.execute(
            "INSERT INTO jobs (state, mode, kind, argv, cwd, label,"
            " enqueued_at) VALUES ('done','shared','run','[]','/tmp','old',?)",
            (time.time(),))
        conn.close()

    def test_a_pre_meta_database_is_migrated_not_stamped_current(self):
        """A database with no `meta` table is v1-shaped, so it must be
        migrated rather than stamped with the current version.

        Fails if `connect` stamps `schema_version` = **2** (via
        `INSERT OR IGNORE`) into a database whose `jobs` table is still
        v1-shaped: `connect` would then read `stored == 2`, skip
        `_migrate`, and never add the `wrapper_started` column -- leaving a
        database no `claim` can write to.
        """
        self.pre_meta_database()
        conn = db.connect()
        self.assertIn("wrapper_started", self.columns(conn))
        row = conn.execute(
            "SELECT value FROM meta WHERE key='schema_version'").fetchone()
        self.assertEqual(int(row["value"]), 2)
        self.assertEqual(
            [r["label"] for r in conn.execute("SELECT label FROM jobs")],
            ["old"])

    def test_a_pre_meta_database_can_be_claimed_after_connect(self):
        """The end-to-end shape of the same defect: not "a column is
        missing" but `xcq run` dying on `OperationalError: no such column:
        wrapper_started` at the moment it claims its turn -- the first
        write that a v1-shaped database cannot take.
        """
        self.pre_meta_database()
        conn = db.connect()
        job_id = db.enqueue(conn, mode="shared", kind="run", argv=["true"],
                            cwd="/tmp", label="x")
        db.grant(conn, job_id)
        self.assertTrue(db.claim(conn, job_id, 4242, "Tue Sep  9 10:00:00 2026"))
        row = db.get(conn, job_id)
        self.assertEqual(row["state"], "running")
        self.assertEqual(row["wrapper_started"], "Tue Sep  9 10:00:00 2026")

    def test_a_brand_new_database_does_not_go_through_migrate(self):
        """The other half of the same decision, asserted on `_migrate`
        itself rather than on the recorded version: backfilling '1'
        unconditionally also ends at `schema_version 2`, because `_migrate`
        writes it. What that would *not* do is leave a brand-new file
        alone: every `connect()` would open a write transaction to migrate
        a database that was never old.
        """
        with mock.patch.object(db, "_migrate") as migrate:
            conn = db.connect()
        migrate.assert_not_called()
        row = conn.execute(
            "SELECT value FROM meta WHERE key='schema_version'").fetchone()
        self.assertEqual(int(row["value"]), db.SCHEMA_VERSION)


class TestMigrationConcurrency(TempHome):
    """`_migrate`'s guarded `ALTER` must be atomic. As two separate
    autocommit statements -- a `PRAGMA table_info` read, then the `ALTER` --
    two processes reaching `_migrate` at once, against the same still-v1
    database, could TOCTOU each other: the loser waits out the winner's
    lock (which `busy_timeout` covers just fine) and then runs its own
    `ALTER` against a column the winner already added. With the
    `BEGIN IMMEDIATE` guard every concurrent first connect succeeds;
    without it the losers fail with `duplicate column name`, never
    `database is locked`.

    Shaped after `TestConnectFirstConnectRace` below rather than a new
    harness: real subprocesses, not threads, because the race is between
    separate SQLite connections holding real OS-level locks, which threads
    sharing one Python process cannot reproduce. Each worker spins on a
    gate file instead of a real barrier primitive (no `multiprocessing`
    import elsewhere in this project, and a polled file is enough to
    reproduce the race).

    The database is put in WAL mode *before* the race starts, deliberately:
    the WAL-conversion race (`_enter_wal`) is a different, separately
    covered concern, and conflating the two would make a failure here
    ambiguous about which one actually fired.
    """

    ROOT = os.path.dirname(os.path.realpath(__file__))

    WORKER = """
import sys, os
sys.path.insert(0, sys.argv[1])
from xcqlib import db
gate = sys.argv[2]
while not os.path.exists(gate):
    pass
try:
    db.connect()
    sys.stdout.write("ok\\n")
except Exception as e:
    sys.stdout.write("fail: %r\\n" % (e,))
sys.stdout.flush()
"""

    def _fresh_v1_wal_home(self):
        home = tempfile.mkdtemp(prefix="xcq-migrate-race.", dir=self.home)
        conn = sqlite3.connect(os.path.join(home, "queue.db"),
                               isolation_level=None)
        conn.execute(TestMigration.V1_JOBS)
        conn.execute("CREATE TABLE meta (key TEXT PRIMARY KEY,"
                     " value TEXT NOT NULL)")
        conn.execute("INSERT INTO meta (key, value)"
                     " VALUES ('schema_version', '1')")
        conn.execute("PRAGMA journal_mode=WAL")
        conn.close()
        return home

    def _race(self, n):
        home = self._fresh_v1_wal_home()
        script = os.path.join(home, "migrate_worker.py")
        with open(script, "w") as f:
            f.write(self.WORKER)
        gate = os.path.join(home, "go")
        env = dict(os.environ, XCQ_HOME=home)
        procs = [
            subprocess.Popen(["/usr/bin/python3", script, self.ROOT, gate],
                             stdout=subprocess.PIPE, env=env)
            for _ in range(n)
        ]
        time.sleep(0.2)  # let every worker reach its gate-file spin loop
        open(gate, "w").close()
        out = []
        for i, p in enumerate(procs):
            try:
                out.append(p.communicate(timeout=10)[0].decode())
            except subprocess.TimeoutExpired:
                # The worker catches its own OperationalError and reports it
                # as a string, so a *lost migration race* always surfaces as
                # a clean "fail: ..." line, never as this. A blown
                # communicate() timeout means the harness's own subprocess
                # wedged -- unrelated to the race this test exists to catch
                # -- and left unguarded it reaches unittest as a bare
                # TimeoutExpired, reported as an anonymous errors=1 with a
                # short repr that is hard to attribute. Naming it here
                # turns that into a sentence.
                p.kill()
                p.communicate()  # reap it now that it's dead
                for other in procs[i + 1:]:
                    other.kill()
                    other.communicate()
                self.fail(
                    "the migration-race harness itself timed out waiting "
                    "for worker pid %d after 10s -- the harness wedged, "
                    "this is not a migration failure" % p.pid)
        return out

    def test_concurrent_first_v2_connects_all_succeed(self):
        """N processes released from a barrier against one fresh v1
        database, all racing db.connect() at once. Every one must
        succeed; without the BEGIN IMMEDIATE/COMMIT guard around the
        guarded ALTER, some of them fail."""
        failures = []
        for _trial in range(4):
            for result in self._race(n=8):
                if result != "ok\n":
                    failures.append(result)
        self.assertEqual(failures, [])


class TestEnsureDaemon(TempHome):
    def test_it_kickstarts_the_homebrew_label_and_names_brew(self):
        conn = mock.Mock()
        err = io.StringIO()
        with mock.patch.dict(os.environ):
            os.environ.pop("XCQ_KICKSTART", None)
            with mock.patch.object(daemon.db, "daemon_alive",
                                   return_value=False), \
                    mock.patch.object(daemon, "start_timeout",
                                      return_value=0), \
                    mock.patch.object(daemon.subprocess, "run") as run, \
                    contextlib.redirect_stderr(err):
                with self.assertRaises(SystemExit) as cm:
                    daemon.ensure_daemon(conn)
        self.assertEqual(cm.exception.code, 69)
        self.assertEqual(run.call_args[0][0], [
            "/bin/launchctl", "kickstart",
            "gui/%d/io.github.bppdddqqqq.xcq" % os.getuid()])
        self.assertIn("brew services start xcq", err.getvalue())
        self.assertNotIn("install.sh", err.getvalue())


class TestSupersede(TempHome):
    def job(self, conn, key, state="waiting"):
        job_id = db.enqueue(conn, mode="shared", kind="submit",
                            argv=["/bin/true"], cwd="/tmp", label="t",
                            coalesce_key=key)
        if state != "waiting":
            conn.execute("UPDATE jobs SET state=? WHERE id=?", (state, job_id))
        return job_id

    def test_the_older_waiting_job_is_cancelled(self):
        conn = db.connect()
        old = self.job(conn, "k")
        new = self.job(conn, "k")
        self.assertEqual(db.supersede(conn, "k", new), [old])
        row = db.get(conn, old)
        self.assertEqual(row["state"], "cancelled")
        self.assertIn("superseded by #%d" % new, row["reason"])

    def test_a_running_job_is_never_superseded(self):
        conn = db.connect()
        running = self.job(conn, "k", state="running")
        new = self.job(conn, "k")
        self.assertEqual(db.supersede(conn, "k", new), [])
        self.assertEqual(db.get(conn, running)["state"], "running")

    def test_a_granted_job_is_never_superseded(self):
        # A granted-but-unclaimed turn is the
        # daemon's to revoke, not a side effect of a later submit.
        conn = db.connect()
        granted = self.job(conn, "k", state="granted")
        new = self.job(conn, "k")
        self.assertEqual(db.supersede(conn, "k", new), [])
        self.assertEqual(db.get(conn, granted)["state"], "granted")

    def test_a_different_key_is_untouched(self):
        conn = db.connect()
        other = self.job(conn, "other")
        new = self.job(conn, "k")
        self.assertEqual(db.supersede(conn, "k", new), [])
        self.assertEqual(db.get(conn, other)["state"], "waiting")

    def test_no_key_supersedes_nothing(self):
        conn = db.connect()
        first = self.job(conn, None)
        second = self.job(conn, None)
        self.assertEqual(db.supersede(conn, None, second), [])
        self.assertEqual(db.get(conn, first)["state"], "waiting")

    def test_a_newer_job_is_not_superseded_by_an_older_one(self):
        conn = db.connect()
        old = self.job(conn, "k")
        new = self.job(conn, "k")
        self.assertEqual(db.supersede(conn, "k", old), [])
        self.assertEqual(db.get(conn, new)["state"], "waiting")


class TestPrune(TempHome):
    """Prune's on-disk half and its state precondition.
    `xcq-test.sh`'s `t_prune_drops_old_history_only` asserts only row
    counts, so on its own it would stay green with `shutil.rmtree` deleted
    outright. A shell test cannot construct the state-precondition case
    either, because no writer in a *real* job lifecycle ever sets
    `ended_at` on a non-terminal row — so it is built directly here
    instead, the same way `TestSupersede`'s own `job()` forces a state
    above.
    """

    def test_prune_without_days_uses_db_prune_days(self):
        with mock.patch.object(cli.db, "PRUNE_DAYS", 3), \
                mock.patch.object(cli.db, "prune", return_value=0) as prune, \
                contextlib.redirect_stdout(io.StringIO()):
            cli.cmd_prune([])
        self.assertEqual(prune.call_args[0][1], 3)

    def job(self, conn, **over):
        fields = dict(mode="shared", kind="run", argv=["/usr/bin/true"],
                      cwd="/tmp", label="t")
        fields.update(over)
        return db.enqueue(conn, **fields)

    def test_prune_drops_old_terminal_rows_and_directories_only(self):
        conn = db.connect()
        old = time.time() - 30 * 86400

        # Old and terminal: prune must drop both the row and its directory.
        done_id = self.job(conn)
        db.mark(conn, done_id, "done")
        conn.execute("UPDATE jobs SET ended_at=? WHERE id=?", (old, done_id))
        done_dir = db.jobs_dir(done_id)

        # `waiting`, with a stale `ended_at` — exactly what
        # `db.mark(conn, id, "waiting", ...)` produces (`db.mark` stamps
        # `ended_at` for *any* target state, not only a terminal one). Prune must never touch this row: it is not
        # terminal, whatever its `ended_at` looks like.
        stale_id = self.job(conn)
        db.mark(conn, stale_id, "waiting", "constructed for this test")
        conn.execute("UPDATE jobs SET ended_at=? WHERE id=?",
                     (old, stale_id))

        # Terminal, but recent: prune must leave both the row and its
        # directory alone.
        live_id = self.job(conn)
        db.mark(conn, live_id, "done")
        live_dir = db.jobs_dir(live_id)

        n = db.prune(conn, days=7)

        self.assertEqual(n, 1)
        self.assertIsNone(db.get(conn, done_id))
        self.assertFalse(os.path.exists(done_dir))
        self.assertEqual(db.get(conn, stale_id)["state"], "waiting")
        self.assertIsNotNone(db.get(conn, live_id))
        self.assertTrue(os.path.isdir(live_dir))

    def test_prune_logs_but_still_drops_the_row_when_rmtree_fails(self):
        """A failed removal must not silently
        orphan the directory forever — this row is the only handle `prune`
        will ever have on it again, `env.json` (mode 0600, the submitter's
        whole environment) included — nor swallow the failure quietly. The
        row is still dropped (its own DELETE already succeeded before the
        `rmtree` ever runs), and the failure is written to stderr rather
        than passed to `ignore_errors`.
        """
        conn = db.connect()
        old = time.time() - 30 * 86400
        done_id = self.job(conn)
        db.mark(conn, done_id, "done")
        conn.execute("UPDATE jobs SET ended_at=? WHERE id=?", (old, done_id))
        db.jobs_dir(done_id)

        err = io.StringIO()
        with mock.patch.object(db.shutil, "rmtree",
                               side_effect=OSError("simulated")), \
                contextlib.redirect_stderr(err):
            n = db.prune(conn, days=7)

        self.assertEqual(n, 1)
        self.assertIsNone(db.get(conn, done_id))
        self.assertIn("could not remove", err.getvalue())


class TestGitInfo(TempHome):
    def repo(self):
        d = tempfile.mkdtemp(prefix="xcq-repo.", dir=self.home)
        d = os.path.realpath(d)
        git(d, "init", "-q", "-b", "main")
        git(d, "config", "user.email", "t@example.com")
        git(d, "config", "user.name", "T")
        git(d, "config", "commit.gpgsign", "false")
        with open(os.path.join(d, "f"), "w") as f:
            f.write("one\n")
        git(d, "add", "f")
        git(d, "commit", "-qm", "one")
        return d

    def test_describes_a_clean_repo(self):
        d = self.repo()
        info = gitinfo.describe(d)
        self.assertEqual(info["repo"], d)
        self.assertEqual(info["branch"], "main")
        self.assertEqual(len(info["commit_sha"]), 40)
        self.assertEqual(info["dirty"], 0)

    def test_a_modified_file_is_dirty(self):
        d = self.repo()
        with open(os.path.join(d, "f"), "w") as f:
            f.write("two\n")
        self.assertEqual(gitinfo.describe(d)["dirty"], 1)

    def test_an_untracked_file_is_dirty(self):
        d = self.repo()
        with open(os.path.join(d, "new"), "w") as f:
            f.write("x\n")
        self.assertEqual(gitinfo.describe(d)["dirty"], 1)

    def test_outside_a_repo_everything_is_none(self):
        info = gitinfo.describe(self.home)
        self.assertIsNone(info["repo"])
        self.assertIsNone(info["commit_sha"])

    def test_same_commit_and_argv_is_the_same_key(self):
        info = gitinfo.describe(self.repo())
        argv = ["./scripts/preflight.sh"]
        self.assertEqual(gitinfo.coalesce_key(info, argv),
                         gitinfo.coalesce_key(info, argv))

    def test_a_different_command_is_a_different_key(self):
        info = gitinfo.describe(self.repo())
        self.assertNotEqual(gitinfo.coalesce_key(info, ["a"]),
                            gitinfo.coalesce_key(info, ["b"]))

    def test_a_different_mode_is_a_different_key(self):
        # --shared and --exclusive of the identical
        # command are not the same job.
        info = gitinfo.describe(self.repo())
        argv = ["x"]
        self.assertNotEqual(
            gitinfo.coalesce_key(info, argv, mode="shared"),
            gitinfo.coalesce_key(info, argv, mode="exclusive"))

    def test_a_different_dd_is_a_different_key(self):
        # Coalescing across --dd would silently drop a
        # queued run against a tree the caller explicitly asked for.
        info = gitinfo.describe(self.repo())
        argv = ["x"]
        self.assertNotEqual(
            gitinfo.coalesce_key(info, argv, dd="/a"),
            gitinfo.coalesce_key(info, argv, dd="/b"))

    def test_a_different_commit_is_a_different_key(self):
        d = self.repo()
        before = gitinfo.describe(d)
        with open(os.path.join(d, "f"), "w") as f:
            f.write("two\n")
        git(d, "commit", "-aqm", "two")
        self.assertNotEqual(gitinfo.coalesce_key(before, ["x"]),
                            gitinfo.coalesce_key(gitinfo.describe(d), ["x"]))

    def test_a_dirty_tree_has_no_key(self):
        d = self.repo()
        with open(os.path.join(d, "f"), "w") as f:
            f.write("two\n")
        self.assertIsNone(gitinfo.coalesce_key(gitinfo.describe(d), ["x"]))

    def test_outside_a_repo_there_is_no_key(self):
        self.assertIsNone(gitinfo.coalesce_key(gitinfo.describe(self.home), ["x"]))

    def test_a_repo_whose_git_status_fails_is_dirty(self):
        """Not knowing is not clean.

        A corrupt index makes `git status --porcelain` exit non-zero, so
        _git returns None. That has to read as dirty: coalescing a tree we
        could not inspect is how someone's uncommitted work gets dropped.
        """
        d = self.repo()
        with open(os.path.join(d, ".git", "index"), "wb") as f:
            f.write(b"not an index")
        self.assertEqual(gitinfo.describe(d)["dirty"], 1)

    def test_a_repo_with_no_commits_has_no_key(self):
        """An unborn branch: the repo resolves but rev-parse HEAD fails.

        Worth its own test because a key built over a commit that does not
        exist would be identical for every such job.
        """
        d = os.path.realpath(tempfile.mkdtemp(prefix="xcq-empty.", dir=self.home))
        git(d, "init", "-q", "-b", "main")
        git(d, "config", "user.email", "t@example.com")
        git(d, "config", "user.name", "T")
        git(d, "config", "commit.gpgsign", "false")
        info = gitinfo.describe(d)
        self.assertEqual(info["repo"], d)
        self.assertIsNone(info["commit_sha"])
        self.assertIsNone(gitinfo.coalesce_key(info, ["x"]))


def w(job_id, mode="shared", dd=None, held=False):
    return {"id": job_id, "mode": mode, "dd": dd, "held": held}


def r(mode="shared", dd=None):
    return {"mode": mode, "dd": dd}


class TestFormulaLabel(unittest.TestCase):
    """The Homebrew formula names the launchd label itself; if it drifts from
    daemon.AGENT_LABEL every client exits 69."""

    def test_the_formula_service_name_is_the_agent_label(self):
        path = os.path.join(os.path.dirname(os.path.realpath(__file__)),
                            "Formula", "xcq.rb")
        with open(path) as f:
            text = f.read()
        m = re.search(r'name macos: "([^"]+)"', text)
        self.assertIsNotNone(m)
        self.assertEqual(m.group(1), daemon.AGENT_LABEL)


class TestSched(unittest.TestCase):
    def test_an_idle_machine_grants_the_shared_queue(self):
        self.assertEqual(sched.grants([w(1), w(2)], []), [1, 2])

    def test_a_running_exclusive_grants_nothing(self):
        """Pins the conjunction of rules 1 and 3, not rule 1 alone.

        Its waiting set also has an exclusive job, so rule 3 alone gives
        the same empty answer. The sibling
        test_a_running_exclusive_blocks_a_purely_shared_queue is the one
        that isolates rule 1.
        """
        self.assertEqual(sched.grants([w(1), w(2, "exclusive")],
                                      [r("exclusive")]), [])

    def test_a_running_exclusive_blocks_a_purely_shared_queue(self):
        """Isolates rule 1 from rule 3.

        The sibling test's waiting set contains an exclusive job, so writer
        preference produces the same empty answer and masks rule 1's
        absence. With nothing exclusive waiting, only rule 1 can hold these
        two shared jobs back.
        """
        self.assertEqual(sched.grants([w(1), w(2)], [r("exclusive")]), [])

    def test_a_waiting_exclusive_blocks_new_shared(self):
        """Writer preference: this is the starvation flock cannot fix."""
        self.assertEqual(sched.grants([w(1, "exclusive"), w(2)], [r()]), [])

    def test_the_exclusive_goes_when_the_shared_set_drains(self):
        self.assertEqual(sched.grants([w(1, "exclusive"), w(2)], []), [1])

    def test_a_waiting_exclusive_blocks_shared_that_queued_first(self):
        self.assertEqual(sched.grants([w(1), w(2, "exclusive")], [r()]), [])

    def test_exclusives_are_fifo(self):
        self.assertEqual(sched.grants([w(7, "exclusive"), w(8, "exclusive")], []),
                         [7])

    def test_one_derived_data_tree_admits_one_job(self):
        got = sched.grants([w(1, dd="/t/dd"), w(2, dd="/t/dd"), w(3)], [])
        self.assertEqual(got, [1, 3])

    def test_a_tree_held_by_a_running_job_is_not_granted_again(self):
        self.assertEqual(sched.grants([w(1, dd="/t/dd")], [r(dd="/t/dd")]), [])

    def test_a_nested_job_jumps_the_writer_preference_barrier(self):
        """The deadlock rule 2 exists for.

        The parent holds the machine lock and is running; its child wants a
        derived-data lock; an exclusive job is waiting. Refuse the child and
        the parent can never finish, so the exclusive job waits forever.
        """
        got = sched.grants(
            [w(1, "exclusive"), w(2, "shared", dd="/t/dd", held=True)],
            [r("shared")],
        )
        self.assertEqual(got, [2])

    def test_a_nested_job_jumps_a_running_exclusive_too(self):
        got = sched.grants([w(2, "shared", dd="/t/dd", held=True)],
                           [r("exclusive")])
        self.assertEqual(got, [2])

    def test_a_nested_job_still_waits_for_a_busy_tree(self):
        got = sched.grants([w(2, "shared", dd="/t/dd", held=True)],
                           [r("shared", dd="/t/dd")])
        self.assertEqual(got, [])

    def test_an_exclusive_waits_for_a_nested_job_granted_this_tick(self):
        """The shared set an exclusive waits for includes this tick's grants.

        Rule 5 was already same-tick aware through taken_dd; rule 3 was not,
        and an exclusive granted beside a nested job is two jobs holding the
        machine — the nested one having skipped the lock entirely, because
        its inherited XCQ_HELD says an ancestor holds it.
        """
        got = sched.grants(
            [w(1, "exclusive"), w(2, "shared", dd="/t/dd", held=True)], [])
        self.assertEqual(got, [2])

    def test_nothing_waiting_grants_nothing(self):
        # A crash smoke test, not a guard: no change to any rule can make
        # this fail, since there is nothing in `waiting` for any rule to act
        # on.
        self.assertEqual(sched.grants([], [r()]), [])


class TestProcs(unittest.TestCase):
    """Pure predicates over a fabricated ps table — no processes, no sleeps."""

    def test_pid_started_keeps_ps_errors_off_stderr(self):
        with mock.patch.object(procs.subprocess, "run") as run:
            run.return_value = mock.Mock(returncode=1, stdout=b"")
            procs.pid_started(999999)
        self.assertIs(run.call_args.kwargs["stderr"],
                      procs.subprocess.DEVNULL)

    def table(self, *rows):
        """rows: (pid, ppid, started, command[, state]); state defaults to "S"."""
        out = {}
        for r in rows:
            pid, ppid, started, command = r[:4]
            state = r[4] if len(r) > 4 else "S"
            out[pid] = procs.Proc(pid, ppid, state, started, command)
        return out

    def test_parse_reads_pid_ppid_started_and_full_command(self):
        text = (
            "    1     0 Ss   Tue Sep  8 23:22:55 2026 /sbin/launchd\n"
            "  338     1 Ss   Tue Sep  8 23:23:25 2026 /usr/libexec/logd -x y\n"
        )
        snap = procs.parse(text)
        self.assertEqual(sorted(snap), [1, 338])
        self.assertEqual(snap[338].ppid, 1)
        self.assertEqual(snap[338].started, "Tue Sep  8 23:23:25 2026")
        self.assertEqual(snap[338].command, "/usr/libexec/logd -x y")

    def test_parse_keeps_spaces_inside_a_command(self):
        text = "  42     1 S    Tue Sep  8 23:22:55 2026 /bin/sh -c 'a  b'\n"
        self.assertEqual(procs.parse(text)[42].command, "/bin/sh -c 'a  b'")

    def test_parse_ignores_a_malformed_line_rather_than_raising(self):
        text = "garbage\n  42     1 S    Tue Sep  8 23:22:55 2026 /bin/sh\n"
        self.assertEqual(sorted(procs.parse(text)), [42])

    def test_ancestry_walks_to_the_root(self):
        snap = self.table((1, 0, "t0", "launchd"), (2, 1, "t1", "wrapper"),
                          (3, 2, "t2", "job"))
        self.assertEqual(procs.ancestry(3, snap), [3, 2, 1])

    def test_ancestry_survives_a_cycle(self):
        # Not producible by a real kernel; a parsed table must not hang on it.
        snap = self.table((5, 6, "t", "a"), (6, 5, "t", "b"))
        self.assertEqual(sorted(procs.ancestry(5, snap)), [5, 6])

    def test_ancestry_of_an_unknown_pid_is_just_itself(self):
        self.assertEqual(procs.ancestry(99, self.table()), [99])

    def test_owner_of_finds_the_turn_whose_wrapper_is_an_ancestor(self):
        snap = self.table((1, 0, "t0", "launchd"), (10, 1, "w", "xcq exec"),
                          (11, 10, "j", "xcodebuild test"))
        self.assertEqual(procs.owner_of(11, snap, {(10, "w"): 7}), 7)

    def test_owner_of_refuses_a_recycled_pid(self):
        """The identity is (pid, started). A pid reused by an unrelated
        process must not inherit the dead turn's ownership."""
        snap = self.table((1, 0, "t0", "launchd"), (10, 1, "LATER", "someone"),
                          (11, 10, "j", "xcodebuild test"))
        self.assertIsNone(procs.owner_of(11, snap, {(10, "w"): 7}))

    def test_owner_of_returns_none_for_a_stranger(self):
        snap = self.table((1, 0, "t0", "launchd"),
                          (20, 1, "s", "xcodebuild test -scheme Other"))
        self.assertIsNone(procs.owner_of(20, snap, {(10, "w"): 7}))

    def test_descendants_of_reaches_a_grandchild(self):
        snap = self.table((1, 0, "t0", "launchd"), (10, 1, "w", "wrapper"),
                          (11, 10, "j", "job"), (12, 11, "g", "grandchild"))
        self.assertEqual(sorted(procs.descendants_of(10, "w", snap)), [11, 12])

    def test_descendants_of_excludes_the_wrapper_itself(self):
        snap = self.table((1, 0, "t0", "launchd"), (10, 1, "w", "wrapper"))
        self.assertEqual(procs.descendants_of(10, "w", snap), [])

    def test_descendants_of_a_recycled_wrapper_pid_is_empty(self):
        snap = self.table((1, 0, "t0", "launchd"), (10, 1, "LATER", "someone"),
                          (11, 10, "j", "job"))
        self.assertEqual(procs.descendants_of(10, "w", snap), [])

    def test_descendants_of_a_zombie_wrapper_reaches_its_live_child(self):
        """`descendants_of` must look past a dead wrapper: refusing to
        (`if not alive(...): return []`) would make it useless for its one
        caller that needs this -- `daemon.dead_turn_reason`'s predicate 2
        asks exactly this question about a wrapper it already believes is
        dead. The identity (pid, started) matches exactly here, and the
        wrapper being a zombie of itself (rather than a recycled pid) must
        not stop its live child from being found."""
        snap = self.table((1, 0, "t0", "launchd"),
                          (10, 1, "w", "wrapper", "Z"), (11, 10, "j", "job"))
        self.assertEqual(procs.descendants_of(10, "w", snap), [11])

    def test_descendants_of_a_zombie_wrapper_with_no_children_is_empty(self):
        snap = self.table((1, 0, "t0", "launchd"),
                          (10, 1, "w", "wrapper", "Z"))
        self.assertEqual(procs.descendants_of(10, "w", snap), [])

    def test_ui_shaped_matches_a_test_run_a_runner_and_the_simulator(self):
        for command in (
            "/Applications/Xcode.app/.../xcodebuild test -scheme X",
            "/Applications/Xcode.app/.../xcodebuild test-without-building -x",
            "/path/AppUITests-Runner.app/.../XCTRunner",
            "/Applications/Xcode.app/Contents/Developer/Applications/"
            "Simulator.app/Contents/MacOS/Simulator",
        ):
            self.assertTrue(procs.is_ui_shaped(
                procs.Proc(1, 0, "S", "t", command)), command)

    def test_ui_shaped_does_not_match_a_plain_build(self):
        """A foreign build never touches the window server. It is load, not a
        collision, and treating it as one would starve the exclusive slot."""
        for command in (
            "/Applications/Xcode.app/.../xcodebuild build -scheme X",
            "/Applications/Xcode.app/.../xcodebuild build-for-testing -x",
            "/usr/bin/swift build",
            "/bin/sh -c 'echo not a test'",
        ):
            self.assertFalse(procs.is_ui_shaped(
                procs.Proc(1, 0, "S", "t", command)), command)

    def test_ui_shaped_does_not_match_an_unrelated_command_mentioning_both_words(self):
        """xcodebuild and test as separate argv tokens, not substrings: a
        grep invocation that merely mentions both words is not a build."""
        for command in (
            "/usr/bin/grep -r xcodebuild test/",
            "/usr/bin/grep xcodebuild testresults.log",
        ):
            self.assertFalse(procs.is_ui_shaped(
                procs.Proc(1, 0, "S", "t", command)), command)

    def test_ui_shaped_exempts_xcqs_own_cli_invocation(self):
        """A waiting `xcq run --exclusive -- xcodebuild test ...` client's
        own argv literally contains "xcodebuild" and "test" as trailing
        arguments describing what it will eventually run, not what it
        currently is. Treating it as UI-shaped makes it detect itself as a
        stranger and wait on itself forever (an exclusive run without a
        --wait-timeout would never start)."""
        command = ("/opt/x/bin/xcq run --exclusive --dd /d"
                   " --label gate -- /usr/bin/xcodebuild"
                   " test-without-building -project P -scheme S")
        self.assertFalse(procs.is_ui_shaped(
            procs.Proc(1, 0, "S", "t", command)), command)

    def test_ui_shaped_requires_runner_fragments_to_look_like_a_path(self):
        """A bare "-Runner" substring anywhere in a command must not
        match: a shell whose snapshot-restore command merely contains
        "-Runner", with no path or bundle around it, would otherwise be
        flagged as a UI run."""
        for command in (
            "/bin/zsh -c source /home/x/.claude/shell-snapshots/"
            "snapshot-zsh-1788902701606-Runner.sh",
            "/bin/echo XCTRunner",
        ):
            self.assertFalse(procs.is_ui_shaped(
                procs.Proc(1, 0, "S", "t", command)), command)

    def test_ui_shaped_matches_the_app_under_test_out_of_a_products_tree(self):
        """The app under test itself counts, not only `XCTRunner`, a
        `-Runner`-suffixed bundle and `Simulator.app`: a killed XCUI run
        can leave several launches of the app behind, and
        `daemon.strangers` is the backstop for a fully-reaped wrapper with
        a live orphan, so an orphan it cannot see is an exclusive turn
        granted beside live UI work. The command is shaped like a real
        launch, path shortened."""
        command = (
            "/home/x/.build/dd/Build/Products/Debug/Example.app/Contents/"
            "MacOS/Example -uiTestFixture threeSongs"
            " -ApplePersistenceIgnoreState YES")
        self.assertTrue(procs.is_ui_shaped(
            procs.Proc(1, 0, "S", "t", command)), command)

    def test_ui_shaped_does_not_match_an_ordinary_installed_app(self):
        """The false-positive direction is the dangerous one for the
        app-under-test branch, and it is the opposite of every other
        exemption in this predicate: a match here occupies the machine's
        exclusive slot for the matched process's whole lifetime, so "any
        .app" would starve every exclusive job for as long as Safari is
        open."""
        for command in (
            "/Applications/Safari.app/Contents/MacOS/Safari",
            "/System/Applications/Mail.app/Contents/MacOS/Mail",
            "/home/x/Applications/Editor.app/Contents/MacOS/Editor",
            "/Applications/Xcode.app/Contents/MacOS/Xcode",
        ):
            self.assertFalse(procs.is_ui_shaped(
                procs.Proc(1, 0, "S", "t", command)), command)

    def test_ui_shaped_needs_build_and_products_as_adjacent_segments(self):
        """"Built by Xcode" is the whole safety key, so it is checked as
        two adjacent path segments rather than as words anywhere in the
        string -- a directory merely called `build`, or one called
        `Products` somewhere else entirely, is not a derived-data products
        tree."""
        for command in (
            "/home/x/build/Debug/Example.app/Contents/MacOS/Example",
            "/home/x/Products/Build/Debug/Example.app/Contents/MacOS/Example",
            "/Applications/Build/x/Products/Example.app/Contents/MacOS/Example",
        ):
            self.assertFalse(procs.is_ui_shaped(
                procs.Proc(1, 0, "S", "t", command)), command)

    def test_ui_shaped_needs_the_executable_to_be_the_last_path_segment(self):
        """A path handed to another tool as an argument is not a process
        running from that bundle. The `-Runner` branch has the same
        tightening, for the same reason."""
        for command in (
            "/usr/bin/grep -r x /d/Build/Products/Debug/F.app/Contents/MacOS/",
            "/bin/ls /d/Build/Products/Debug/F.app/Contents/MacOS/F/more",
        ):
            self.assertFalse(procs.is_ui_shaped(
                procs.Proc(1, 0, "S", "t", command)), command)

    def test_started_epoch_parses_ps_lstart_and_guards_everything_else(self):
        """One parser for the fixed-width ctime field, shared by the age
        arithmetic in `status` and the "cannot predate the turn" filter in
        the reaper. The single-digit day is space-padded by `ps`."""
        self.assertEqual(
            procs.started_epoch("Wed Sep  9 10:00:00 2026"),
            time.mktime(time.strptime("Wed Sep 9 10:00:00 2026",
                                      "%a %b %d %H:%M:%S %Y")))
        for bad in ("", None, "not a date", 17):
            self.assertIsNone(procs.started_epoch(bad), bad)

    def test_alive_is_false_for_an_absent_pid(self):
        self.assertFalse(procs.alive(10, "w", self.table()))

    def test_alive_is_false_for_a_recycled_pid(self):
        snap = self.table((10, 1, "LATER", "someone"))
        self.assertFalse(procs.alive(10, "w", snap))

    def test_alive_is_false_for_a_zombie(self):
        snap = self.table((10, 1, "w", "wrapper", "Z"))
        self.assertFalse(procs.alive(10, "w", snap))

    def test_alive_is_true_for_the_same_pid_and_start_time(self):
        snap = self.table((10, 1, "w", "wrapper"))
        self.assertTrue(procs.alive(10, "w", snap))


class TestOwnedByTurn(unittest.TestCase):
    """The reaping target set: ancestry OR the XCQ_TURN marker -- both
    halves of the definition of ownership, not just one.

    The marker half is not optional: `run_claimed` reaps in its `finally`,
    which runs only after the job has exited, and a process's children are
    reparented to pid 1 at their parent's `exit()`. So at the one moment
    this function is called, the `setsid` escapee that `locks.spawn`'s
    killpg misses already has ppid 1 and no chain back to the wrapper; only
    the `XCQ_TURN` in its environment (visible in `ps eww`) ties it to the
    turn."""

    def table(self, *rows):
        out = {}
        for r in rows:
            pid, ppid, started, command = r[:4]
            state = r[4] if len(r) > 4 else "S"
            out[pid] = procs.Proc(pid, ppid, state, started, command)
        return out

    WRAPPER_STARTED = "Wed Sep  9 10:00:00 2026"
    LATER = "Wed Sep  9 10:00:05 2026"
    EARLIER = "Wed Sep  9 09:59:00 2026"

    def test_ancestry_alone_finds_a_live_descendant(self):
        snap = self.table((1, 0, "t0", "launchd"),
                          (10, 1, self.WRAPPER_STARTED, "xcq exec 3"),
                          (11, 10, self.LATER, "/usr/bin/caffeinate -w 10"))
        owned = procs.owned_by_turn(3, 10, self.WRAPPER_STARTED, snap,
                                    read_marker=lambda pid: None)
        self.assertEqual(owned, {11: self.LATER})

    def test_the_marker_reaches_an_orphan_ancestry_cannot(self):
        """The setsid escapee, in the state it is actually in by the time
        the reaper runs: reparented to pid 1, so its chain no longer
        reaches the wrapper, but still carrying the turn id this wrapper
        put in its environment at exec."""
        snap = self.table((1, 0, "t0", "launchd"),
                          (10, 1, self.WRAPPER_STARTED, "xcq exec 3"),
                          (99, 1, self.LATER, "/usr/bin/python3 -c sleep"))
        owned = procs.owned_by_turn(3, 10, self.WRAPPER_STARTED, snap,
                                    read_marker=lambda pid: 3)
        self.assertEqual(owned, {99: self.LATER})

    def test_a_marked_orphans_own_children_come_with_it(self):
        """Killing the root and leaving the subtree behind is a half-reap:
        the children are neither pid-1-rooted nor necessarily readable by
        `ps eww` themselves, so they are reached by plain ancestry from an
        orphan already proved ours."""
        snap = self.table((1, 0, "t0", "launchd"),
                          (10, 1, self.WRAPPER_STARTED, "xcq exec 3"),
                          (99, 1, self.LATER, "/usr/bin/python3 -c sleep"),
                          (100, 99, self.LATER, "/bin/sleep 30"))
        owned = procs.owned_by_turn(
            3, 10, self.WRAPPER_STARTED, snap,
            read_marker=lambda pid: 3 if pid == 99 else None)
        self.assertEqual(sorted(owned), [99, 100])

    def test_another_turns_marker_is_not_claimed(self):
        """`XCQ_TURN` is inherited at exec, so a live process can be
        wearing some *other* turn's id: another queue's turn, or -- in a
        nested run -- the inner wrapper itself and the children the inner
        wrapper starts itself (such as its `caffeinate`), which still carry
        the outer id. Only the inner *job's* processes are re-marked:
        `run_claimed` overwrites the variable with the inner job id for
        everything the inner job starts. A reaper that matched any marker
        at all rather than this turn's would kill a live sibling turn's
        work on the way out."""
        snap = self.table((1, 0, "t0", "launchd"),
                          (10, 1, self.WRAPPER_STARTED, "xcq exec 3"),
                          (99, 1, self.LATER, "/usr/bin/python3 -c sleep"))
        owned = procs.owned_by_turn(3, 10, self.WRAPPER_STARTED, snap,
                                    read_marker=lambda pid: 4)
        self.assertEqual(owned, {})

    def test_a_process_older_than_the_turn_is_never_consulted(self):
        """The narrowing filter, and the property that makes it safe: the
        marker is placed in the environment at exec by this very wrapper,
        so nothing carrying it can predate the wrapper. A `read_marker`
        that lies "yes, mine" about every pid must still not reach a
        process that was already running."""
        snap = self.table((1, 0, "t0", "launchd"),
                          (10, 1, self.WRAPPER_STARTED, "xcq exec 3"),
                          (50, 1, self.EARLIER, "/usr/sbin/some-daemon"))
        owned = procs.owned_by_turn(3, 10, self.WRAPPER_STARTED, snap,
                                    read_marker=lambda pid: 3)
        self.assertEqual(owned, {})

    def test_a_recycled_wrapper_pid_owns_nothing(self):
        """The identity is (pid, started) here as everywhere else: a
        wrapper pid handed to an unrelated process must not let this turn
        claim -- and then kill -- that process's children."""
        snap = self.table((1, 0, "t0", "launchd"),
                          (10, 1, "Wed Sep  9 11:00:00 2026", "someone else"),
                          (11, 10, self.LATER, "its child"))
        owned = procs.owned_by_turn(3, 10, self.WRAPPER_STARTED, snap,
                                    read_marker=lambda pid: None)
        self.assertEqual(owned, {})


class TestReapTurn(TempHome):
    """The only code in this project that kills a process it did not start
    in the line above. Every test here fabricates both the process table
    and the identity re-check, so nothing real is ever signalled."""

    WRAPPER_STARTED = "Wed Sep  9 10:00:00 2026"
    CHILD_STARTED = "Wed Sep  9 10:00:05 2026"

    def snap(self, *, daemon_is_a_descendant=False):
        rows = {
            1: procs.Proc(1, 1, "S", "t0", "/sbin/launchd"),
            10: procs.Proc(10, 1, "S", self.WRAPPER_STARTED, "/x/xcq exec 3"),
            11: procs.Proc(11, 10, "S", self.CHILD_STARTED,
                           "/x/xcodebuild test -scheme S"),
            12: procs.Proc(12, 10 if daemon_is_a_descendant else 1, "S",
                           self.CHILD_STARTED,
                           "/Applications/Xcode.app/x/testmanagerd"),
            13: procs.Proc(13, 10 if daemon_is_a_descendant else 1, "S",
                           self.CHILD_STARTED,
                           "/Library/x/CoreSimulatorService"),
        }
        return rows

    def reap(self, snap, *, alive_after_term=(), record=None):
        """Run reap_turn against a fabricated table.

        `procs.pid_started` is the identity re-check `signal_if_still`
        makes before every signal, so it has to be fabricated too --
        otherwise these pids are simply absent from the real process table
        and nothing would ever be signalled, which would make every
        assertion below pass for the wrong reason.
        """
        signalled = record if record is not None else []
        # Per-pid, not one global flag. A single "termed" boolean flipped
        # on the first SIGTERM would make `pid_started` answer None for
        # every *other* target from then on, so `signal_if_still` would
        # skip them and test_the_reaper_never_signals_a_shared_daemon
        # would pass even with the skip list deleted.
        termed = set()

        def fake_started(pid):
            if pid in termed and pid not in alive_after_term:
                return None
            proc = snap.get(pid)
            return None if proc is None else proc.started

        def fake_kill(pid, sig):
            signalled.append((pid, sig))
            if sig == signal.SIGTERM:
                termed.add(pid)

        with mock.patch.object(runner.procs, "snapshot", lambda: snap), \
                mock.patch.object(runner.procs, "pid_started", fake_started), \
                mock.patch.object(runner.procs, "env_turn_of",
                                  lambda pid: None), \
                mock.patch.object(runner.os, "kill", fake_kill):
            return runner.reap_turn(3, 10, self.WRAPPER_STARTED), signalled

    def test_the_reaper_never_signals_a_shared_daemon(self):
        """testmanagerd and CoreSimulatorService are launchd-owned and
        shared by every run on the machine. Killing one is not cleanup; it is
        restarting shared infrastructure under whoever else is using it.

        The fixture deliberately makes both of them *descendants of the
        wrapper*, which they never are in reality (both are launchd's own
        children). That is the only way this assertion can prove anything:
        with the real topology the ownership walk already excludes them,
        so the skip list could be deleted and the test would still pass.
        Here the walk genuinely claims them and the belt is the only thing
        holding them back."""
        returned, signalled = self.reap(
            self.snap(daemon_is_a_descendant=True))
        self.assertEqual(returned, [11])
        self.assertEqual([pid for pid, _ in signalled], [11])

    def test_the_reaper_terms_the_turns_own_descendant(self):
        returned, signalled = self.reap(self.snap())
        self.assertEqual(returned, [11])
        self.assertEqual(signalled, [(11, signal.SIGTERM)])

    def test_a_survivor_of_the_grace_is_killed(self):
        """TERM first -- a process holding a derived-data tree deserves to
        unwind -- but one that ignores it is exactly the kind that must
        not outlive its lock."""
        with mock.patch.object(runner, "reap_grace", lambda: 0.05):
            returned, signalled = self.reap(self.snap(),
                                            alive_after_term=(11,))
        self.assertEqual(returned, [11])
        self.assertEqual(signalled,
                         [(11, signal.SIGTERM), (11, signal.SIGKILL)])

    def test_a_pid_recycled_between_the_snapshot_and_the_kill_is_spared(self):
        """The target set comes from a `ps` snapshot, which is not atomic.
        If the process exits and its pid is handed to something unrelated
        before the signal, the identity re-check must refuse -- signalling
        a bare pid is how a reaper kills a stranger's process."""
        snap = self.snap()
        with mock.patch.object(runner.procs, "snapshot", lambda: snap), \
                mock.patch.object(runner.procs, "pid_started",
                                  lambda pid: "Wed Sep  9 10:30:00 2026"), \
                mock.patch.object(runner.procs, "env_turn_of",
                                  lambda pid: None), \
                mock.patch.object(
                    runner.os, "kill",
                    side_effect=lambda *a: self.fail(
                        "os.kill(%r) must not be called" % (a,))):
            self.assertEqual(runner.reap_turn(3, 10, self.WRAPPER_STARTED),
                             [])

    def test_a_pid_recycled_before_the_escalation_is_not_killed(self):
        """The wider half of the same window, and the reason the identity
        is re-checked before the KILL and not only once at the start: the
        KILL is separated from the snapshot by the whole grace, and a
        process exiting during the grace is the TERM's *expected*
        outcome -- which is exactly when its pid becomes available for
        reuse.

        The grace is fabricated to zero so control reaches the escalation
        with the poll loop bypassed entirely. That is deliberate: with a
        real grace the poll would notice the identity change and return
        before the KILL, so the test would pass whether or not the
        escalation re-checks anything."""
        snap = self.snap()
        sent = []
        termed = set()

        def fake_started(pid):
            if pid in termed:
                return "Wed Sep  9 10:30:00 2026"   # somebody else now
            return snap[pid].started

        def fake_kill(pid, sig):
            sent.append((pid, sig))
            termed.add(pid)

        with mock.patch.object(runner, "reap_grace", lambda: 0.0), \
                mock.patch.object(runner.procs, "snapshot", lambda: snap), \
                mock.patch.object(runner.procs, "pid_started",
                                  fake_started), \
                mock.patch.object(runner.procs, "env_turn_of",
                                  lambda pid: None), \
                mock.patch.object(runner.os, "kill", fake_kill):
            runner.reap_turn(3, 10, self.WRAPPER_STARTED)
        self.assertEqual(sent, [(11, signal.SIGTERM)])

    def test_a_wrapper_absent_from_its_own_snapshot_reaps_nothing(self):
        """Nothing can be attributed to a turn whose identity is unknown,
        and guessing would mean signalling on a weaker basis than
        ownership."""
        snap = {1: procs.Proc(1, 1, "S", "t0", "/sbin/launchd")}
        with mock.patch.object(runner.procs, "snapshot", lambda: snap), \
                mock.patch.object(
                    runner.os, "kill",
                    side_effect=lambda *a: self.fail(
                        "os.kill(%r) must not be called" % (a,))):
            self.assertEqual(runner.reap_turn(3, 10), [])

    def test_the_grace_is_derived_from_the_poll_and_adds_no_knob(self):
        """The timeout set is closed. Ten polls is 2.0s at the default,
        the same budget `locks._wait_briefly` already gives the
        process-group kill in this same release path."""
        self.assertEqual(runner.reap_grace(), locks.POLL_SECONDS * 10)


class TestProcsLive(unittest.TestCase):
    """The one property that matters for pid_started: it must agree with
    the whole-table reading for the same process. Everything else about
    procs.py is tested pure, against a fabricated table (TestProcs, above)
    — this is the one seam where a targeted `ps` and a whole-table `ps`
    have to answer the same question about the real process table, and
    only a live process can check that they actually do.
    """

    def test_pid_started_agrees_with_a_whole_table_snapshot(self):
        self.assertEqual(procs.pid_started(os.getpid()),
                         procs.started_of(os.getpid(), procs.snapshot()))


class TestMarkerOwnership(TempHome):
    """`env_turn_of` and `owner_of`'s marker fallback. TempHome costs nothing
    here (no XCQ_HOME is touched) but keeps every test's real child processes
    from ever leaking XCQ_TURN into a suite that runs after it."""

    def test_an_orphaned_grandchild_is_owned_by_its_marker(self):
        """Ancestry cannot see this -- but not because `setsid` re-parents
        anything. It does not: a `setsid` child's ppid stays its parent for
        as long as that parent is alive. The real mechanism is `locks.spawn`
        setsid-ing the job, and a job that then daemonizes -- an intermediate
        that starts a setsid grandchild and immediately exits -- orphans that
        grandchild to pid 1 once the kernel reparents it, so the wrapper is
        no longer in its chain. The inherited XCQ_TURN survives that.

        `owners` is keyed by a *live* wrapper pid here (not an empty
        `{}`), and a plain, non-orphaned
        sibling of the same wrapper is asserted to resolve by ancestry
        alone -- with no marker involved -- so the ancestry half of this
        fixture is not moot either.
        """
        turn = 7
        env = dict(os.environ, XCQ_TURN=str(turn))
        wrapper_script = (
            "import os, subprocess, sys, time\n"
            # A normal, non-orphaned child: its ppid is this process (the
            # wrapper) for as long as both are alive.
            "normal = subprocess.Popen(['/usr/bin/python3', '-c',\n"
            "    'import time; time.sleep(10)'])\n"
            "sys.stdout.write(str(normal.pid) + chr(10)); sys.stdout.flush()\n"
            # An intermediate that starts a setsid grandchild, then exits
            # immediately -- which is what orphans the grandchild to pid 1.
            "intermediate_script = (\n"
            "    'import os, subprocess, sys\\n'\n"
            "    \"gc = subprocess.Popen(['/usr/bin/python3', '-c',\\n\"\n"
            "    \"    'import sys, time; sys.stdout.write(chr(49) + chr(10)); \"\n"
            "    \"sys.stdout.flush(); time.sleep(10)'],\\n\"\n"
            "    '    preexec_fn=os.setsid, stdout=subprocess.PIPE)\\n'\n"
            "    'sys.stdout.write(str(gc.pid) + chr(10)); sys.stdout.flush()\\n'\n"
            "    'gc.stdout.readline()\\n'\n"
            "    'sys.exit(0)\\n'\n"
            ")\n"
            "intermediate = subprocess.Popen(\n"
            "    ['/usr/bin/python3', '-c', intermediate_script],\n"
            "    stdout=subprocess.PIPE)\n"
            "sys.stdout.write(intermediate.stdout.readline().decode())\n"
            "sys.stdout.flush()\n"
            "intermediate.stdout.close()\n"
            "intermediate.wait()\n"
            "time.sleep(10)\n"
        )
        wrapper = subprocess.Popen(["/usr/bin/python3", "-c", wrapper_script],
                                   env=env, stdout=subprocess.PIPE)
        normal_pid = gc_pid = None
        try:
            normal_pid = int(wrapper.stdout.readline().strip())
            gc_pid = int(wrapper.stdout.readline().strip())

            # The intermediate's exit (and the kernel's reparenting of its
            # child to pid 1) races the two stdout lines above -- poll for
            # it rather than assume it has already happened.
            ppid = None
            deadline = time.time() + 2.0
            while time.time() < deadline:
                out = subprocess.run(
                    ["/bin/ps", "-o", "ppid=", "-p", str(gc_pid)],
                    stdout=subprocess.PIPE).stdout.decode().strip()
                if out == "1":
                    ppid = out
                    break
                time.sleep(0.05)
            self.assertEqual(ppid, "1", "grandchild was never orphaned")

            snap = procs.snapshot()
            wrapper_started = procs.started_of(wrapper.pid, snap)
            owners = {(wrapper.pid, wrapper_started): turn}

            # The ancestry half is not moot: it resolves the non-orphaned
            # sibling on its own, no marker needed.
            self.assertEqual(procs.owner_of(normal_pid, snap, owners), turn)

            # Ancestry cannot see the orphan; the marker can.
            self.assertIsNone(procs.owner_of(gc_pid, snap, owners))
            self.assertEqual(
                procs.owner_of(gc_pid, snap, owners, marker=True), turn)
        finally:
            for pid in (gc_pid, normal_pid):
                if pid is not None:
                    try:
                        os.kill(pid, 9)
                    except ProcessLookupError:
                        pass
            wrapper.stdout.close()
            wrapper.kill()
            wrapper.wait()

    def test_env_turn_of_is_none_without_the_marker(self):
        child = subprocess.Popen(["/bin/sleep", "5"],
                                 env={k: v for k, v in os.environ.items()
                                      if k != "XCQ_TURN"})
        try:
            self.assertIsNone(procs.env_turn_of(child.pid))
        finally:
            child.kill()
            child.wait()

    def test_env_turn_of_is_none_for_an_unknown_pid(self):
        self.assertIsNone(procs.env_turn_of(999999))

    def test_ancestry_wins_over_the_marker(self):
        """An owner found by ancestry is not second-guessed: the marker is a
        fallback for what ancestry cannot see, not a competing authority.

        `env_turn_of` is mocked to a turn (99) that disagrees with the one
        ancestry finds (3), and asserted never even called. Without both of
        those, an implementation that checks the marker before ancestry,
        but still falls through to ancestry when the marker is empty, would
        pass: a bare fixture pid like 11 is not a real process, so an
        unmocked `env_turn_of(11)` reads the real process table, almost
        always finds no XCQ_TURN there either, and falls through to the same
        ancestry answer for the wrong reason. Mocking a *disagreeing* value
        is what makes a wrong-order implementation return something other
        than 3.
        """
        snap = {10: procs.Proc(10, 1, "S", "w", "wrapper"),
                11: procs.Proc(11, 10, "S", "j", "job")}
        with mock.patch.object(procs, "env_turn_of",
                               return_value=99) as marker:
            self.assertEqual(
                procs.owner_of(11, snap, {(10, "w"): 3}, marker=True), 3)
            marker.assert_not_called()

    def test_marker_rejects_a_turn_id_no_longer_live(self):
        """`env_turn_of` is inert for the processes this project actually
        cares about (see its own docstring), but should it ever work for
        them, an inherited XCQ_TURN
        naming a *retired* turn must not resurrect that id as this orphan's
        owner. `owners` here is the live set (turn_owners never includes a
        terminal row) and does not contain 7 -- the marker must be refused,
        not trusted outright.
        """
        with mock.patch.object(procs, "env_turn_of", return_value=7):
            self.assertIsNone(
                procs.owner_of(999, {}, {(1, "w"): 42}, marker=True))

    def test_marker_accepts_a_turn_id_that_is_still_live(self):
        with mock.patch.object(procs, "env_turn_of", return_value=42):
            self.assertEqual(
                procs.owner_of(999, {}, {(1, "w"): 42}, marker=True), 42)


UNLOCKED = (
    '      "IOConsoleUsers" = ({"kCGSSessionOnConsoleKey"=Yes,'
    '"kCGSessionLoginDoneKey"=Yes,"kCGSSessionUserNameKey"="someone",'
    '"kCGSSessionUserIDKey"=501})\n'
)
LOCKED = (
    '      "IOConsoleUsers" = ({"kCGSSessionOnConsoleKey"=Yes,'
    '"CGSSessionScreenIsLocked"=Yes,"kCGSSessionUserNameKey"="someone",'
    '"kCGSSessionUserIDKey"=501})\n'
)


class TestSession(unittest.TestCase):
    def test_an_unlocked_session_has_no_lock_key(self):
        self.assertIs(session.parse_screen_locked(UNLOCKED), False)

    def test_a_locked_session_is_locked(self):
        self.assertIs(session.parse_screen_locked(LOCKED), True)

    def test_no_console_session_is_unknown(self):
        self.assertIsNone(session.parse_screen_locked("nothing useful here\n"))

    def test_the_console_session_decides_not_a_switched_out_one(self):
        text = (
            '      "IOConsoleUsers" = ({"kCGSSessionOnConsoleKey"=Yes,'
            '"kCGSSessionUserIDKey"=501},{"kCGSSessionOnConsoleKey"=No,'
            '"CGSSessionScreenIsLocked"=Yes,"kCGSSessionUserIDKey"=502})\n'
        )
        self.assertIs(session.parse_screen_locked(text), False)

    def test_either_published_spelling_of_the_lock_key_is_read(self):
        text = (
            '      "IOConsoleUsers" = ({"kCGSSessionOnConsoleKey"=Yes,'
            '"kCGSSessionScreenIsLockedKey"=Yes})\n'
        )
        self.assertIs(session.parse_screen_locked(text), True)

    def test_no_session_owns_the_console(self):
        text = ('      "IOConsoleUsers" = ({"kCGSSessionOnConsoleKey"=No,'
                '"kCGSSessionUserIDKey"=502})\n')
        self.assertIsNone(session.parse_screen_locked(text))

    def test_the_lid_is_open(self):
        self.assertIs(session.parse_lid_closed('  "AppleClamshellState" = No\n'),
                      False)

    def test_the_lid_is_shut(self):
        self.assertIs(session.parse_lid_closed('  "AppleClamshellState" = Yes\n'),
                      True)

    def test_a_desktop_has_no_lid(self):
        self.assertIsNone(session.parse_lid_closed(""))

    def test_the_live_probes_do_not_raise(self):
        """Smoke test only — does not raise on whatever this host answers.

        This is not a correctness guard: assertIn(x, (True, False, None)) is
        true of every value either function can return, so it only verifies
        the probes do not crash when they invoke ioreg. The fixture-based
        tests above guard the parsing logic.
        """
        self.assertIn(session.screen_locked(), (True, False, None))
        self.assertIn(session.lid_closed(), (True, False, None))


class TestTransitions(TempHome):
    def job(self, conn, **over):
        fields = dict(mode="shared", kind="run", argv=["/bin/true"],
                      cwd="/tmp", label="true")
        fields.update(over)
        return db.enqueue(conn, **fields)

    def test_grant_then_claim(self):
        conn = db.connect()
        job_id = self.job(conn)
        db.grant(conn, job_id)
        self.assertEqual(db.get(conn, job_id)["state"], "granted")
        self.assertTrue(db.claim(conn, job_id, 4242, "S1"))
        row = db.get(conn, job_id)
        self.assertEqual(row["state"], "running")
        self.assertEqual(row["wrapper_pid"], 4242)

    def test_a_second_claim_fails(self):
        """Two wrappers must never both think they own one turn."""
        conn = db.connect()
        job_id = self.job(conn)
        db.grant(conn, job_id)
        self.assertTrue(db.claim(conn, job_id, 1, "S1"))
        self.assertFalse(db.claim(conn, job_id, 2, "S2"))

    def test_claiming_a_revoked_grant_fails(self):
        conn = db.connect()
        job_id = self.job(conn)
        db.grant(conn, job_id)
        db.revoke(conn, job_id)
        self.assertEqual(db.get(conn, job_id)["state"], "waiting")
        self.assertFalse(db.claim(conn, job_id, 1, "S1"))

    def test_revoke_clears_both_halves_of_the_wrapper_identity(self):
        """The pair should stay symmetric on revoke's own terms, not by
        leaning on turn_owners' `wrapper_pid IS NOT NULL` gating: a stale
        wrapper_started left behind after wrapper_pid is cleared would be a
        half-identity sitting in the row, waiting for the gating to be the
        only thing standing between it and being mistaken for a real one.
        """
        conn = db.connect()
        job_id = self.job(conn)
        db.grant(conn, job_id)
        db.record_wrapper(conn, job_id, 111, "S1")
        db.revoke(conn, job_id)
        row = db.get(conn, job_id)
        self.assertIsNone(row["wrapper_pid"])
        self.assertIsNone(row["wrapper_started"])

    def test_finish_records_the_exit_code(self):
        conn = db.connect()
        job_id = self.job(conn)
        db.grant(conn, job_id)
        db.claim(conn, job_id, os.getpid(), "S1")
        self.assertEqual(db.finish(conn, job_id, 3), "done")
        row = db.get(conn, job_id)
        self.assertEqual((row["state"], row["exit_code"]), ("done", 3))

    def test_a_cancelled_job_finishes_cancelled(self):
        conn = db.connect()
        job_id = self.job(conn)
        conn.execute("UPDATE jobs SET cancel_requested=1 WHERE id=?", (job_id,))
        db.grant(conn, job_id)
        db.claim(conn, job_id, os.getpid(), "S1")
        self.assertEqual(db.finish(conn, job_id, 143), "cancelled")

    def test_run_claimed_runs_the_job_and_takes_the_lock(self):
        conn = db.connect()
        job_id = self.job(conn, argv=["/bin/sh", "-c", "exit 7"])
        db.grant(conn, job_id)
        db.claim(conn, job_id, os.getpid(), "S1")
        rc = runner.run_claimed(conn, db.get(conn, job_id), caffeinate=False)
        self.assertEqual(rc, 7)
        self.assertEqual(locks.probe("machine"), "free")

    def test_run_claimed_passes_held_locks_down(self):
        conn = db.connect()
        job_id = self.job(conn, argv=[
            "/bin/sh", "-c", 'printf "%s" "$XCQ_HELD" > ' + self.home + "/held"])
        db.grant(conn, job_id)
        db.claim(conn, job_id, os.getpid(), "S1")
        runner.run_claimed(conn, db.get(conn, job_id), caffeinate=False)
        with open(self.home + "/held") as f:
            held = json.load(f)
        self.assertEqual(held[locks.lock_root()]["machine"], "shared")

    def test_the_lock_is_held_while_the_job_runs(self):
        """The claim the whole design rests on: flock is held for the job's life.

        Only the child can see this. "free afterwards" is equally true of a
        job that never locked anything, so a probe after the job exits would
        pass with the acquisition deleted.
        """
        conn = db.connect()
        repo = os.path.dirname(os.path.realpath(__file__))
        seen = os.path.join(self.home, "seen")
        job_id = self.job(conn, mode="exclusive", dd=os.path.join(self.home, "dd"),
                          argv=[sys.executable, "-c",
            "import json, os, sys; sys.path.insert(0, %r)\n"
            "from xcqlib import locks\n"
            "json.dump({'machine': locks.probe('machine'),\n"
            "           'dd': locks.probe(locks.dd_lock_name(%r)[0]),\n"
            "           'turn': os.environ.get('XCQ_TURN'),\n"
            "           'held': json.loads(os.environ['XCQ_HELD']),\n"
            "           'cwd': os.getcwd()}, open(%r, 'w'))"
            % (repo, os.path.join(self.home, "dd"), seen)], cwd=self.home)
        db.grant(conn, job_id)
        db.claim(conn, job_id, os.getpid(), "S1")
        env = dict(os.environ)
        env["XCQ_HELD"] = json.dumps({"/some/other/root": {"machine": "shared"}})
        # A stale value from the caller's own environment:
        # run_claimed must overwrite this with the job's own turn id, not
        # merely inherit (or scrub) whatever the caller happened to be
        # carrying.
        env["XCQ_TURN"] = "17"
        # The only exclusive `run_claimed` in this suite, so the only one
        # that reaches `wait_for_a_free_slot` -- which reads the REAL
        # process table of the machine the suite happens to be running
        # on. Left alone, this test would depend on whether anything
        # UI-shaped was running: it would block for as long as the
        # stranger lived, since a `None` deadline means unbounded. That is
        # not a property of the thing this test claims (that flock is held
        # for the job's life).
        #
        # So the machine is stubbed out, on `TempHome`'s own principle
        # one layer down: no unit test may see the real ~/.xcq, and none
        # should see the real process table either. Nothing is lost --
        # `TestWrapperRecheck` covers the recheck directly, including the
        # `deadline=None` case, against fabricated strangers.
        with mock.patch.object(runner.daemon, "strangers",
                               lambda snap, owners: []):
            runner.run_claimed(conn, db.get(conn, job_id),
                               caffeinate=False, env=env)
        with open(seen) as f:
            got = json.load(f)
        self.assertEqual(got["machine"], "exclusive")
        self.assertEqual(got["dd"], "exclusive")
        self.assertEqual(got["turn"], str(job_id))
        self.assertEqual(got["cwd"], os.path.realpath(self.home))
        self.assertIn("/some/other/root", got["held"])
        self.assertEqual(got["held"][locks.lock_root()]["machine"], "exclusive")

    def test_a_covered_lock_is_not_taken_again(self):
        """The re-entrancy contract, from runner's side.

        `held` is the caller's promise about its ancestors. When it covers
        the machine lock, run_claimed must not acquire it — acquiring it
        would block on a lock the ancestor will not release until this job
        has finished.

        The child is the only place this is observable: a covered job
        leaves the lock genuinely free, while a job that ignored `held`
        would be holding LOCK_SH and the child would see "shared". Probing
        after the job exits cannot tell those apart, because the second one
        releases on its way out.
        """
        conn = db.connect()
        repo = os.path.dirname(os.path.realpath(__file__))
        seen = os.path.join(self.home, "covered")
        job_id = self.job(conn, held={"machine": "shared"}, argv=[
            sys.executable, "-c",
            "import sys; sys.path.insert(0, %r)\n"
            "from xcqlib import locks\n"
            "open(%r, 'w').write(locks.probe('machine'))" % (repo, seen)])
        db.grant(conn, job_id)
        db.claim(conn, job_id, os.getpid(), "S1")
        rc = runner.run_claimed(conn, db.get(conn, job_id), caffeinate=False)
        self.assertEqual(rc, 0)
        with open(seen) as f:
            self.assertEqual(f.read(), "free")

    def test_finish_does_not_overwrite_a_terminal_state(self):
        conn = db.connect()
        job_id = self.job(conn)
        db.mark(conn, job_id, "lost", "some reason")
        self.assertEqual(db.finish(conn, job_id, 64), "lost")
        row = db.get(conn, job_id)
        self.assertEqual(row["state"], "lost")
        self.assertEqual(row["reason"], "some reason")
        self.assertIsNone(row["exit_code"])

    def test_grant_and_revoke_respect_their_preconditions(self):
        """Same safety family as claim's WHERE clause.

        Without these guards, revoke on a running job would blank its
        wrapper_pid and return it to waiting, letting the scheduler hand the
        same turn to a second wrapper.
        """
        conn = db.connect()
        job_id = self.job(conn)
        db.grant(conn, job_id)
        db.claim(conn, job_id, os.getpid(), "S1")
        db.finish(conn, job_id, 0)
        db.grant(conn, job_id)
        self.assertEqual(db.get(conn, job_id)["state"], "done")

        job_id2 = self.job(conn)
        db.grant(conn, job_id2)
        db.claim(conn, job_id2, os.getpid(), "S1")
        db.revoke(conn, job_id2)
        self.assertEqual(db.get(conn, job_id2)["state"], "running")

    def test_record_wrapper_does_not_overwrite_a_running_jobs_pid(self):
        """A second spawn of the same job — possible when a daemon
        dies between granting and recording — must never overwrite the
        identity of the wrapper that actually won the claim, pid or start
        time. Without the state guard, the next reconcile would find a
        dead pid (B, which already exited) on a live job (running under A)
        and mark it lost, after which db.finish refuses to record the real
        outcome.
        """
        conn = db.connect()
        job_id = self.job(conn)
        db.grant(conn, job_id)
        self.assertTrue(db.claim(conn, job_id, 111, "S1"))
        db.record_wrapper(conn, job_id, 222, "S2")
        row = db.get(conn, job_id)
        self.assertEqual((row["wrapper_pid"], row["wrapper_started"]), (111, "S1"))

    def test_record_wrapper_sets_the_pid_of_a_still_granted_job(self):
        conn = db.connect()
        job_id = self.job(conn)
        db.grant(conn, job_id)
        db.record_wrapper(conn, job_id, 333, "S1")
        self.assertEqual(db.get(conn, job_id)["wrapper_pid"], 333)

    def test_mark_does_not_overwrite_a_terminal_state(self):
        """Like record_wrapper and finish, mark carries a state guard.
        Without one here, a race (a
        tick's own reconcile pass landing after a concurrent finish, say)
        could stamp a freshly-`done` row back to `lost`, silently
        discarding the real outcome finish had just recorded.
        """
        conn = db.connect()
        job_id = self.job(conn)
        db.grant(conn, job_id)
        db.claim(conn, job_id, os.getpid(), "S1")
        db.finish(conn, job_id, 0)
        db.mark(conn, job_id, "lost", "should not apply")
        row = db.get(conn, job_id)
        self.assertEqual(row["state"], "done")
        self.assertNotEqual(row["reason"], "should not apply")


class TestWrapperRecheck(TempHome):
    """The daemon's own check cannot see a stranger that appears in the
    window between grant and acquire -- the wrapper is the process that
    would actually collide, so it re-checks with its own fresh snapshot
    immediately before taking the lock.
    """

    def test_an_exclusive_wrapper_waits_while_a_stranger_is_present(self):
        conn = db.connect()
        calls = []
        fake = [procs.Proc(20, 1, "S", "s", "/x/xcodebuild test -x")]

        def strangers(snap, owners):
            calls.append(1)
            return fake if len(calls) < 3 else []

        with mock.patch.object(runner.daemon, "strangers", strangers):
            blocking = runner.wait_for_a_free_slot(
                conn, time.time() + 5, "exclusive")
        # Empty, not `True`: it returns the strangers it last saw, and
        # "the slot came free" is spelled as an empty list.
        self.assertEqual(blocking, [])
        self.assertGreaterEqual(len(calls), 3)

    def test_it_gives_up_at_the_deadline_rather_than_hanging(self):
        """Real time.sleep would make this flaky on a loaded machine:
        asserting on real wall clock around the call would fail whenever
        the process is descheduled between polls, though the deadline logic
        itself was never wrong.

        What the property actually claims is that the loop gives up once
        its own clock crosses the deadline, not that wall-clock arithmetic
        lands inside some fixed bound on whatever hardware happens to run
        the test -- so the clock is faked instead: `time.time` and
        `time.sleep` are patched together into one fake clock that only
        ever advances when this loop itself calls sleep, and never performs
        a real sleep. That makes the assertion about the loop's own logic,
        immune to the OS scheduler and to how busy the machine is.
        """
        conn = db.connect()
        clock = {"now": 0.0}

        def fake_time():
            return clock["now"]

        def fake_sleep(seconds):
            clock["now"] += seconds

        with mock.patch.object(runner.daemon, "strangers",
                               lambda snap, owners: [
                                   procs.Proc(20, 1, "S", "s", "/x/xcodebuild test")]), \
        mock.patch.object(runner.time, "time", fake_time), \
        mock.patch.object(runner.time, "sleep", fake_sleep):
            blocking = runner.wait_for_a_free_slot(conn, 0.5, "exclusive")
        # Giving up returns *what it gave up behind*, so the caller can
        # name it without going back to `ps` for a second, racing look. A
        # bare `assertFalse` would accept a plain bool.
        self.assertEqual([p.pid for p in blocking], [20])
        # The fake clock only ever moves by locks.POLL_SECONDS per poll, so
        # a correct implementation gives up within one poll of the deadline
        # -- the deterministic analogue of "returns quickly," and it costs
        # no real time at all to check.
        self.assertLessEqual(clock["now"], 0.5 + locks.POLL_SECONDS)

    def test_no_deadline_means_unbounded_rather_than_a_typeerror(self):
        """`run_claimed`'s `deadline` defaults to None, and None means
        unbounded, the way `locks.acquire` spells it: `run_claimed` hands
        the same value to both, so they must agree. Production always
        computes a deadline, but a caller with none (an exclusive job under
        `test_the_lock_is_held_while_the_job_runs`) must not hit a bare
        `time.time() >= deadline`, which raises `TypeError: '>=' not
        supported between instances of 'float' and 'NoneType'` whenever a
        UI-shaped process is present.

        The stranger clears on the third poll and the call returns an
        empty list.

        What the fake clock is for: `time.time()` is never reached on this
        path -- `deadline is not None` short-circuits ahead of it -- so
        nothing here "crosses a wall-clock instant". `sleep` is faked to
        keep two poll intervals off the suite's wall clock, and `time.time`
        is faked to pair with it (the fake `sleep` is what advances
        `clock`), matching the sibling deadline test's shape. The fake
        clock is not what makes a failure visible: a bare comparison raises
        the same TypeError against the real clock, because the None is the
        cause. What the test pins is that a None deadline neither raises
        nor gives up -- it polls until the stranger is gone.
        """
        conn = db.connect()
        clock = {"now": 0.0}
        calls = []

        def strangers(snap, owners):
            calls.append(1)
            return ([procs.Proc(20, 1, "S", "s", "/x/xcodebuild test -x")]
                    if len(calls) < 3 else [])

        with mock.patch.object(runner.daemon, "strangers", strangers), \
                mock.patch.object(runner.time, "time",
                                  lambda: clock["now"]), \
                mock.patch.object(runner.time, "sleep",
                                  lambda s: clock.__setitem__(
                                      "now", clock["now"] + s)):
            blocking = runner.wait_for_a_free_slot(conn, None, "exclusive")
        self.assertEqual(blocking, [])
        self.assertGreaterEqual(len(calls), 3)

    def test_a_shared_wrapper_does_not_wait_at_all(self):
        conn = db.connect()
        with mock.patch.object(runner.daemon, "strangers",
                               lambda snap, owners: [
                                   procs.Proc(20, 1, "S", "s", "/x/xcodebuild test")]):
            self.assertEqual(runner.wait_for_a_free_slot(
                conn, time.time() + 5, "shared"), [])


class TestStrangerRefusalIsAnnounced(TempHome):
    """The refusal `run_claimed` makes must not be silent.

    An exclusive job refused after the acquire grace because a stranger
    held the window server exits 75 and has to say so on stderr: its
    reason goes into a database column plain `status` never prints, on a
    row that is terminal by then and so not even listed without `--all`.
    Every sibling refusal in `run_claimed` writes to stderr, and naming
    the stranger is the highest-value part of the message.
    """

    NASTY = ("/usr/bin/xcodebuild test -scheme \n\rEvil "
             + "-destination " + "x" * 200)

    def job(self, conn):
        job_id = db.enqueue(conn, mode="exclusive", kind="run",
                            argv=["/usr/bin/true"], cwd="/tmp", label="t")
        db.grant(conn, job_id)
        db.claim(conn, job_id, os.getpid(), "S1")
        return db.get(conn, job_id)

    def refuse(self, conn, job, found, snapshots=None):
        """Run `run_claimed` against a deadline already in the past, so the
        wait gives up on its first look, and capture stderr."""
        def snapshot():
            if snapshots is not None:
                snapshots.append(1)
            return {}
        err = io.StringIO()
        with mock.patch.object(runner.daemon, "strangers",
                               lambda snap, owners: list(found)), \
                mock.patch.object(runner.procs, "snapshot", snapshot), \
                contextlib.redirect_stderr(err):
            rc = runner.run_claimed(conn, job, caffeinate=False,
                                    deadline=time.time() - 1)
        return rc, err.getvalue()

    def test_the_refusal_is_written_to_stderr(self):
        conn = db.connect()
        job = self.job(conn)
        found = [procs.Proc(20, 1, "S", "s", "/x/xcodebuild test -scheme I")]
        rc, err = self.refuse(conn, job, found)
        self.assertEqual(rc, locks.EX_TEMPFAIL)
        self.assertIn("pid 20", err)
        self.assertIn("still held the window server", err)
        self.assertEqual(db.get(conn, job["id"])["state"], "lost")

    def test_the_persisted_reason_is_sanitised_not_raw_argv(self):
        """A stranger's argv must pass through the sanitiser here too --
        the worst place to skip it, because the string is
        **persisted** to `reason` and re-emitted by `status --json`, so a
        control character outlives the process that supplied it and
        breaks the line-oriented parsing every other report is careful
        about.
        """
        conn = db.connect()
        job = self.job(conn)
        found = [procs.Proc(20, 1, "S", "s", self.NASTY)]
        rc, err = self.refuse(conn, job, found)
        reason = db.get(conn, job["id"])["reason"]
        self.assertNotIn("\n", reason)
        self.assertNotIn("\r", reason)
        self.assertIn("...", reason)
        self.assertNotIn("\n", err.rstrip("\n"))

    def test_the_refusal_takes_one_snapshot_not_two(self):
        """`run_claimed` must not take a second `procs.snapshot()`
        immediately after the wait loop's last one just to find out who to
        blame: a stranger that exited in between would leave nothing to
        name, degrading the message to a bare "a stranger" at exactly the
        moment the operator most needs the pid.
        """
        conn = db.connect()
        job = self.job(conn)
        found = [procs.Proc(20, 1, "S", "s", "/x/xcodebuild test -scheme I")]
        snapshots = []
        self.refuse(conn, job, found, snapshots=snapshots)
        self.assertEqual(len(snapshots), 1)

    def test_a_blocker_that_vanishes_is_still_named(self):
        """The race a second snapshot would open, pinned directly: the wait
        gives up behind pid 20, and by the time anything could look again
        pid 20 is gone. The message must still name it, because it is
        what the wait actually failed behind.
        """
        conn = db.connect()
        job = self.job(conn)
        calls = []

        def strangers(snap, owners):
            calls.append(1)
            return ([procs.Proc(20, 1, "S", "s", "/x/xcodebuild test -x")]
                    if len(calls) == 1 else [])

        err = io.StringIO()
        with mock.patch.object(runner.daemon, "strangers", strangers), \
                mock.patch.object(runner.procs, "snapshot", lambda: {}), \
                contextlib.redirect_stderr(err):
            rc = runner.run_claimed(conn, job, caffeinate=False,
                                    deadline=time.time() - 1)
        self.assertEqual(rc, locks.EX_TEMPFAIL)
        self.assertIn("pid 20", err.getvalue())
        self.assertNotIn("a stranger still held", err.getvalue())


class TestTurnOwners(TempHome):
    def job(self, conn, **over):
        fields = dict(mode="shared", kind="submit", argv=["/usr/bin/true"],
                      cwd="/tmp", label="t")
        fields.update(over)
        return db.enqueue(conn, **fields)

    def test_claim_records_both_halves_of_the_identity(self):
        conn = db.connect()
        job_id = self.job(conn)
        db.grant(conn, job_id)
        self.assertTrue(db.claim(conn, job_id, 4242, "Tue Sep  9 10:00:00 2026"))
        row = db.get(conn, job_id)
        self.assertEqual(row["wrapper_pid"], 4242)
        self.assertEqual(row["wrapper_started"], "Tue Sep  9 10:00:00 2026")

    def test_record_wrapper_records_both_halves(self):
        conn = db.connect()
        job_id = self.job(conn)
        db.grant(conn, job_id)
        db.record_wrapper(conn, job_id, 99, "Tue Sep  9 10:00:00 2026")
        row = db.get(conn, job_id)
        self.assertEqual((row["wrapper_pid"], row["wrapper_started"]),
                         (99, "Tue Sep  9 10:00:00 2026"))

    def test_turn_owners_maps_the_pair_to_the_turn(self):
        conn = db.connect()
        a, b = self.job(conn), self.job(conn)
        db.grant(conn, a)
        db.claim(conn, a, 11, "S_A")
        db.grant(conn, b)
        db.record_wrapper(conn, b, 22, "S_B")
        self.assertEqual(db.turn_owners(conn), {(11, "S_A"): a, (22, "S_B"): b})

    def test_turn_owners_omits_a_terminal_row(self):
        """A finished turn owns nothing: leaving it in would make its
        successor's processes look owned by a job that is over."""
        conn = db.connect()
        job_id = self.job(conn)
        db.grant(conn, job_id)
        db.claim(conn, job_id, 11, "S_A")
        db.finish(conn, job_id, 0)
        self.assertEqual(db.turn_owners(conn), {})

    def test_turn_owners_omits_a_row_with_no_wrapper_yet(self):
        conn = db.connect()
        job_id = self.job(conn)
        db.grant(conn, job_id)
        self.assertEqual(db.turn_owners(conn), {})

    def test_turn_owners_omits_a_row_with_a_pid_but_no_started_yet(self):
        """The row above (no wrapper at all) has wrapper_pid NULL too, so
        `wrapper_pid IS NOT NULL` alone already excludes it; this test is
        what pins the `wrapper_started IS NOT NULL` half. This is the
        daemon's actual "child already gone by the time we looked" case
        (daemon.spawn_submitted records pid with started=None then): a
        half-identity that must not be mistaken for an owner.
        """
        conn = db.connect()
        job_id = self.job(conn)
        db.grant(conn, job_id)
        db.record_wrapper(conn, job_id, 55, None)
        self.assertEqual(db.get(conn, job_id)["wrapper_pid"], 55)
        self.assertEqual(db.turn_owners(conn), {})


class TestCancelIfWaiting(TempHome):
    """cli.cmd_cancel's `waiting` branch writes through
    `db.cancel_if_waiting`, not db.mark: mark's guard (`state NOT IN
    ('done','cancelled','lost')`) is too wide for this call site — it would
    still stamp `cancelled` over a row that raced past `waiting` (granted,
    then claimed to `running`) between cmd_cancel's read and its write,
    silently discarding the real outcome in flight. The race itself is a
    timing hazard the shell suite cannot reproduce deterministically, so
    this pins the db.py primitive directly, no clock, no thread: fabricate
    the "raced past waiting" state by hand and check the precondition
    refuses it.
    """

    def job(self, conn, **over):
        fields = dict(mode="shared", kind="run", argv=["/bin/true"],
                      cwd="/tmp", label="true")
        fields.update(over)
        return db.enqueue(conn, **fields)

    def test_cancels_a_row_that_is_still_waiting(self):
        conn = db.connect()
        job_id = self.job(conn)
        self.assertTrue(db.cancel_if_waiting(conn, job_id, "by the user"))
        row = db.get(conn, job_id)
        self.assertEqual(row["state"], "cancelled")

    def test_does_not_cancel_a_row_that_has_moved_past_waiting(self):
        conn = db.connect()
        job_id = self.job(conn)
        db.grant(conn, job_id)
        db.claim(conn, job_id, os.getpid(), "S1")  # now "running"
        ok = db.cancel_if_waiting(conn, job_id, "by the user")
        self.assertFalse(ok)
        row = db.get(conn, job_id)
        self.assertEqual(row["state"], "running")


def _dead_pid():
    """A pid guaranteed not to belong to any live process: spawn one and
    wait for it to actually exit, rather than guessing a large number that
    might coincide with something real."""
    p = subprocess.Popen(["/usr/bin/true"])
    p.wait()
    return p.pid


class TestDaemonView(TempHome):
    """Client liveness alone is not enough to trust a `held` promise.
    `locks.spawn` only reaps a wrapper's process group on the
    wrapper's OWN clean exit paths — a `kill -9` on the wrapper runs no
    reaping at all, so a nested child can survive with the lock genuinely
    free, and an escaped process group (any intermediate calling `setsid`
    between the wrapper and the client) leaves the client alive after a
    clean wrapper exit too. Client liveness catches an ancestor that
    exited cleanly while somebody unrelated holds the lock; probing the
    lock catches a wrapper that never got to reap anything. Neither check alone is sufficient — both must
    hold for a promise to be honoured.
    """

    def job(self, conn, **over):
        fields = dict(mode="exclusive", kind="run", argv=["/bin/true"],
                      cwd="/tmp", label="nested", held={"machine": "shared"})
        fields.update(over)
        return db.enqueue(conn, **fields)

    def test_a_legitimately_nested_promise_reads_as_held(self):
        """Live client AND the lock genuinely held — the case the whole
        mechanism exists to serve: a real, live `xcq run --exclusive`
        still in progress, with a nested job waiting on a derived-data
        lock underneath it."""
        conn = db.connect()
        job_id = self.job(conn, client_pid=os.getpid())
        fd = locks.acquire("machine", True, None, "test")
        try:
            self.assertTrue(daemon.view(db.get(conn, job_id))["held"])
        finally:
            os.close(fd)

    def test_a_sigkilled_wrappers_promise_reads_as_unheld(self):
        """Live client, `held` names the machine lock, but the lock is
        genuinely free — the `kill -9`-on-the-wrapper shape, where no
        reaping ran so the nested child (this test process, standing in
        for it) is still alive. Client liveness by itself would read
        this as held; the lock probe is what says otherwise."""
        conn = db.connect()
        job_id = self.job(conn, client_pid=os.getpid())
        self.assertEqual(locks.probe("machine"), "free")
        self.assertFalse(daemon.view(db.get(conn, job_id))["held"])

    def test_a_dead_clients_promise_reads_as_unheld(self):
        conn = db.connect()
        job_id = self.job(conn, client_pid=_dead_pid())
        self.assertFalse(daemon.view(db.get(conn, job_id))["held"])

    def test_a_dead_clients_promise_reads_as_unheld_even_with_the_lock_genuinely_held(self):
        """The case liveness exists to catch: a dead
        client (its ancestor exited cleanly) whose row still names the
        machine lock, while somebody else entirely genuinely holds it.
        Probing the lock alone cannot see this — the lock IS held, just
        not by this row's ancestor — so the probe half of the check is not
        sufficient on its own; liveness is what catches it."""
        conn = db.connect()
        job_id = self.job(conn, client_pid=_dead_pid())
        fd = locks.acquire("machine", True, None, "an unrelated holder")
        try:
            self.assertFalse(daemon.view(db.get(conn, job_id))["held"])
        finally:
            os.close(fd)

    def test_a_submitted_jobs_promise_is_always_stale(self):
        """A submitted job never inherits locks (runner.py: `xcq run`
        records held_by_ancestors(), a submitted job records {}), so even
        a live client_pid must not make a submit row's promise good.

        The lock is genuinely held here because otherwise this assertion
        cannot discriminate: without `_promise_is_good`'s
        `row["kind"] != "run"` check the code still falls through to
        `probe("machine") == "free"`, which is true with nothing held.
        Holding the lock, as
        `test_a_legitimately_nested_promise_reads_as_held` does, is what
        makes the two checks independent: liveness and the probe would both
        say "good" for a `run` row in this exact shape, so only the `kind`
        check can be what keeps this one `False`.
        """
        conn = db.connect()
        job_id = self.job(conn, kind="submit", client_pid=os.getpid())
        fd = locks.acquire("machine", True, None, "test")
        try:
            self.assertFalse(daemon.view(db.get(conn, job_id))["held"])
        finally:
            os.close(fd)

    def test_view_passes_the_dd_field_through_unchanged(self):
        """Sched rule 5 (one dd tree admits one job)
        reads `dd` straight from view()'s output, and a typo or a dropped
        field here would silently defeat it."""
        conn = db.connect()
        job_id = self.job(conn, client_pid=os.getpid(), dd="/some/dd/tree",
                          held={})
        self.assertEqual(daemon.view(db.get(conn, job_id))["dd"], "/some/dd/tree")


class TestDaemonTick(TempHome):
    def job(self, conn, **over):
        fields = dict(mode="shared", kind="run", argv=["/bin/true"],
                      cwd="/tmp", label="x")
        fields.update(over)
        return db.enqueue(conn, **fields)

    def test_tick_skips_the_snapshot_when_the_queue_is_idle(self):
        """sched.grants only ever appends ids drawn from
        `waiting`, so computing `occupied` when nothing is waiting or
        running is pure waste -- provably free to skip, not a trade-off."""
        conn = db.connect()
        with mock.patch.object(procs, "snapshot") as m:
            daemon.tick(conn)
        m.assert_not_called()

    def test_tick_throttles_the_snapshot_to_once_a_second(self):
        """Two ticks inside the same throttle window must
        not each pay for a whole-table `ps` -- the cached (snap, owners)
        pair from the first is reused by the second."""
        conn = db.connect()
        self.job(conn)  # a waiting row, so the snapshot is not skipped
        with mock.patch.object(procs, "snapshot", wraps=procs.snapshot) as m:
            daemon.tick(conn)
            daemon.tick(conn)
        self.assertEqual(m.call_count, 1)

    def test_the_snapshot_throttle_survives_a_backwards_wall_clock_step(self):
        """Comparing `time.time()` deltas
        freezes the cached (snap, owners) pair for the length of a backwards
        step of the wall clock -- a manual `date`, or an NTP step rather
        than a slew. Two seconds of
        real (monotonic) time pass between these two ticks -- past the 1s
        throttle -- while the wall clock simultaneously jumps 900s
        *backwards*. An implementation keyed off the clock that can only
        move forward refreshes anyway; one keyed off the wall clock
        computes a large negative delta and wrongly keeps serving the
        stale pair.
        """
        conn = db.connect()
        self.job(conn)  # a waiting row, so the snapshot is not skipped
        clock = {"wall": 1000.0, "mono": 1000.0}
        with mock.patch.object(procs, "snapshot", wraps=procs.snapshot) as m, \
                mock.patch.object(daemon.time, "time",
                                  lambda: clock["wall"]), \
                mock.patch.object(daemon.time, "monotonic",
                                  lambda: clock["mono"]):
            daemon.tick(conn)
            clock["wall"] -= 900   # an NTP step backwards
            clock["mono"] += 2     # >1s of real time genuinely passed
            daemon.tick(conn)
        self.assertEqual(m.call_count, 2)

    def test_an_unreadable_waiting_row_is_marked_lost_and_does_not_halt_the_tick(self):
        """One bad row must not abort the whole tick. A row `view` cannot
        parse would otherwise raise straight out of the list
        comprehension in `tick`, aborting it entirely — `serve`'s
        try/except would then keep the daemon alive while it grants
        nothing, for any project sharing this lock root, forever. `waiting` is
        safe to mark lost outright: nobody has taken a lock on its
        behalf yet."""
        conn = db.connect()
        bad_id = self.job(conn, label="bad")
        conn.execute("UPDATE jobs SET held='not json' WHERE id=?", (bad_id,))
        good_id = self.job(conn, label="good")
        daemon.tick(conn)
        self.assertEqual(db.get(conn, bad_id)["state"], "lost")
        self.assertEqual(db.get(conn, good_id)["state"], "granted")

    def test_an_unreadable_running_row_is_never_terminated(self):
        """A `running` row's outcome belongs to its live wrapper, which
        may be holding a lock right now. Marking it lost here would strand
        that lock behind a row `db.finish` then refuses to update. So a `running` row with an unreadable `held` survives,
        counted as machine capacity via a conservative held=False
        fallback — proven here by the one thing that can actually show
        the daemon still believes it: a waiting EXCLUSIVE job must not be
        granted alongside it. Excluding the row from the running set
        instead of keeping it would hide that capacity and let exactly
        that grant through.

        The wrapper identity claimed here must be genuinely this test
        process's own -- `procs.pid_started(os.getpid())`, not a placeholder
        like the "S1" other fixtures in this file use for a wrapper nothing
        ever checks against reality. `reconcile` judges a
        `running` row's liveness by (pid, started) against the real process
        table, and a live pid claimed under a mismatched `started` is
        exactly what it exists to treat as dead (a recycled pid) -- a
        placeholder here would get this test's own row retired mid-tick,
        which is not what this test is about.
        """
        conn = db.connect()
        running_id = self.job(conn, mode="exclusive")
        db.grant(conn, running_id)
        db.claim(conn, running_id, os.getpid(), procs.pid_started(os.getpid()))
        conn.execute("UPDATE jobs SET held='not json' WHERE id=?",
                     (running_id,))
        waiting_id = self.job(conn, mode="exclusive", label="blocked")
        daemon.tick(conn)
        self.assertEqual(db.get(conn, running_id)["state"], "running")
        self.assertEqual(db.get(conn, waiting_id)["state"], "waiting")

    def test_an_unreadable_granted_row_claimed_mid_tick_is_not_stranded(self):
        """`_views` decides "safe to mark lost" from `row["state"]` read
        at the top of the tick — a snapshot, not the row's state at the
        moment `db.mark` actually runs. If the row's wrapper claims its
        turn (`granted` -> `running`, via `db.claim`) in the window between
        that snapshot and the `mark` call landing, a blind write would
        stamp `lost` over a row a live wrapper is, at that
        exact moment, taking the machine lock for — after which
        `db.finish`'s own `WHERE ... state='running'` can never record the
        real outcome, and the holder file is stranded. Narrow reachability
        (needs `view` to raise) is simulated by making `view` itself invoke
        `db.claim` before raising, which is the only way to land inside
        that exact window deterministically within a single `tick()` call.
        `db.mark`'s `if_state` clause is what holds: the write must find
        the row still in the state `_views` read, or it must not land.
        """
        conn = db.connect()
        granted_id = self.job(conn, mode="exclusive")
        db.grant(conn, granted_id)
        real_view = daemon.view

        def claim_then_raise(row):
            if row["id"] == granted_id:
                self.assertTrue(db.claim(conn, granted_id, os.getpid(), "S1"))
                raise ValueError("simulated: raced mid-read")
            return real_view(row)

        with mock.patch.object(daemon, "view", side_effect=claim_then_raise):
            daemon._views(conn, [db.get(conn, granted_id)])

        self.assertEqual(db.get(conn, granted_id)["state"], "running")

    def test_a_tick_clears_a_stale_held_promise_in_the_database(self):
        """`view` only sanitises the scheduler's own
        copy of the row. `runner.run_claimed` re-reads `job["held"]` from
        the database when the job actually runs, so a stale promise left
        there would still make the wrapper skip the acquire even after the
        scheduler stopped trusting it — the tick must scrub the row too.

        No `client_pid` at all (rather than a dead one): a dead client_pid
        on a `waiting`, `kind="run"` row is reaped outright by the dead
        client check inside `reconcile`, before `_views` ever runs on it —
        that would exercise the reap, not this. An absent client_pid makes
        the promise stale (`_promise_is_good` requires one) without
        tripping that unrelated reap, so the row survives to be seen by
        `_views` with its stale `held` still attached.
        """
        conn = db.connect()
        job_id = db.enqueue(conn, mode="exclusive", kind="run",
                            argv=["/bin/true"], cwd="/tmp", label="nested",
                            held={"machine": "shared"})
        daemon.tick(conn)
        self.assertEqual(db.get(conn, job_id)["held"], "{}")

    def test_a_tick_leaves_a_genuinely_good_promise_untouched_in_the_database(self):
        """The other direction of the same rewrite: a row whose promise is
        still good (live client, lock genuinely held) must come through a
        tick with its `held` column exactly as it went in — a partial or
        total rewrite here would erase a still-valid nested lock, and the
        wrapper would then try to acquire a lock its own live ancestor
        already holds: the reentrancy deadlock the `held` promise exists
        to prevent.
        """
        conn = db.connect()
        job_id = db.enqueue(conn, mode="exclusive", kind="run",
                            argv=["/bin/true"], cwd="/tmp", label="nested",
                            held={"machine": "exclusive"}, client_pid=os.getpid())
        before = db.get(conn, job_id)["held"]
        fd = locks.acquire("machine", True, None, "test")
        try:
            daemon.tick(conn)
        finally:
            os.close(fd)
        self.assertEqual(db.get(conn, job_id)["held"], before)

    def test_a_tick_keeps_a_still_good_promise_while_dropping_a_stale_one(self):
        """The mixed case neither of the two tests above can tell apart
        from a blanket "clear the whole thing" implementation: a row that
        holds more than one lock (derived data plus the machine lock) at
        once, where only one of those promises has gone stale. Dropping
        `held` to `{}` wholesale here would erase the still-valid derived-data promise too, and the
        wrapper would then try to acquire a lock its own live ancestor
        genuinely still holds: the reentrancy deadlock the `held` promise
        exists to prevent. Only the stale entry (`machine`, lock free) must go;
        the good one (the derived-data lock, genuinely held) must stay.
        """
        conn = db.connect()
        dd_name, _ = locks.dd_lock_name(os.path.join(self.home, "dd"))
        job_id = db.enqueue(
            conn, mode="exclusive", kind="run", argv=["/bin/true"],
            cwd="/tmp", label="nested", dd=os.path.join(self.home, "dd"),
            held={"machine": "exclusive", dd_name: "exclusive"},
            client_pid=os.getpid())
        fd = locks.acquire(dd_name, True, None, "test")
        try:
            self.assertEqual(locks.probe("machine"), "free")
            daemon.tick(conn)
        finally:
            os.close(fd)
        self.assertEqual(json.loads(db.get(conn, job_id)["held"]),
                         {dd_name: "exclusive"})

    def test_rewrite_stale_held_does_not_clobber_a_concurrent_change(self):
        """`db.set_held` has its own state precondition.
        `_rewrite_stale_held` computes what to write from `row`, a snapshot
        taken at the top of the tick — a blind `UPDATE ... WHERE id=?`
        keyed only on that snapshot could overwrite a `held` some other
        writer changed in the meantime with a value computed from stale
        data. Simulated here by changing the row's `held` in the database
        AFTER the snapshot is taken but BEFORE `_rewrite_stale_held` runs
        against it — standing in for a second writer. The write must not land over
        that change.
        """
        conn = db.connect()
        job_id = db.enqueue(
            conn, mode="exclusive", kind="run", argv=["/bin/true"],
            cwd="/tmp", label="nested", held={"machine": "shared"},
            client_pid=_dead_pid())
        row = db.get(conn, job_id)  # the tick's snapshot
        concurrent = {"machine": "shared", "extra": "exclusive"}
        db.set_held(conn, job_id, concurrent)  # a second writer, mid-tick
        daemon._rewrite_stale_held(conn, row)
        self.assertEqual(json.loads(db.get(conn, job_id)["held"]), concurrent)


class TestStrangers(TempHome):
    def snap(self, *rows):
        out = {}
        for pid, ppid, started, command in rows:
            out[pid] = procs.Proc(pid, ppid, "S", started, command)
        return out

    def test_an_unowned_test_run_is_a_stranger(self):
        snap = self.snap((1, 0, "t0", "/sbin/launchd"),
                         (20, 1, "s", "/x/xcodebuild test -scheme App"))
        found = daemon.strangers(snap, {})
        self.assertEqual([p.pid for p in found], [20])

    def test_an_owned_test_run_is_not_a_stranger(self):
        """Our own granted job runs xcodebuild too. Counting it would make the
        queue block on itself -- the fudge-factor trap."""
        snap = self.snap((1, 0, "t0", "/sbin/launchd"),
                         (10, 1, "w", "/x/xcq exec 3"),
                         (11, 10, "j", "/x/xcodebuild test -scheme Ours"))
        self.assertEqual(daemon.strangers(snap, {(10, "w"): 3}), [])

    def test_a_foreign_build_is_not_a_stranger(self):
        snap = self.snap((1, 0, "t0", "/sbin/launchd"),
                         (20, 1, "s", "/x/xcodebuild build -scheme App"))
        self.assertEqual(daemon.strangers(snap, {}), [])

    def test_a_waiting_xcq_client_of_our_own_is_not_a_stranger(self):
        """An *unclaimed* job whose own argv is UI-shaped must not
        appear here. Before db.claim runs, `kind="run"`'s wrapper_pid is
        still NULL, so this process is absent from `owners` too -- the
        client's own `ps command=` is `xcq run --exclusive -- xcodebuild
        test ...`, satisfying is_ui_shaped on the strength of the command
        IT WILL EVENTUALLY RUN, not what it currently is. With no
        --wait-timeout it would not be refused but hang forever.
        test_an_owned_test_run_is_not_a_stranger models the easier case
        (already claimed, in `owners`); this is the harder, unclaimed one."""
        snap = self.snap(
            (1, 0, "t0", "/sbin/launchd"),
            (30, 1, "w", "/opt/x/bin/xcq run --exclusive --dd /d"
             " --label gate -- /usr/bin/xcodebuild"
             " test-without-building -project P -scheme S"))
        self.assertEqual(daemon.strangers(snap, {}), [])

    def test_a_daemonized_job_of_our_own_is_not_a_stranger(self):
        """`marker=True` is what stops a daemonized job of our own --
        the case `owner_of`'s marker fallback exists for -- from being
        counted a stranger and blocking the queue behind itself. Ancestry alone cannot see this (the orphaning
        intermediate already exited), so the only thing standing between
        this and a hang is the marker read via mocked `env_turn_of`.

        `owners` is `{(999, "gone"): 7}`, not `{}`: the
        wrapper's own OS process is long gone -- exactly why ancestry
        cannot see this either -- but the *turn* it started is still live
        in the database regardless of whether its process is, and
        `owner_of`'s marker cross-check requires the marker's turn id
        to actually appear in `owners.values()` before trusting it. An
        empty `owners` here would make this test indistinguishable from
        the marker being asked about a turn that has already been retired,
        which is the case that cross-check exists to refuse.
        """
        snap = self.snap((1, 0, "t0", "/sbin/launchd"),
                         (20, 1, "s", "/x/xcodebuild test -scheme Ours"))
        with mock.patch.object(procs, "env_turn_of", lambda pid: 7):
            self.assertEqual(daemon.strangers(snap, {(999, "gone"): 7}), [])

    def test_a_stranger_row_occupies_capacity_as_a_shared_turn(self):
        """`shared`, deliberately: rule 1 would block shared jobs too."""
        rows = daemon.stranger_rows(
            [procs.Proc(20, 1, "S", "s", "/x/xcodebuild test -scheme I")])
        self.assertEqual(rows[0]["mode"], "shared")
        self.assertEqual(rows[0]["kind"], "stranger")
        self.assertEqual(rows[0]["pid"], 20)

    def test_sched_grants_nothing_exclusive_while_a_stranger_holds_the_slot(self):
        """The point of the whole shape: no new scheduler rule is needed."""
        waiting = [{"id": 1, "mode": "exclusive", "kind": "run", "dd": None,
                    "held": {}}]
        running = daemon.stranger_rows(
            [procs.Proc(20, 1, "S", "s", "/x/xcodebuild test -scheme I")])
        self.assertEqual(sched.grants(waiting, running), [])

    def test_a_shared_job_still_runs_beside_a_stranger(self):
        """A stranger holds the window server, not the machine. Blocking unit
        tests behind it would make the queue worse than no queue."""
        waiting = [{"id": 1, "mode": "shared", "kind": "run", "dd": None,
                    "held": {}}]
        running = daemon.stranger_rows(
            [procs.Proc(20, 1, "S", "s", "/x/xcodebuild test -scheme I")])
        self.assertEqual(sched.grants(waiting, running), [1])

    def test_a_waiting_exclusive_still_blocks_shared_beside_a_stranger(self):
        """The promise above is qualified, not unconditional.
        A stranger never drains from `running` by itself (nothing ever
        claims it), so rule 3's writer preference -- a waiting exclusive
        job blocks NEW shared grants -- still applies exactly as it would
        against any other non-empty `running`. The shared job here waits
        on the *exclusive* job ahead of it, not on the stranger."""
        waiting = [{"id": 1, "mode": "exclusive", "kind": "run", "dd": None,
                    "held": {}},
                   {"id": 2, "mode": "shared", "kind": "run", "dd": None,
                    "held": {}}]
        running = daemon.stranger_rows(
            [procs.Proc(20, 1, "S", "s", "/x/xcodebuild test -scheme I")])
        self.assertEqual(sched.grants(waiting, running), [])


class TestDaemonReconcile(TempHome):
    """`reconcile` reaps a dead client's job in both the waiting and the
    granted/running loops.

    A `waiting` row whose client died will never be claimed by anyone. The
    genuinely discriminating check is the state after exactly ONE tick, not
    the state after the daemon has run for a while: a plain waiting job with
    no `held` promise that the reap-on-waiting code fails to catch is, one
    tick later, ALSO caught by the granted/running reconcile loop (once
    granted, its dead client_pid trips that loop's own check) — so
    end-state polling through a live daemon cannot tell these two code
    paths apart, and a shell test built on it would pass even with the
    waiting-row reap deleted. Only a single, controlled `tick()` call
    exposes the difference: with the guard, the row goes straight from
    `waiting` to `lost` and is never granted; without it, the very same
    tick grants it.
    """

    def job(self, conn, **over):
        fields = dict(mode="shared", kind="run", argv=["/bin/true"],
                      cwd="/tmp", label="x")
        fields.update(over)
        return db.enqueue(conn, **fields)

    def test_a_dead_clients_waiting_job_never_reaches_granted(self):
        conn = db.connect()
        job_id = db.enqueue(conn, mode="shared", kind="run", argv=["/bin/true"],
                            cwd="/tmp", label="ghost", client_pid=_dead_pid())
        daemon.tick(conn)
        self.assertEqual(db.get(conn, job_id)["state"], "lost")

    def test_a_submit_jobs_dead_client_is_not_reaped_while_waiting(self):
        """`kind="submit"` must survive its submitter's exit — the whole
        point of `submit` is that the job outlives the terminal that queued
        it, so this reap must never fire on it."""
        conn = db.connect()
        job_id = db.enqueue(conn, mode="shared", kind="submit", argv=["/bin/true"],
                            cwd="/tmp", label="unattended", client_pid=_dead_pid())
        daemon.reconcile(conn)
        self.assertEqual(db.get(conn, job_id)["state"], "waiting")

    def test_a_granted_submit_rows_dead_submitter_does_not_reap_it(self):
        """Once a submit row is `granted`, only the wrapper the daemon
        itself spawns can ever claim it — client_pid is the submitter, who
        is expected to be long gone by then. `owner = wrapper_pid or
        client_pid` must not fall back to that dead submitter and mark a
        perfectly healthy granted submit row lost."""
        conn = db.connect()
        job_id = db.enqueue(conn, mode="shared", kind="submit", argv=["/bin/true"],
                            cwd="/tmp", label="unattended", client_pid=_dead_pid())
        db.grant(conn, job_id)
        daemon.reconcile(conn, timeout=1000)
        self.assertEqual(db.get(conn, job_id)["state"], "granted")

    def test_reconcile_revokes_a_stale_grant_with_a_live_owner(self):
        """The crash-recovery path (XCQ_GRANT_TIMEOUT). A live owner just means nobody has claimed it *yet*; once the
        timeout passes, the turn must be recycled rather than held
        forever."""
        conn = db.connect()
        job_id = self.job(conn, client_pid=os.getpid())
        db.grant(conn, job_id)
        daemon.reconcile(conn, timeout=0)
        row = db.get(conn, job_id)
        self.assertEqual(row["state"], "waiting")
        self.assertIsNone(row["granted_at"])

    def test_reconcile_marks_a_running_job_lost_when_its_wrapper_died(self):
        conn = db.connect()
        job_id = self.job(conn)
        db.grant(conn, job_id)
        db.claim(conn, job_id, _dead_pid(), "S1")
        daemon.reconcile(conn)
        self.assertEqual(db.get(conn, job_id)["state"], "lost")

    def test_reconcile_marks_a_cancelled_running_job_cancelled_when_its_wrapper_died(self):
        conn = db.connect()
        job_id = self.job(conn)
        db.grant(conn, job_id)
        db.claim(conn, job_id, _dead_pid(), "S1")
        conn.execute("UPDATE jobs SET cancel_requested=1 WHERE id=?", (job_id,))
        daemon.reconcile(conn)
        self.assertEqual(db.get(conn, job_id)["state"], "cancelled")

    def test_a_cancelled_row_without_identity_keeps_its_reason(self):
        conn = db.connect()
        job_id = self.job(conn)
        db.grant(conn, job_id)
        conn.execute("UPDATE jobs SET state='running' WHERE id=?", (job_id,))
        db.request_cancel(conn, job_id, "asked by the user")
        daemon.reconcile(conn)
        row = db.get(conn, job_id)
        self.assertEqual(row["state"], "cancelled")
        self.assertEqual(row["reason"], "asked by the user")

    def test_reconcile_reaps_a_running_job_with_no_recorded_wrapper(self):
        """`-1` is not a "definitely dead" sentinel for a NULL wrapper_pid:
        `alive(-1)` returns True (os.kill(-1, 0) raises EPERM, not ESRCH,
        same as `alive(0)`), so `locks.alive(row["wrapper_pid"] or -1)`
        would mean "treat NULL as alive". A `running` row with no
        wrapper_pid at all is already a contradiction (claim() always sets
        it), and must not be left alone forever.
        """
        conn = db.connect()
        job_id = self.job(conn)
        db.grant(conn, job_id)
        conn.execute("UPDATE jobs SET state='running' WHERE id=?", (job_id,))
        daemon.reconcile(conn)
        self.assertEqual(db.get(conn, job_id)["state"], "lost")

    def test_reconcile_reaps_a_running_job_with_a_pid_but_no_started(self):
        """The belt for a running daemon, complementing
        the v1->v2 migration's own scrub of rows that already have this
        shape on disk (see TestMigration). A pid with no wrapper_started
        is exactly what a `running` row carried across that upgrade looks
        like -- v1 never recorded `wrapper_started` at all -- and
        `dead_turn_reason` cannot reason about it either way, since it
        needs a complete (pid, started) identity to check.
        """
        conn = db.connect()
        job_id = self.job(conn)
        db.grant(conn, job_id)
        conn.execute(
            "UPDATE jobs SET state='running', wrapper_pid=999999,"
            " wrapper_started=NULL WHERE id=?", (job_id,))
        daemon.reconcile(conn)
        self.assertEqual(db.get(conn, job_id)["state"], "lost")


class TestDeadTurns(TempHome):
    """`daemon.dead_turn_reason` and `db.retire_dead` -- provable death
    for a `running` turn, so `reconcile` can retire it without anyone
    hand-editing the database.
    """

    def job(self, conn, **over):
        fields = dict(mode="exclusive", kind="submit", argv=["/usr/bin/true"],
                      cwd="/tmp", label="t")
        fields.update(over)
        return db.enqueue(conn, **fields)

    def running(self, conn, pid, started):
        job_id = self.job(conn)
        db.grant(conn, job_id)
        db.claim(conn, job_id, pid, started)
        return db.get(conn, job_id)

    def test_a_gone_wrapper_with_no_descendants_and_a_free_lock_is_dead(self):
        conn = db.connect()
        row = self.running(conn, 999999, "never")
        reason = daemon.dead_turn_reason(row, {})
        self.assertIsNotNone(reason)
        self.assertIn("999999", reason)

    def test_a_live_wrapper_is_not_dead(self):
        conn = db.connect()
        row = self.running(conn, os.getpid(),
                           procs.started_of(os.getpid(), procs.snapshot()))
        self.assertIsNone(daemon.dead_turn_reason(row, procs.snapshot()))

    def test_a_zombie_wrapper_with_a_live_descendant_is_not_dead(self):
        """All three predicates must agree. A turn whose wrapper died but
        whose job is still running holds the lock, and retiring it would
        let an exclusive be granted alongside a live job.

        The table is fabricated: the kernel reparents a process's children
        to launchd the moment it exits, so no real process table has a live
        child still parented to a zombie. What this pins is the decision
        function's own ordering -- a wrapper that reads as dead by state
        must still be judged alive while `descendants_of` finds a live
        process under it -- not a state the kernel produces."""
        conn = db.connect()
        snap = {10: procs.Proc(10, 1, "Z", "w", "wrapper"),
                11: procs.Proc(11, 10, "S", "j", "xcodebuild test")}
        row = self.running(conn, 10, "w")
        self.assertIsNone(daemon.dead_turn_reason(row, snap))

    def test_a_held_lock_keeps_a_turn_alive_even_with_no_processes(self):
        conn = db.connect()
        row = self.running(conn, 999999, "never")
        fd = locks.acquire("machine", True, None, "test")
        try:
            self.assertIsNone(daemon.dead_turn_reason(row, {}))
        finally:
            os.close(fd)

    def test_retire_dead_refuses_a_row_whose_wrapper_changed(self):
        """Decide in the WHERE, not from the snapshot: a row re-claimed
        between the read and the write must not be retired."""
        conn = db.connect()
        row = self.running(conn, 10, "w")
        self.assertFalse(
            db.retire_dead(conn, row["id"], 11, "other", "wrong wrapper"))
        self.assertEqual(db.get(conn, row["id"])["state"], "running")

    def test_retire_dead_retires_a_matching_row(self):
        conn = db.connect()
        row = self.running(conn, 10, "w")
        self.assertTrue(
            db.retire_dead(conn, row["id"], 10, "w", "wrapper 10 is gone"))
        after = db.get(conn, row["id"])
        self.assertEqual(after["state"], "lost")
        self.assertEqual(after["reason"], "wrapper 10 is gone")
        self.assertIsNotNone(after["ended_at"])

    def test_a_wrapper_claimed_after_the_snapshot_was_taken_is_not_dead(self):
        """The staleness requirement: `snap` can be a throttled reading up
        to a second old (the tick's throttle), so a wrapper claimed after it
        was taken reads as absent from it -- falsely dead by predicates 1-3
        alone, which see only an empty/stale table. The final
        `procs.pid_started` re-confirmation, run fresh against the real
        process table immediately before answering, is what catches this
        before ever retiring a turn nobody has seen alive yet."""
        conn = db.connect()
        started = procs.pid_started(os.getpid())
        row = self.running(conn, os.getpid(), started)
        # Deliberately stale: as if this wrapper's claim happened after the
        # tick's own snapshot -- {} rather than a real procs.snapshot() --
        # was taken.
        self.assertIsNone(daemon.dead_turn_reason(row, {}))

    def test_a_real_zombie_wrapper_is_retired(self):
        """No fabricated table can prove this -- it is
        about `ps` and the kernel's own zombie bookkeeping. `ps -o lstart=`
        still reports a zombie's original start time even after it has
        exited (measured against this real forked-and-unreaped child), so
        the staleness re-confirmation must not run at all when `snap`
        already shows this exact (pid, started) present in state Z --
        otherwise it wrongly undoes predicate 1's own zombie verdict, and
        a zombie wrapper is what a wedged turn typically looks like.
        `os.fork`, not `subprocess.Popen`: no exec, no extra process
        image, the cheapest real zombie this suite can make.
        """
        conn = db.connect()
        pid = os.fork()
        if pid == 0:
            os._exit(0)
        try:
            # Poll until the child has exited, unreaped: a zombie.
            deadline = time.time() + 5
            while True:
                snap = procs.snapshot()
                if (pid in snap and snap[pid].state.startswith("Z")
                        or time.time() > deadline):
                    break
                time.sleep(0.05)
            self.assertIn(pid, snap)
            self.assertTrue(snap[pid].state.startswith("Z"), snap[pid].state)
            started = snap[pid].started
            row = self.running(conn, pid, started)
            self.assertIsNotNone(daemon.dead_turn_reason(row, snap))
        finally:
            os.waitpid(pid, 0)

    def test_mark_if_wrapper_refuses_a_row_whose_identity_differs(self):
        """The `cancel_requested` sibling of `retire_dead` in
        `daemon.reconcile` must carry the identity pair in its own `WHERE`
        rather than lean on `if_state=("running",)` alone. `db.mark`'s
        `if_wrapper` provides that -- decide in the `WHERE`, not from an
        invariant proven true elsewhere."""
        conn = db.connect()
        row = self.running(conn, 10, "w")
        ok = db.mark(conn, row["id"], "cancelled", "wrong wrapper",
                     if_state=("running",), if_wrapper=(11, "other"))
        self.assertFalse(ok)
        self.assertEqual(db.get(conn, row["id"])["state"], "running")

    def test_mark_if_wrapper_accepts_a_matching_row(self):
        conn = db.connect()
        row = self.running(conn, 10, "w")
        ok = db.mark(conn, row["id"], "cancelled", "wrapper 10 is gone",
                     if_state=("running",), if_wrapper=(10, "w"))
        self.assertTrue(ok)
        self.assertEqual(db.get(conn, row["id"])["state"], "cancelled")


class TestCancelForce(TempHome):
    """`xcq cancel --force` -- the manual escape hatch for a wedged
    `running` row. Not an override: it asks the same
    `daemon.dead_turn_reason` predicate `reconcile` trusts, and refuses
    when the turn is alive rather than retiring it regardless.
    """

    def running(self, conn, pid, started):
        job_id = db.enqueue(conn, mode="exclusive", kind="submit",
                            argv=["/usr/bin/true"], cwd="/tmp", label="t")
        db.grant(conn, job_id)
        # `db.claim` refuses half an identity; these tests need one, so the
        # row is written the way a claim would have written it.
        conn.execute(
            "UPDATE jobs SET state='running', started_at=?, wrapper_pid=?,"
            " wrapper_started=? WHERE id=?",
            (time.time(), pid, started, job_id))
        return job_id

    def test_force_retires_a_provably_dead_turn(self):
        conn = db.connect()
        job_id = self.running(conn, 999999, "never")
        # The success line is stdout (`#N signalled`'s twin, not the
        # refusal's — that one accompanies a non-zero exit), so this
        # redirect keeps "#1 retired (...)" out of the suite's own stdout.
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = cli.cmd_cancel(["--force", str(job_id)])
        self.assertEqual(rc, 0)
        self.assertEqual(db.get(conn, job_id)["state"], "lost")

    def test_force_retires_a_running_row_with_no_wrapper_identity(self):
        """A `running` row missing wrapper_pid or wrapper_started is
        already a contradiction -- `claim` always sets both together -- and
        `dead_turn_reason` cannot judge it (it needs a complete pair),
        returning None. That must not fall into the refusal branch and
        crash formatting "%d" against None: an uncaught TypeError, exit 1,
        on the exact wedge --force exists to clear. (It is also the shape a v1->v2 upgrade leaves an
        already-`running` row in for the length of one transaction --
        but no such row reaches this branch, because `db._migrate`
        scrubs it before committing; the reachable producers are a
        hand-edited database, a `claim` that recorded no start time, or a
        daemon bug.) It is retired directly instead,
        mirroring `reconcile`'s own guard for the identical contradiction.
        """
        conn = db.connect()
        job_id = self.running(conn, None, None)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = cli.cmd_cancel(["--force", str(job_id)])
        self.assertEqual(rc, 0)
        self.assertEqual(db.get(conn, job_id)["state"], "lost")

    def test_force_refuses_for_a_reason_other_than_liveness(self):
        """`dead_turn_reason` collapses every refusal cause to a bare
        None, so the message must not name "wrapper N is alive"
        unconditionally -- wrong for a wrapper that is provably gone but
        blocked only because an unrelated holder has the machine lock.
        Fixture: a dead pid, with the machine lock held by something else
        entirely."""
        conn = db.connect()
        job_id = self.running(conn, 999999, "never")
        fd = locks.acquire("machine", True, None, "test")
        try:
            err = io.StringIO()
            with contextlib.redirect_stderr(err):
                rc = cli.cmd_cancel(["--force", str(job_id)])
        finally:
            os.close(fd)
        self.assertEqual(rc, 75)
        self.assertNotIn("999999 is alive", err.getvalue())
        self.assertIn("lock", err.getvalue())
        self.assertEqual(db.get(conn, job_id)["state"], "running")

    def test_force_reports_the_true_outcome_when_retire_dead_is_a_no_op(self):
        """`retire_dead`'s own WHERE re-decides
        against the row's (pid, started) pair -- if the turn moved on
        between `cmd_cancel`'s own read and that write (here: simulated as
        the daemon's own `reconcile` winning the race and retiring the row
        first, under a distinct reason), the write is a no-op, and
        narrating "retired" for it would tell an operator --force
        succeeded when something else actually decided the outcome.
        `dead_turn_reason` is patched rather than raced for real: the
        window it exists to catch is between two statements inside
        `cmd_cancel` itself, too narrow for real concurrency to hit
        deterministically, so this substitutes a call that performs the
        competing write itself before returning -- the same effect as a
        second caller landing there first, with no flakiness.
        """
        conn = db.connect()
        job_id = self.running(conn, 999999, "never")
        real_dead_turn_reason = daemon.dead_turn_reason

        def racing_dead_turn_reason(row, snap):
            reason = real_dead_turn_reason(row, snap)
            db.retire_dead(conn, job_id, row["wrapper_pid"],
                           row["wrapper_started"], "beaten to it by reconcile")
            return reason

        out = io.StringIO()
        with mock.patch.object(daemon, "dead_turn_reason",
                               racing_dead_turn_reason):
            with contextlib.redirect_stdout(out):
                rc = cli.cmd_cancel(["--force", str(job_id)])
        self.assertEqual(rc, 0)
        self.assertNotIn("retired", out.getvalue())
        self.assertIn("already lost", out.getvalue())
        self.assertEqual(db.get(conn, job_id)["reason"],
                         "beaten to it by reconcile")

    def test_force_refuses_a_live_turn_and_names_the_wrapper(self):
        """The property that makes this safe to have at all: a --force that
        can kill a live run is a footgun, not an escape hatch."""
        conn = db.connect()
        pid = os.getpid()
        job_id = self.running(conn, pid,
                              procs.started_of(pid, procs.snapshot()))
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            rc = cli.cmd_cancel(["--force", str(job_id)])
        self.assertEqual(rc, 75)
        # The whole refusal line: the job number, the "not forcing" verdict
        # and the wrapper it names.
        self.assertEqual(err.getvalue(),
                         "#%d not forcing: wrapper %d is alive\n"
                         % (job_id, pid))
        self.assertEqual(db.get(conn, job_id)["state"], "running")

    def test_force_with_one_live_and_one_dead_turn_exits_75_and_retires_the_dead_one(
            self):
        """A refusal on one row must not stop the rest of the batch, and
        must not be hidden by the other row's success: the dead turn is
        retired, the live one is left alone, and the exit is still 75."""
        conn = db.connect()
        pid = os.getpid()
        live = self.running(conn, pid,
                            procs.started_of(pid, procs.snapshot()))
        dead = self.running(conn, 999999, "never")
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = cli.cmd_cancel(["--force", str(live), str(dead)])
        self.assertEqual(rc, 75)
        self.assertEqual(db.get(conn, dead)["state"], "lost")
        self.assertEqual(db.get(conn, live)["state"], "running")
        self.assertIn("#%d not forcing" % live, err.getvalue())
        self.assertIn("#%d retired" % dead, out.getvalue())

    def test_force_on_a_waiting_row_is_an_ordinary_cancel(self):
        """--force is about running rows. It must not become a second, subtly
        different cancel for every other state."""
        conn = db.connect()
        job_id = db.enqueue(conn, mode="shared", kind="submit",
                            argv=["/usr/bin/true"], cwd="/tmp", label="t")
        db.publish(conn, job_id)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = cli.cmd_cancel(["--force", str(job_id)])
        self.assertEqual(rc, 0)
        self.assertEqual(db.get(conn, job_id)["state"], "cancelled")

    def test_force_is_rejected_with_all(self):
        """`cancel --force --all` would retire every dead row at once, which
        is a bulk destructive action nobody asked for."""
        out = io.StringIO()
        with contextlib.redirect_stderr(out):
            rc = cli.cmd_cancel(["--force", "--all"])
        self.assertEqual(rc, 64)


class TestCancelSignalsAnIdentity(TempHome):
    """The *ordinary* (non---force) cancel path signals an identity, not a
    bare pid.

    A SIGTERM to `row["wrapper_pid"]` with no identity check would be the
    one bare-pid signal in a project whose thesis is that a bare pid is
    not an identity, and the one with the widest exposure: `reap_turn`
    re-checks its targets against a `ps` round-trip, while the pid on a
    wedged `running` row can be hours old.

    `os.kill` is patched throughout rather than aimed at a disposable
    child, because the interesting fixture *is* a live pid whose recorded
    identity no longer matches -- and the only pid a test can be sure is
    live is its own. Unpatched, an unguarded cancel would SIGTERM the test
    runner.
    """

    def now(self):
        return procs.started_of(os.getpid(), procs.snapshot())

    def running(self, conn, pid, started, kind="submit"):
        job_id = db.enqueue(conn, mode="exclusive", kind=kind,
                            argv=["/usr/bin/true"], cwd="/tmp", label="t",
                            client_pid=pid)
        db.grant(conn, job_id)
        # `db.claim` refuses half an identity; these tests need one, so the
        # row is written the way a claim would have written it.
        conn.execute(
            "UPDATE jobs SET state='running', started_at=?, wrapper_pid=?,"
            " wrapper_started=? WHERE id=?",
            (time.time(), pid, started, job_id))
        return job_id

    def cancel(self, job_id):
        """An ordinary cancel with `os.kill` recorded rather than delivered."""
        sent, out = [], io.StringIO()
        with mock.patch("os.kill", lambda pid, sig: sent.append((pid, sig))):
            with contextlib.redirect_stdout(out):
                rc = cli.cmd_cancel([str(job_id)])
        return rc, sent, out.getvalue()

    def test_cancel_does_not_signal_a_recycled_wrapper_pid(self):
        """The guard itself. A live pid whose start time is not the one the
        row recorded is, by the identity rule, a different
        process -- and signalling it is the defect.
        """
        conn = db.connect()
        job_id = self.running(conn, os.getpid(), "Mon Jan  1 00:00:00 1990")
        rc, sent, out = self.cancel(job_id)
        self.assertEqual(rc, 0)
        self.assertEqual(sent, [])
        self.assertIn("is gone", out)
        self.assertEqual(db.get(conn, job_id)["cancel_requested"], 1)

    def test_cancel_still_signals_the_wrapper_it_actually_recorded(self):
        """The other side of the guard, so it cannot be satisfied by never
        signalling anything -- which is what `assertEqual(sent, [])` above
        would happily accept from a `cancel` that had simply stopped
        working.
        """
        conn = db.connect()
        job_id = self.running(conn, os.getpid(), self.now())
        rc, sent, out = self.cancel(job_id)
        self.assertEqual(rc, 0)
        self.assertEqual(sent, [(os.getpid(), signal.SIGTERM)])
        self.assertIn("signalled", out)

    def test_cancel_refuses_a_wrapper_pid_with_no_recorded_start_time(self):
        """Half an identity is not one. `db.claim` cannot produce this shape
        and the v1->v2 migration scrubs it, so it means a hand-edited
        database or a `procs.pid_started()` that returned None at claim time --
        and a bare pid off a hand-edited row is exactly what must not be
        signalled. `cancel --force` is what retires such a row.
        """
        conn = db.connect()
        job_id = self.running(conn, os.getpid(), None)
        rc, sent, out = self.cancel(job_id)
        self.assertEqual(rc, 0)
        self.assertEqual(sent, [])
        self.assertIn("no recorded start time", out)

    def test_cancel_still_signals_a_granted_run_kind_client_pid(self):
        """The one bare pid that remains, pinned so it is a decision rather
        than a leftover: between the grant and the claim a run-kind row's
        `client_pid` IS the live `xcq run` process, and no column records
        that process's start time to check it against. `XCQ_GRANT_TIMEOUT`
        bounds the state, so the pid is seconds old rather than hours.
        """
        conn = db.connect()
        job_id = db.enqueue(conn, mode="exclusive", kind="run",
                            argv=["/usr/bin/true"], cwd="/tmp", label="t",
                            client_pid=os.getpid())
        db.grant(conn, job_id)
        rc, sent, out = self.cancel(job_id)
        self.assertEqual(rc, 0)
        self.assertEqual(sent, [(os.getpid(), signal.SIGTERM)])
        self.assertIn("signalled", out)

    def test_cancel_never_signals_a_granted_submit_kind_client_pid(self):
        """A submit-kind row's `client_pid` is the long-gone submitter, not
        an owner, so it is never signalled.
        """
        conn = db.connect()
        job_id = db.enqueue(conn, mode="exclusive", kind="submit",
                            argv=["/usr/bin/true"], cwd="/tmp", label="t",
                            client_pid=os.getpid())
        db.grant(conn, job_id)
        rc, sent, out = self.cancel(job_id)
        self.assertEqual(rc, 0)
        self.assertEqual(sent, [])
        self.assertIn("no owner recorded yet", out)

    def test_cancel_does_not_signal_a_recycled_run_kind_wrapper_pid(self):
        """The guard again, on the row shape `xcq run` actually makes --
        the common one. The tests above build submit-kind `running`
        rows, so on their own they would stay green if run-kind rows were
        routed through a bare `wrapper_pid or client_pid` signal.
        """
        conn = db.connect()
        job_id = self.running(conn, os.getpid(), "Mon Jan  1 00:00:00 1990",
                              kind="run")
        rc, sent, out = self.cancel(job_id)
        self.assertEqual(rc, 0)
        self.assertEqual(sent, [])
        self.assertIn("is gone", out)

    def test_cancel_never_signals_a_running_run_kind_client_pid(self):
        """The `client_pid` fallback is for the grant-to-claim window only.
        A `running` run-kind row with no `wrapper_pid` -- hand-edited, since
        `claim` always records one -- has a `client_pid` from enqueue time
        that may be hours old and that no grant timeout bounds, so it is not
        signalled.
        """
        conn = db.connect()
        job_id = self.running(conn, os.getpid(), self.now(), kind="run")
        conn.execute("UPDATE jobs SET wrapper_pid=NULL, wrapper_started=NULL"
                     " WHERE id=?", (job_id,))
        rc, sent, out = self.cancel(job_id)
        self.assertEqual(rc, 0)
        self.assertEqual(sent, [])
        self.assertIn("no owner recorded yet", out)


class TestServeResilience(TempHome):
    def test_a_raising_tick_does_not_escape_serve(self):
        """The try/except in serve() is the one thing standing between
        a single bad tick and a daemon that grants nothing for every
        project on the machine, forever. Proven by observing WHILE it
        happens, not after: tick is mocked to raise, and time.sleep (the
        very next statement after the try/except) is mocked to raise a
        distinct, otherwise-impossible exception. Reaching time.sleep at
        all is only possible if the tick's exception was caught rather
        than left to propagate — if the try/except were absent (or too
        narrow), the RuntimeError from tick would come out of serve()
        directly and this test would see that exception, not ours.
        """
        calls = {"n": 0}

        def boom(_conn):
            calls["n"] += 1
            raise RuntimeError("boom")

        class StopLoop(Exception):
            pass

        def stop(_seconds):
            raise StopLoop

        with mock.patch.object(daemon, "tick", side_effect=boom), \
                mock.patch.object(daemon.time, "sleep", side_effect=stop):
            with self.assertRaises(StopLoop):
                daemon.serve(poll=0)
        self.assertEqual(calls["n"], 1)

    def test_a_raising_heartbeat_does_not_escape_serve(self):
        """The heartbeat write is one more statement that can raise (a
        full disk, a busy-timeout db lock, a removed $XCQ_HOME), so it
        must sit inside the try/except that guards tick: an exception
        there would otherwise kill the daemon exactly the way an unguarded
        tick would. Same proof shape: reaching time.sleep is only possible
        if the heartbeat's own exception was caught, not left to escape.
        """
        calls = {"n": 0}

        def boom(_conn, _pid):
            calls["n"] += 1
            raise RuntimeError("boom")

        class StopLoop(Exception):
            pass

        def stop(_seconds):
            raise StopLoop

        with mock.patch.object(daemon.db, "heartbeat", side_effect=boom), \
                mock.patch.object(daemon.time, "sleep", side_effect=stop):
            with self.assertRaises(StopLoop):
                daemon.serve(poll=0)
        self.assertEqual(calls["n"], 1)


class TestServeExitsOnSustainedFailure(TempHome):
    """A daemon whose every tick fails exits 1, so launchd starts a fresh
    process with a fresh connection, instead of logging a failure every poll
    forever. The rule needs both FAIL_EXIT_COUNT consecutive failures and a
    span of FAIL_EXIT_SECONDS; one success resets both.
    """

    def serve(self, tick):
        """Runs serve(poll=0.01) with `tick(stop)` in place of daemon.tick.
        signal.signal is recorded rather than installed, and stop() calls the
        recorded SIGTERM handler, which is what a real SIGTERM would do."""
        handlers = {}

        def record(sig, handler):
            handlers[sig] = handler

        def stop():
            handlers[signal.SIGTERM](signal.SIGTERM, None)

        err = io.StringIO()
        with mock.patch.object(daemon, "tick",
                               side_effect=lambda _conn: tick(stop)), \
                mock.patch.object(daemon.signal, "signal", side_effect=record), \
                contextlib.redirect_stderr(err):
            rc = daemon.serve(poll=0.01)
        return rc, err.getvalue()

    def test_serve_exits_1_after_sustained_failure(self):
        t0 = time.monotonic()

        def tick(stop):
            # The bound: a serve that never exits is stopped after 5 s and
            # returns 0, which fails the assertion instead of hanging.
            if time.monotonic() - t0 > 5:
                stop()
            raise RuntimeError("boom")

        with mock.patch.object(daemon, "FAIL_EXIT_SECONDS", 0.3):
            rc, err = self.serve(tick)
        self.assertEqual(rc, 1)
        self.assertLess(time.monotonic() - t0, 5)
        self.assertIn("consecutive tick failures", err)

    def test_one_success_resets_the_count(self):
        # FAIL_EXIT_SECONDS is 0 so that only the count decides: without the
        # reset, the first failure after the success would be the tenth.
        calls = {"n": 0}

        def tick(stop):
            calls["n"] += 1
            if calls["n"] == 10:
                return
            if calls["n"] == 20:
                stop()
                return
            raise RuntimeError("boom")

        with mock.patch.object(daemon, "FAIL_EXIT_SECONDS", 0.0):
            rc, err = self.serve(tick)
        self.assertEqual(rc, 0)
        self.assertEqual(calls["n"], 20)
        self.assertNotIn("consecutive tick failures", err)

    def test_ten_fast_failures_do_not_exit(self):
        # Twice FAIL_EXIT_COUNT failures at a 0.01 s poll span well under the
        # real FAIL_EXIT_SECONDS, so the count alone must not end the daemon.
        # Read outside tick: an exception inside it is swallowed by serve.
        failures = 2 * daemon.FAIL_EXIT_COUNT
        calls = {"n": 0}

        def tick(stop):
            calls["n"] += 1
            if calls["n"] > failures:
                stop()
                return
            raise RuntimeError("boom")

        rc, err = self.serve(tick)
        self.assertEqual(rc, 0)
        self.assertEqual(calls["n"], failures + 1)
        self.assertNotIn("consecutive tick failures", err)


class TestClaimTurn(TempHome):
    """cmd_run must never call runner.run_claimed unless claim_turn actually
    won the turn — ignoring db.claim's return value and always breaking out
    of the retry loop is exactly the bug this guards.
    No thread, no clock: await_turn is driven to report "granted" once and
    then "timeout" — the real shape of the retry loop when a grant is
    revoked before the claim and never re-earned before the deadline — and
    db.claim is forced to always fail, so a correct claim_turn must give up
    rather than run the job.
    """

    def test_a_failed_claim_never_runs_the_job(self):
        calls = []

        def spy(*_args, **_kwargs):
            calls.append(1)
            return 0

        with mock.patch.object(cli, "await_turn",
                               side_effect=["granted", "timeout"]), \
                mock.patch.object(cli.db, "claim", return_value=False), \
                mock.patch.object(cli.daemon, "ensure_daemon"), \
                mock.patch.object(cli.runner, "run_claimed", side_effect=spy):
            rc = cli.cmd_run(["--shared", "--", "/usr/bin/true"])
        self.assertEqual(rc, 75)
        self.assertEqual(calls, [])

    def test_an_unreadable_start_time_cancels_instead_of_claiming(self):
        conn = db.connect()
        job_id = db.enqueue(conn, mode="shared", kind="run",
                            argv=["/bin/true"], cwd="/tmp", label="true")
        db.grant(conn, job_id)
        err = io.StringIO()
        with mock.patch.object(cli.procs, "pid_started", return_value=None), \
                mock.patch.object(cli, "await_turn", return_value="granted"), \
                contextlib.redirect_stderr(err):
            self.assertFalse(cli.claim_turn(conn, job_id, time.time() + 60))
        row = db.get(conn, job_id)
        self.assertEqual(row["state"], "cancelled")
        self.assertIn("start time", row["reason"])
        self.assertIn("start time", err.getvalue())


class TestInterruptBeforeTheJobStarts(TempHome):
    """A SIGINT, SIGTERM or SIGHUP after the claim and before `locks.spawn`
    installs its own handlers. `run_claimed` is faked, and the handler
    `cmd_run` installed is called directly: no signal is sent."""

    SIGS = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)

    def setUp(self):
        super().setUp()
        saved, mask = self.signal_state()

        def restore():
            for s, h in saved.items():
                signal.signal(s, h)
            signal.pthread_sigmask(signal.SIG_SETMASK, mask)
        self.addCleanup(restore)
        # `cmd_run` leaves a SIGHUP that is already ignored alone, so one
        # inherited ignored (a suite run under nohup) would leave nothing
        # for these tests to call.
        signal.signal(signal.SIGHUP, signal.SIG_DFL)

    def signal_state(self):
        """The handlers for SIGS, and this thread's signal mask."""
        return ({s: signal.getsignal(s) for s in self.SIGS},
                signal.pthread_sigmask(signal.SIG_BLOCK, []))

    def run_with(self, run_claimed, finish=None):
        """cmd_run with the turn granted at once; returns (rc, the row,
        stderr, whether the signal handlers and mask were restored)."""
        def granted(conn, job_id, _deadline):
            db.grant(conn, job_id)
            return "granted"

        before = self.signal_state()
        err = io.StringIO()
        with contextlib.ExitStack() as stack:
            stack.enter_context(mock.patch.object(cli, "await_turn", granted))
            stack.enter_context(
                mock.patch.object(cli.daemon, "ensure_daemon"))
            stack.enter_context(mock.patch.object(
                cli.runner, "run_claimed", side_effect=run_claimed))
            if finish is not None:
                stack.enter_context(mock.patch.object(
                    cli.db, "finish", side_effect=finish))
            stack.enter_context(contextlib.redirect_stderr(err))
            rc = cli.cmd_run(["--shared", "--", "/usr/bin/true"])
        restored = before == self.signal_state()
        conn = db.connect()
        row = db.by_state(conn, ("waiting", "granted", "running", "done",
                                 "cancelled", "lost"))[-1]
        return rc, row, err.getvalue(), restored

    @staticmethod
    def deliver(sig):
        signal.getsignal(sig)(sig, None)

    def test_a_cancel_reason_survives_and_is_reported(self):
        def cancelled_in_the_wait(conn, job, **_kw):
            db.request_cancel(conn, job["id"], "cancelled by the test")
            self.deliver(signal.SIGTERM)

        rc, row, err, restored = self.run_with(cancelled_in_the_wait)
        self.assertEqual(rc, 143)
        self.assertEqual(row["state"], "cancelled")
        self.assertEqual(row["reason"], "cancelled by the test")
        self.assertIn("xcq: #%d ended: cancelled by the test\n" % row["id"],
                      err)
        self.assertTrue(restored)

    def test_a_ctrl_c_alone_says_the_job_had_not_started(self):
        rc, row, err, restored = self.run_with(
            lambda conn, job, **_kw: self.deliver(signal.SIGINT))
        self.assertEqual(rc, 130)
        self.assertEqual(row["state"], "cancelled")
        self.assertEqual(row["reason"], cli.INTERRUPTED_BEFORE_START)
        self.assertNotIn("ended:", err)
        self.assertTrue(restored)

    def test_a_ctrl_c_during_finish_after_a_refusal_is_not_a_traceback(self):
        real_finish = db.finish

        def refused(conn, job, **_kw):
            db.mark(conn, job["id"], "lost", "refused by the test")
            return 75

        def finish(conn, job_id, rc):
            self.deliver(signal.SIGINT)
            return real_finish(conn, job_id, rc)

        rc, row, _err, restored = self.run_with(refused, finish=finish)
        self.assertEqual(rc, 130)
        self.assertEqual(row["state"], "lost")
        self.assertEqual(row["reason"], "refused by the test")
        self.assertTrue(restored)

    def test_sighup_during_the_acquire_wait_cancels_the_row(self):
        rc, row, _err, restored = self.run_with(
            lambda conn, job, **_kw: self.deliver(signal.SIGHUP))
        self.assertEqual(rc, 129)
        self.assertEqual(row["state"], "cancelled")
        self.assertEqual(row["reason"], cli.INTERRUPTED_BEFORE_START)
        self.assertTrue(restored)


class TestSignalWindows(TempHome):
    """SIGHUP is handled like SIGINT and SIGTERM, and `cmd_run` changes its
    handlers only while those signals are blocked. A spy on `signal.signal`
    records what is installed and the mask at that moment; no signal is
    sent. The handlers and the mask are put back after every test, so the
    rest of the suite runs with signals unblocked."""

    SIGS = TestInterruptBeforeTheJobStarts.SIGS
    signal_state = TestInterruptBeforeTheJobStarts.signal_state
    run_with = TestInterruptBeforeTheJobStarts.run_with

    def setUp(self):
        super().setUp()
        saved, mask = self.signal_state()

        def restore():
            for s, h in saved.items():
                signal.signal(s, h)
            signal.pthread_sigmask(signal.SIG_SETMASK, mask)
        self.addCleanup(restore)
        # Not ignored, whatever the suite inherited: `cmd_run` leaves an
        # ignored SIGHUP alone (a suite run under nohup).
        signal.signal(signal.SIGHUP, signal.SIG_DFL)
        # Unblocked at the start whatever ran before: with these already
        # blocked, every mask the spy records would pass.
        signal.pthread_sigmask(signal.SIG_UNBLOCK, self.SIGS)

    def spied_run(self):
        """One successful `cmd_run`; returns a (signum, handler, mask) for
        every `signal.signal` call, in order."""
        calls = []
        real = signal.signal

        def spy(signum, handler):
            calls.append((signum, handler,
                          set(signal.pthread_sigmask(signal.SIG_BLOCK, []))))
            return real(signum, handler)

        with mock.patch.object(cli.signal, "signal", spy):
            rc, row, _err, restored = self.run_with(
                lambda conn, job, **_kw: 0)
        self.assertEqual(rc, 0)
        self.assertEqual(row["state"], "done")
        self.assertTrue(restored)
        return calls

    def test_sighup_while_waiting_cancels_the_row(self):
        before = self.signal_state()
        ids = []

        def hung_up(_conn, job_id, _deadline):
            ids.append(job_id)
            signal.getsignal(signal.SIGHUP)(signal.SIGHUP, None)

        with mock.patch.object(cli, "await_turn", hung_up), \
                mock.patch.object(cli.daemon, "ensure_daemon"), \
                contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as caught:
                cli.cmd_run(["--shared", "--", "/usr/bin/true"])
        self.assertEqual(caught.exception.code, 129)
        row = db.get(db.connect(), ids[0])
        self.assertEqual(row["state"], "cancelled")
        self.assertEqual(row["reason"], "interrupted while waiting")
        self.assertEqual(before, self.signal_state())

    def test_handlers_change_only_while_signals_are_blocked(self):
        calls = self.spied_run()
        self.assertTrue(calls)
        for signum, handler, mask in calls:
            self.assertEqual(set(cli._HANDLED) - mask, set(),
                             "unblocked while installing %r for %r"
                             % (handler, signum))

    def test_sigint_never_falls_back_to_the_default_between_claim_and_run(
            self):
        original = signal.getsignal(signal.SIGINT)
        installed = [handler for signum, handler, _mask in self.spied_run()
                     if signum == signal.SIGINT]
        self.assertEqual(len(installed), 3, installed)
        self.assertEqual([h.__name__ for h in installed[:2]],
                         ["bail", "interrupted"])
        self.assertIs(installed[2], original)

    def test_a_sighup_ignored_on_entry_stays_ignored(self):
        """As under nohup: the job must inherit the ignore, and a hangup
        must not cancel anything."""
        signal.signal(signal.SIGHUP, signal.SIG_IGN)
        calls = self.spied_run()
        self.assertEqual([c for c in calls if c[0] == signal.SIGHUP], [])
        self.assertIs(signal.getsignal(signal.SIGHUP), signal.SIG_IGN)
        for sig in (signal.SIGINT, signal.SIGTERM):
            names = [getattr(handler, "__name__", None)
                     for signum, handler, _mask in calls if signum == sig]
            self.assertEqual(names[:2], ["bail", "interrupted"], sig)

    def signal_as_the_handlers_are_restored(self, run_claimed):
        """`run_with`, with the installed SIGINT handler called just before
        `cmd_run`'s `finally` restores the originals. Where `spawn` never
        replaced it, that handler is still `interrupted`. Returns run_with's
        tuple, after checking the handler called was `interrupted` and that
        nothing escaped."""
        real_swap = cli._swap_handlers
        fired = []

        def swap(pairs):
            names = {getattr(h, "__name__", None) for _s, h in pairs}
            if not {"bail", "interrupted"} & names:
                handler = signal.getsignal(signal.SIGINT)
                fired.append(handler.__name__)
                handler(signal.SIGINT, None)
            return real_swap(pairs)

        with mock.patch.object(cli, "_swap_handlers", swap):
            result = self.run_with(run_claimed)
        self.assertEqual(fired, ["interrupted"])
        return result

    def test_a_signal_as_the_handlers_are_restored_after_a_success(self):
        rc, row, _err, restored = self.signal_as_the_handlers_are_restored(
            lambda conn, job, **_kw: 0)
        self.assertEqual(rc, 0)
        self.assertEqual(row["state"], "done")
        self.assertTrue(restored)

    def test_a_signal_as_the_handlers_are_restored_after_a_refusal(self):
        def refused(conn, job, **_kw):
            db.mark(conn, job["id"], "lost", "refused by the test")
            return 75

        rc, row, _err, restored = self.signal_as_the_handlers_are_restored(
            refused)
        self.assertEqual(rc, 75)
        self.assertEqual(row["state"], "lost")
        self.assertEqual(row["reason"], "refused by the test")
        self.assertTrue(restored)

    def test_a_signal_as_the_handlers_are_restored_after_an_interrupt(self):
        """The second signal finds `interrupted` disarmed by the first: it
        neither raises nor reports the cancel a second time."""
        def cancelled_in_the_wait(conn, job, **_kw):
            db.request_cancel(conn, job["id"], "cancelled by the test")
            signal.getsignal(signal.SIGTERM)(signal.SIGTERM, None)

        rc, row, err, restored = self.signal_as_the_handlers_are_restored(
            cancelled_in_the_wait)
        self.assertEqual(rc, 143)
        self.assertEqual(row["state"], "cancelled")
        self.assertEqual(row["reason"], "cancelled by the test")
        self.assertEqual(err.count("ended:"), 1, err)
        self.assertTrue(restored)

    def test_a_handler_raising_from_the_block_leaves_the_mask_as_it_was(self):
        """A signal that arrived just before the block has its handler run
        inside the blocking `pthread_sigmask` call. The fake below raises
        there, as that handler would; the swap must not happen, and the
        mask must not stay blocked."""
        before = signal.pthread_sigmask(signal.SIG_BLOCK, [])
        handler = signal.getsignal(signal.SIGHUP)
        real = signal.pthread_sigmask

        class Raised(Exception):
            pass

        def raises_once_blocked(how, mask):
            result = real(how, mask)
            if how == signal.SIG_BLOCK and set(mask) == set(cli._HANDLED):
                raise Raised()
            return result

        with mock.patch.object(cli.signal, "pthread_sigmask",
                               raises_once_blocked):
            with self.assertRaises(Raised):
                cli._swap_handlers([(signal.SIGHUP, signal.SIG_IGN)])
        self.assertEqual(signal.pthread_sigmask(signal.SIG_BLOCK, []), before)
        self.assertIs(signal.getsignal(signal.SIGHUP), handler)


class TestAwaitTurnNamesStrangers(TempHome):
    """The E2E shell test
    (`t_a_waiting_exclusive_job_names_the_stranger`) proves `_stranger_wait_
    suffix` end to end for exactly one shape -- one live stranger, no
    tracked holder, nothing raising -- at ~81s a run. These cover the
    branches that test cannot afford to enumerate: empty, one, many, a
    tracked holder pre-empting the check entirely, and the function's own
    failure mode. `db.turn_owners(conn)` runs for real against each test's
    empty, freshly-migrated `XCQ_HOME` (mocking only `daemon.strangers`,
    same pattern as `TestStatusNamesStrangers`), since `_stranger_wait_
    suffix` never inspects its result beyond forwarding it -- `daemon.
    strangers` here is a lambda that ignores both its arguments.
    """

    FAKE_ONE = [procs.Proc(20, 1, "S", "Tue Sep  9 10:00:00 2026",
                           "/x/xcodebuild test -scheme App")]
    FAKE_MANY = FAKE_ONE + [procs.Proc(21, 1, "S", "Tue Sep  9 10:00:05 2026",
                                       "/x/xcodebuild test -scheme Other")]

    def test_no_stranger_and_no_tracked_holder_is_silent(self):
        conn = db.connect()
        with mock.patch.object(cli.daemon, "strangers",
                               lambda snap, owners: []):
            self.assertEqual(cli._stranger_wait_suffix(conn), "")

    def test_one_stranger_is_named_in_the_singular(self):
        conn = db.connect()
        with mock.patch.object(cli.daemon, "strangers",
                               lambda snap, owners: self.FAKE_ONE):
            suffix = cli._stranger_wait_suffix(conn)
        self.assertIn("a stranger holds it: 20", suffix)
        self.assertIn("xcodebuild test -scheme App", suffix)
        self.assertNotIn("strangers hold it", suffix)

    def test_several_strangers_use_the_plural_and_are_all_named(self):
        conn = db.connect()
        with mock.patch.object(cli.daemon, "strangers",
                               lambda snap, owners: self.FAKE_MANY):
            suffix = cli._stranger_wait_suffix(conn)
        self.assertIn("strangers hold it: ", suffix)
        self.assertIn("20 /x/xcodebuild test -scheme App", suffix)
        self.assertIn("21 /x/xcodebuild test -scheme Other", suffix)

    def test_a_tracked_holder_pre_empts_the_stranger_check_entirely(self):
        """Not just "wins" in the return value -- `daemon.strangers` must
        never even run, so it is mocked to raise. The stranger check
        swallows exceptions (see the next test), so a fall-through would be
        silent; the assertion error is raised from the mock and the
        returned suffix is checked, which is why the mock raises rather
        than merely counting calls."""
        conn = db.connect()

        def must_not_be_called(_snap, _owners):
            raise AssertionError("daemon.strangers ran with a tracked holder present")

        with mock.patch.object(cli, "held_by_suffix",
                               lambda name: " — held by t (exclusive, pid 1, 5s)"), \
                mock.patch.object(cli.daemon, "strangers", must_not_be_called):
            suffix = cli._stranger_wait_suffix(conn)
        self.assertEqual(suffix, " — held by t (exclusive, pid 1, 5s)")

    def test_a_raising_stranger_check_degrades_to_silence(self):
        """`_stranger_wait_suffix`'s entire purpose is to keep a wait from
        looking like a hang, so raising out of it is the one outcome worse
        than the silence it exists to fix. Without the guard, this test
        fails with the uncaught OSError."""
        conn = db.connect()

        def boom(_snap, _owners):
            raise OSError("ps exploded")

        with mock.patch.object(cli.daemon, "strangers", boom):
            self.assertEqual(cli._stranger_wait_suffix(conn), "")


class TestCmdExec(TempHome):
    """cmd_exec's claim-failure refusal is the guard that bounds the kill -9 double-spawn window (two
    daemon-spawned wrappers racing to claim one job, only one of which may
    ever run it). Same shape as TestClaimTurn above: patch the claim seam, spy on run_claimed, no thread and no clock.
    """

    def test_a_failed_claim_never_runs_the_job(self):
        calls = []

        def spy(*_args, **_kwargs):
            calls.append(1)
            return 0

        with mock.patch.object(cli.db, "claim", return_value=False), \
                mock.patch.object(cli.runner, "run_claimed", side_effect=spy):
            rc = cli.cmd_exec(["1"])
        self.assertEqual(rc, 75)
        self.assertEqual(calls, [])

    def test_an_env_file_that_cannot_be_removed_does_not_stop_the_job(self):
        conn = db.connect()
        job_id = db.enqueue(conn, mode="shared", kind="submit",
                            argv=["/bin/true"], cwd="/tmp", label="true")
        db.grant(conn, job_id)
        err = io.StringIO()
        with mock.patch.object(
                cli.db, "discard_env",
                side_effect=PermissionError(errno.EACCES, "denied")), \
                mock.patch.object(cli.runner, "run_claimed", return_value=0), \
                contextlib.redirect_stderr(err):
            rc = cli.cmd_exec([str(job_id)])
        self.assertEqual(rc, 0)
        self.assertEqual(db.get(conn, job_id)["state"], "done")
        self.assertIn("env.json", err.getvalue())


class TestCmdExecUnreadableStart(TempHome):
    """A wrapper that cannot read its own start time must cancel the job, not
    claim it with half an identity."""

    def test_an_unreadable_start_time_cancels_and_never_runs(self):
        conn = db.connect()
        job_id = db.enqueue(conn, mode="shared", kind="submit",
                            argv=["/bin/true"], cwd="/tmp", label="true")
        db.grant(conn, job_id)
        err = io.StringIO()
        with mock.patch.object(cli.procs, "pid_started", return_value=None), \
                mock.patch.object(cli.runner, "run_claimed") as run, \
                contextlib.redirect_stderr(err):
            rc = cli.cmd_exec([str(job_id)])
        self.assertEqual(rc, 75)
        row = db.get(conn, job_id)
        self.assertEqual(row["state"], "cancelled")
        self.assertIn("start time", row["reason"])
        run.assert_not_called()


class TestCmdExecCancelledBeforeClaim(TempHome):
    """A cancel that lands between grant and
    claim must actually stop the job, not just relabel it after it ran to
    completion anyway. Deterministic, same shape as TestCmdExec above: a
    real row (so db.cancel_before_claim's precondition has something to
    match), granted and flagged directly through db.*, then run_claimed
    spied to prove it is never reached.
    """

    def test_a_cancelled_granted_job_never_runs(self):
        conn = db.connect()
        job_id = db.enqueue(conn, mode="shared", kind="submit",
                            argv=["/bin/true"], cwd="/tmp", label="true")
        db.grant(conn, job_id)
        db.request_cancel(conn, job_id, "cancelled by the user")

        calls = []

        def spy(*_args, **_kwargs):
            calls.append(1)
            return 0

        with mock.patch.object(cli.runner, "run_claimed", side_effect=spy):
            rc = cli.cmd_exec([str(job_id)])

        self.assertEqual(rc, 75)
        self.assertEqual(calls, [])
        row = db.get(conn, job_id)
        self.assertEqual(row["state"], "cancelled")


class TestSpawnSubmittedMissingEnv(TempHome):
    """A row is schedulable before cli.cmd_submit's env.json write lands.
    Reproduced deterministically here rather than by
    racing the real write: enqueue a submit-kind row and call
    spawn_submitted directly, with no env.json ever written for it — the
    exact shape of a reader landing on the losing side of that window.
    """

    def test_missing_env_json_marks_the_row_lost_not_a_stub_env(self):
        conn = db.connect()
        job_id = db.enqueue(conn, mode="shared", kind="submit",
                            argv=["/bin/true"], cwd="/tmp", label="true")
        job = db.get(conn, job_id)
        with mock.patch.object(daemon.subprocess, "Popen") as popen:
            popen.return_value.pid = 4242  # only reached if the guard fails
            daemon.spawn_submitted(conn, job)
        popen.assert_not_called()
        row = db.get(conn, job_id)
        self.assertEqual(row["state"], "lost")
        self.assertIn("environment not recorded", row["reason"])


class TestCmdSubmitEnvFile(TempHome):
    """env.json holds the submitting shell's whole environment in a
    directory nothing prunes, so it must not be world-readable: it is
    written at 0600 with SSH_AUTH_SOCK, OLDPWD and TERM_SESSION_ID (and
    XCQ_HELD/XCQ_TURN) scrubbed.
    """

    def test_env_json_is_written_privately_and_scrubbed(self):
        # XCQ_HELD and XCQ_TURN are planted exactly as the other three keys
        # are, so their absence below is proven by the scrub, not by an
        # environment that never had them.
        added = ("SSH_AUTH_SOCK", "OLDPWD", "TERM_SESSION_ID",
                 "XCQ_HELD", "XCQ_TURN")
        olds = dict((k, os.environ.get(k)) for k in added)
        os.environ["SSH_AUTH_SOCK"] = "/tmp/some-agent.sock"
        os.environ["OLDPWD"] = "/somewhere/else"
        os.environ["TERM_SESSION_ID"] = "w0t0p0:deadbeef"
        os.environ["XCQ_HELD"] = json.dumps({"/some/root": {"machine": "shared"}})
        os.environ["XCQ_TURN"] = "99"
        try:
            # cmd_submit prints the job id — an output contract
            # xcq-test.sh's own submit calls depend on — so it is captured
            # and asserted, not just silenced.
            out = io.StringIO()
            with mock.patch.object(cli.daemon, "ensure_daemon"), \
                    contextlib.redirect_stdout(out):
                rc = cli.cmd_submit(["--shared", "--", "/bin/true"])
        finally:
            for k, v in olds.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v
        self.assertEqual(rc, 0)
        self.assertEqual(out.getvalue().strip(), "1")

        p = os.path.join(db.jobs_dir(1), "env.json")
        mode = stat.S_IMODE(os.stat(p).st_mode)
        self.assertEqual(mode, 0o600)
        with open(p) as f:
            env = json.load(f)
        for k in added:
            self.assertNotIn(k, env)


class TestCmdSubmitCoalesceKey(TempHome):
    """coalesce_key actually reaches the row, rather than only being
    computed and discarded.
    """

    def test_an_explicit_coalesce_key_reaches_the_row(self):
        out = io.StringIO()
        with mock.patch.object(cli.daemon, "ensure_daemon"), \
                contextlib.redirect_stdout(out):
            cli.cmd_submit(["--shared", "--coalesce-key", "my-explicit-key",
                            "--", "/bin/true"])
        self.assertEqual(out.getvalue().strip(), "1")
        conn = db.connect()
        row = db.get(conn, 1)
        self.assertEqual(row["coalesce_key"], "my-explicit-key")

    def test_no_coalesce_leaves_the_row_with_no_key(self):
        # TempHome does not chdir, so without this
        # mock cmd_submit's gitinfo.coalesce_key call runs against xcq's own
        # checkout — a clean tree makes coalesce_key return None on its own,
        # and the row's key is then None whether or not --no-coalesce is
        # actually wired. A sentinel return value makes the assertion
        # discriminate regardless of the real repo's working-tree state:
        # if --no-coalesce were broken and the sentinel reached the row,
        # this would fail instead of passing by accident.
        out = io.StringIO()
        with mock.patch.object(cli.daemon, "ensure_daemon"), \
                mock.patch.object(cli.gitinfo, "coalesce_key",
                                  return_value="should-never-be-used"), \
                contextlib.redirect_stdout(out):
            cli.cmd_submit(["--shared", "--no-coalesce", "--", "/bin/true"])
        self.assertEqual(out.getvalue().strip(), "1")
        conn = db.connect()
        row = db.get(conn, 1)
        self.assertIsNone(row["coalesce_key"])


class TestConnectFirstConnectRace(TempHome):
    """The first connect to a brand-new queue.db is a race, and the loser
    must not die.

    Converting a rollback-journal database to WAL needs exclusive access,
    and when another connection already holds a WRITE lock — which is what
    a second process doing this very conversion holds — SQLite refuses with
    SQLITE_BUSY and never calls the busy handler. Setting busy_timeout
    first changes nothing; the retry in `db._enter_wal` is what makes the
    loser wait. The daemon is the most visible casualty of getting this
    wrong — it would die at startup on an unhandled OperationalError,
    leaving `ensure_daemon` to exit 69 and the whole machine with no queue.

    The fixture's holder must take a write lock (`BEGIN IMMEDIATE`), not a
    plain READ transaction. A reader looks like the same race and is not:
    `busy_timeout` waits a reader out perfectly well, so a reader fixture
    would pass even with the retry deleted. A write lock reproduces the
    real refusal exactly: immediate, with no busy handler called. Two
    assertions keep it honest — `journal_mode` really is `wal`
    afterwards, and `connect` really did have to wait, so a fixture that
    ever stopped contending fails here instead of going quiet.
    """

    HOLDER = """
import sqlite3, sys, time
p = sys.argv[1]
c = sqlite3.connect(p, isolation_level=None)
c.execute("PRAGMA journal_mode=delete")
c.execute("CREATE TABLE IF NOT EXISTS probe (x)")
c.execute("BEGIN IMMEDIATE")
c.execute("INSERT INTO probe VALUES (1)")
sys.stdout.write("held\\n")
sys.stdout.flush()
time.sleep(float(sys.argv[2]))
c.execute("COMMIT")
"""

    def test_connect_waits_out_a_writer_on_a_not_yet_wal_database(self):
        script = os.path.join(self.home, "holder.py")
        with open(script, "w") as f:
            f.write(self.HOLDER)
        proc = subprocess.Popen(
            ["/usr/bin/python3", script, db.path(), "0.6"],
            stdout=subprocess.PIPE)
        try:
            self.assertEqual(proc.stdout.readline(), b"held\n")
            started = time.time()
            conn = db.connect()
            waited = time.time() - started
        finally:
            proc.stdout.close()
            proc.wait(timeout=10)
        self.assertEqual(db.journal_mode(conn), "wal")
        self.assertGreater(waited, 0.2,
                           "the holder never actually contended, so this "
                           "test proves nothing")


class TestSubmitStaging(TempHome):
    """A submitted row must not be schedulable before the job is complete.

    `cmd_submit` has to INSERT before it can write `jobs/<id>/env.json`,
    because the id names the directory — and were that row `waiting` in
    the meantime, the daemon could grant it, spawn its wrapper, find no
    environment recorded and mark the job `lost`. The caller's job would
    then silently not happen, intermittently and more often under load.
    The row is therefore `staged` until its environment is recorded.
    """

    def _submit(self, *argv):
        out = io.StringIO()
        with mock.patch.object(cli.daemon, "ensure_daemon"), \
                mock.patch.object(cli.gitinfo, "coalesce_key",
                                  return_value=None), \
                contextlib.redirect_stdout(out):
            rc = cli.cmd_submit(list(argv))
        return rc, out.getvalue().strip()

    def staged(self, conn, **over):
        fields = dict(mode="shared", kind="submit", argv=["/bin/true"],
                      cwd="/tmp", label="x", client_pid=os.getpid(),
                      staged=True)
        fields.update(over)
        return db.enqueue(conn, **fields)

    def test_the_row_is_not_schedulable_until_its_environment_is_recorded(self):
        """The discriminating assertion, taken at the only moment that can
        tell a correct submit from a premature one: inside `publish` itself. Polling from
        outside cannot — the whole window is one `os.replace` wide."""
        seen = {}
        real_publish = db.publish

        def spy(conn, job_id):
            seen["schedulable"] = [
                r["id"] for r in db.by_state(conn, ("waiting",))]
            seen["env_on_disk"] = os.path.exists(os.path.join(
                locks.home(), "jobs", str(job_id), "env.json"))
            return real_publish(conn, job_id)

        with mock.patch.object(db, "publish", spy):
            rc, printed = self._submit("--shared", "--", "/bin/true")
        self.assertEqual((rc, printed), (0, "1"))
        self.assertEqual(seen["schedulable"], [],
                         "the row was schedulable before it was complete")
        self.assertTrue(seen["env_on_disk"],
                        "publish ran before env.json landed")

    def test_a_submitted_row_ends_up_waiting(self):
        rc, printed = self._submit("--shared", "--", "/bin/true")
        self.assertEqual((rc, printed), (0, "1"))
        conn = db.connect()
        self.assertEqual(db.get(conn, 1)["state"], "waiting")

    def test_a_submitted_row_records_its_submitter(self):
        """reconcile's staged sweep has nothing to judge without this."""
        self._submit("--shared", "--", "/bin/true")
        conn = db.connect()
        self.assertEqual(db.get(conn, 1)["client_pid"], os.getpid())

    def test_the_daemon_never_grants_a_staged_row(self):
        conn = db.connect()
        job_id = self.staged(conn)
        daemon.tick(conn)
        self.assertEqual(db.get(conn, job_id)["state"], "staged")

    def test_publish_makes_a_staged_row_schedulable(self):
        """The inverse of the test above, and it has to be here: "nothing
        grants a staged row" is also true of a row that can never be
        granted at all, so the staging state needs its own proof that it
        is a door and not a wall. Asserted through the query the scheduler
        itself reads, rather than by ticking: a tick would spawn a real
        wrapper for a row whose env.json this fixture never wrote, and so
        would land on `spawn_submitted`'s MissingEnv backstop instead of
        on `publish`."""
        conn = db.connect()
        job_id = self.staged(conn)
        self.assertEqual(db.by_state(conn, ("waiting",)), [])
        self.assertTrue(db.publish(conn, job_id))
        self.assertEqual([r["id"] for r in db.by_state(conn, ("waiting",))],
                         [job_id])

    def test_publish_refuses_a_row_that_is_not_staged(self):
        conn = db.connect()
        job_id = self.staged(conn, staged=False)
        self.assertFalse(db.publish(conn, job_id))

    def test_reconcile_retires_a_staged_row_whose_submitter_died(self):
        conn = db.connect()
        job_id = self.staged(conn, client_pid=_dead_pid())
        daemon.reconcile(conn)
        row = db.get(conn, job_id)
        self.assertEqual(row["state"], "lost")
        self.assertIn("submitter vanished", row["reason"])

    def test_reconcile_leaves_a_live_submitters_staged_row_alone(self):
        """The half that matters under load: a submitter still writing
        env.json on a busy machine must not have its row retired underneath
        it. No budget is involved — only liveness — so this cannot become
        a timing race however slow the machine gets."""
        conn = db.connect()
        job_id = self.staged(conn, client_pid=os.getpid())
        daemon.reconcile(conn, timeout=0)
        self.assertEqual(db.get(conn, job_id)["state"], "staged")

    def test_lose_staged_leaves_a_published_row_alone(self):
        """`db.mark`'s guard would stamp `lost` over a row that reached
        `waiting` between the liveness check and the write — which is the
        healthy case. `lose_staged` is preconditioned on `staged` exactly."""
        conn = db.connect()
        job_id = self.staged(conn)
        self.assertTrue(db.publish(conn, job_id))
        self.assertFalse(db.lose_staged(conn, job_id, "should not land"))
        row = db.get(conn, job_id)
        self.assertEqual(row["state"], "waiting")
        self.assertIsNone(row["reason"])

    def test_status_all_can_see_a_staged_row(self):
        """`staged` is the one state no other reader selects, so without
        it in `--all` a row stranded there would be invisible."""
        conn = db.connect()
        self.staged(conn)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            cli.cmd_status(["--all", "--json"])
        states = [r["state"] for r in json.loads(out.getvalue())["jobs"]]
        self.assertEqual(states, ["staged"])


class TestSupersedeAgainstAStagedRow(TempHome):
    """Coalescing must see a row that is still `staged`.

    `supersede` matching only `state='waiting'` would miss every row whose
    `env.json` has not landed yet, so two concurrent same-key submits
    **both ran**: the newer one superseded nothing, and the older one then
    published itself and ran anyway. The window is the duration of an
    `env.json` write.

    The sequential supersession test cannot see this — they submit
    sequentially, so the older row is always `waiting` by the time the
    newer one arrives. This one holds the older submitter at exactly the
    point that matters, inside its own `publish` call, which is the only
    seam where the row is guaranteed to still be `staged`.
    """

    KEY = "the-same-key"

    def submit(self):
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.object(cli.daemon, "ensure_daemon"), \
                contextlib.redirect_stdout(out), \
                contextlib.redirect_stderr(err):
            rc = cli.cmd_submit(["--shared", "--coalesce-key", self.KEY,
                                 "--", "/bin/true"])
        return rc, out.getvalue().strip(), err.getvalue()

    def test_a_newer_same_key_submit_supersedes_a_still_staged_row(self):
        inner = {}
        real_publish = db.publish

        def newer_submit_lands_first(conn, job_id):
            # The second submit runs here: after the first row exists and
            # its env.json is written, but before it is published — so the
            # first row is still `staged`, which is the whole race.
            #
            # The flag goes up BEFORE recursing, not after: the inner
            # submit calls this same patched publish, and a guard keyed on
            # the result being assigned yet would re-enter forever.
            if not inner.get("started"):
                inner["started"] = True
                inner["rc"], inner["id"], inner["err"] = self.submit()
            return real_publish(conn, job_id)

        with mock.patch.object(db, "publish", newer_submit_lands_first):
            rc1, printed1, err1 = self.submit()

        conn = db.connect()

        # FIRST, because it is the property this test is about and what a
        # reader of a red run needs to see: only ONE job can run.
        # Asserted through the query the scheduler itself reads, which is
        # what "runs" reduces to — a row no `by_state` caller returns is a
        # row `sched.grants` can never be offered. A `supersede` that
        # ignores staged rows reports [1, 2] here: both ran.
        self.assertEqual([r["id"] for r in db.by_state(conn, ("waiting",))],
                         [2], "both same-key submits are schedulable")

        # The newer submit is the one that survives, and it printed its id.
        self.assertEqual((inner["rc"], inner["id"]), (0, "2"))

        # The older submit is told it was superseded, and exits 75 — not 0,
        # and not with an id a caller would then wait on.
        self.assertEqual(rc1, locks.EX_TEMPFAIL)
        self.assertEqual(printed1, "")
        self.assertIn("superseded by #2", err1)

        older, newer = db.get(conn, 1), db.get(conn, 2)
        self.assertEqual(older["state"], "cancelled")
        self.assertEqual(older["reason"], "superseded by #2")
        self.assertEqual(newer["state"], "waiting")

    def _submit_whose_publish_loses_the_row(self, retire):
        """Run a real cmd_submit whose `publish` finds the row already gone,
        retired by `retire`. That is the only way to reach either branch."""
        def failing_publish(conn, job_id):
            retire(conn, job_id)
            return False
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.object(cli.daemon, "ensure_daemon"), \
                mock.patch.object(db, "publish", failing_publish), \
                contextlib.redirect_stdout(out), \
                contextlib.redirect_stderr(err):
            rc = cli.cmd_submit(["--shared", "--coalesce-key", self.KEY,
                                 "--", "/bin/true"])
        return rc, out.getvalue().strip(), err.getvalue()

    def test_a_superseded_submit_says_superseded(self):
        rc, printed, err = self._submit_whose_publish_loses_the_row(
            lambda conn, jid: conn.execute(
                "UPDATE jobs SET state='cancelled',"
                " reason='superseded by #99' WHERE id=?", (jid,)))
        self.assertEqual(rc, locks.EX_TEMPFAIL)
        self.assertEqual(printed, "")
        self.assertIn("superseded by #99", err)
        self.assertNotIn("could not be queued", err)

    def test_a_swept_submit_says_it_could_not_be_queued(self):
        """The other cause, and the reason the two must not share a
        message: the staged sweep retiring a row whose submitter is still
        running is an anomaly, and wording it "superseded" would send
        someone looking for a rival submission that never existed."""
        rc, printed, err = self._submit_whose_publish_loses_the_row(
            lambda conn, jid: db.lose_staged(
                conn, jid, "the submitter vanished before the job was complete"))
        self.assertEqual(rc, locks.EX_TEMPFAIL)
        self.assertEqual(printed, "")
        self.assertIn("could not be queued", err)
        self.assertIn("lost", err)
        self.assertNotIn("superseded", err)


class TestCmdLogExitCodes(TempHome):
    """`log` tells apart three cases that could all read as "no output":
    a job id that names nothing, a job whose log has not appeared yet, and
    a job that was cancelled/superseded/lost. The first is 64, matching
    `wait` and `cancel` on the same argv — a typo is a command-line
    mistake, and telling a retry loop 75 ("try again") about one makes it
    spin forever. The second is 75, which is exactly what EX_TEMPFAIL
    means, and names the row's state so it cannot be confused with the
    third.
    """

    class _BytesStdout:
        """`cmd_log` writes to `sys.stdout.buffer`; a StringIO has none."""
        def __init__(self):
            self.buffer = io.BytesIO()

    def test_an_unknown_job_is_a_usage_error(self):
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            rc = cli.cmd_log(["7"])
        self.assertEqual(rc, locks.EX_USAGE)
        self.assertIn("no job #7", err.getvalue())

    def test_an_unknown_job_leaves_no_directory_behind(self):
        """It reached the log through `db.jobs_dir`, which creates the
        directory — so any id a caller typed left one behind for a job
        that never existed, and `db.prune` has no row to judge it by."""
        with contextlib.redirect_stderr(io.StringIO()):
            cli.cmd_log(["7"])
        self.assertFalse(os.path.exists(
            os.path.join(self.home, "jobs", "7")))

    def test_a_job_with_no_output_yet_is_a_temporary_failure(self):
        conn = db.connect()
        job_id = db.enqueue(conn, mode="shared", kind="submit",
                            argv=["/bin/true"], cwd="/tmp", label="x")
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            rc = cli.cmd_log([str(job_id)])
        self.assertEqual(rc, locks.EX_TEMPFAIL)
        self.assertIn("no output yet", err.getvalue())
        self.assertIn("waiting", err.getvalue())

    def test_an_existing_log_is_printed_and_exits_zero(self):
        conn = db.connect()
        job_id = db.enqueue(conn, mode="shared", kind="submit",
                            argv=["/bin/true"], cwd="/tmp", label="x")
        with open(os.path.join(db.jobs_dir(job_id), "stdout.log"), "w") as f:
            f.write("the-jobs-output\n")
        out = self._BytesStdout()
        with mock.patch.object(sys, "stdout", out):
            rc = cli.cmd_log([str(job_id)])
        self.assertEqual(rc, 0)
        self.assertIn(b"the-jobs-output", out.buffer.getvalue())

    def test_log_passes_invalid_utf8_through_unchanged(self):
        conn = db.connect()
        job_id = db.enqueue(conn, mode="shared", kind="submit",
                            argv=["/bin/true"], cwd="/tmp", label="x")
        raw = b"ok \xff\xfe end\n"
        with open(os.path.join(db.jobs_dir(job_id), "stdout.log"), "wb") as f:
            f.write(raw)
        out = self._BytesStdout()
        with mock.patch.object(sys, "stdout", out):
            rc = cli.cmd_log([str(job_id)])
        self.assertEqual(rc, 0)
        self.assertEqual(out.buffer.getvalue(), raw)

    def test_log_follow_passes_invalid_utf8_through_unchanged(self):
        """The same bytes through `-f`, on a job that is already terminal
        so the follow ends once it has read to the end."""
        conn = db.connect()
        job_id = db.enqueue(conn, mode="shared", kind="submit",
                            argv=["/bin/true"], cwd="/tmp", label="x")
        raw = b"ok \xff\xfe end\n"
        with open(os.path.join(db.jobs_dir(job_id), "stdout.log"), "wb") as f:
            f.write(raw)
        db.mark(conn, job_id, "cancelled", "done")
        out = self._BytesStdout()
        with mock.patch.object(sys, "stdout", out):
            rc = cli.cmd_log(["-f", str(job_id)])
        self.assertEqual(rc, 0)
        self.assertEqual(out.buffer.getvalue(), raw)


class TestStatusNamesStrangers(TempHome):
    """A UI test suite failing at assertions that move between runs can
    be caused by one xcodebuild from another project. The `stranger:` line
    turns that into a fact you can read in a second."""

    FAKE = [procs.Proc(20, 1, "S", "Tue Sep  9 10:00:00 2026",
                       "/x/xcodebuild test -scheme App")]

    def test_text_status_names_the_pid_and_the_command(self):
        with mock.patch.object(cli.daemon, "strangers",
                               lambda snap, owners: self.FAKE):
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                cli.cmd_status(["--all"])
        self.assertIn("stranger: 20", out.getvalue())
        self.assertIn("xcodebuild test -scheme App", out.getvalue())

    def test_json_status_carries_the_strangers(self):
        with mock.patch.object(cli.daemon, "strangers",
                               lambda snap, owners: self.FAKE):
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                cli.cmd_status(["--json", "--all"])
        payload = json.loads(out.getvalue())
        self.assertEqual([s["pid"] for s in payload["strangers"]], [20])

    def test_a_clean_machine_says_nothing_about_strangers(self):
        """Silence is the normal case; a status that always mentions strangers
        trains the reader to skip the line."""
        with mock.patch.object(cli.daemon, "strangers",
                               lambda snap, owners: []):
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                cli.cmd_status([])
        self.assertNotIn("stranger", out.getvalue())

    def test_json_strangers_is_always_present_even_when_empty(self):
        """A machine-readable field that appears only sometimes is a trap for
        whoever parses it."""
        with mock.patch.object(cli.daemon, "strangers",
                               lambda snap, owners: []):
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                cli.cmd_status(["--json"])
        self.assertEqual(json.loads(out.getvalue())["strangers"], [])

    def test_text_status_reports_the_strangers_age_not_a_timestamp(self):
        """The `machine:`/`dd-*` lines a few lines above
        already report age via `locks.describe_holder` -- an absolute
        timestamp here would be a second, competing convention for "how long
        has this been running" inside one command's output. Clock frozen,
        not slept, so the expected age is exact."""
        started = "Tue Sep  9 10:00:00 2026"
        epoch = time.mktime(time.strptime(started, "%a %b %d %H:%M:%S %Y"))
        fake = [procs.Proc(20, 1, "S", started,
                           "/x/xcodebuild test -scheme App")]
        with mock.patch.object(cli.daemon, "strangers",
                               lambda snap, owners: fake), \
                mock.patch("time.time", return_value=epoch + 137):
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                cli.cmd_status(["--all"])
        self.assertIn(
            "stranger: 20 /x/xcodebuild test -scheme App (137s)",
            out.getvalue())
        self.assertNotIn(started, out.getvalue())

    def test_json_status_keeps_the_strangers_started_raw(self):
        """The other half of the age rule: `started` is half of this codebase's
        identity pair `(pid, started)` (`procs.alive`, `owner_of`,
        `db.turn_owners`), and an age cannot be turned back into that
        identity string -- so `--json` must NOT be converted to an age the
        way the text line is."""
        started = "Tue Sep  9 10:00:00 2026"
        fake = [procs.Proc(20, 1, "S", started,
                           "/x/xcodebuild test -scheme App")]
        with mock.patch.object(cli.daemon, "strangers",
                               lambda snap, owners: fake):
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                cli.cmd_status(["--json", "--all"])
        payload = json.loads(out.getvalue())
        self.assertEqual(payload["strangers"][0]["started"], started)

    def test_text_status_sanitises_control_characters_in_the_command(self):
        """A stranger's argv is uncontrolled -- xcq does
        not own the process, by definition -- so a literal newline must not
        split the `stranger:` line into two physical lines, which would
        break the line-oriented parsing the shell tests do for every
        other line here."""
        fake = [procs.Proc(21, 1, "S", "Tue Sep  9 10:00:00 2026",
                           "/x/weird\narg\x01ument")]
        with mock.patch.object(cli.daemon, "strangers",
                               lambda snap, owners: fake):
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                cli.cmd_status([])
        out_lines = out.getvalue().rstrip("\n").split("\n")
        self.assertEqual(len(out_lines), 3)
        self.assertTrue(out_lines[2].startswith("stranger: 21"))

    def test_text_status_caps_a_very_long_command(self):
        """Unlike a job row's 24-character `label`
        truncation, the command IS the diagnostic value for a stranger, so
        the cap is generous (120 chars) and `--json` stays whole."""
        long_command = "/x/xcodebuild " + ("a" * 400)
        fake = [procs.Proc(22, 1, "S", "Tue Sep  9 10:00:00 2026",
                           long_command)]
        with mock.patch.object(cli.daemon, "strangers",
                               lambda snap, owners: fake):
            text_out = io.StringIO()
            with contextlib.redirect_stdout(text_out):
                cli.cmd_status([])
            json_out = io.StringIO()
            with contextlib.redirect_stdout(json_out):
                cli.cmd_status(["--json"])
        stranger_line = [l for l in text_out.getvalue().splitlines()
                         if l.startswith("stranger:")][0]
        # Split on the prefix and the last " (" rather than assuming the
        # parenthetical's exact shape, so this test exercises only the
        # truncation and stays independent of the age-rendering format.
        prefix = "stranger: 22 "
        self.assertTrue(stranger_line.startswith(prefix))
        printed_command = stranger_line[len(prefix):].rpartition(" (")[0]
        self.assertLessEqual(len(printed_command), 120)
        self.assertTrue(printed_command.endswith("..."))
        payload = json.loads(json_out.getvalue())
        self.assertEqual(payload["strangers"][0]["command"], long_command)

    def test_status_survives_an_unparseable_started(self):
        """`xcq status` is the command an operator runs when
        already confused -- a `started` that does not match `ps`'s ctime
        format (empty, or `None`) must degrade to an unknown age, not raise
        out of `cmd_status` and take the whole command down with it."""
        for bad_started in ("", None):
            fake = [procs.Proc(23, 1, "S", bad_started,
                               "/x/xcodebuild test -scheme App")]
            with mock.patch.object(cli.daemon, "strangers",
                                   lambda snap, owners: fake):
                out = io.StringIO()
                with contextlib.redirect_stdout(out):
                    rc = cli.cmd_status([])
            self.assertEqual(rc, 0)
            self.assertIn("stranger: 23", out.getvalue())


class TestStatusNamesOrphans(TempHome):
    """A killed XCUI run can leave processes behind that are reachable
    from the turn neither by ancestry nor by the XCQ_TURN marker. Status
    names them and kills nothing on that basis; this is the naming.

    Every orphan here is also a stranger and is printed as one; what these
    tests pin is the attribution, which is the part that turns "six suites
    failed at moving assertions" into "turn #3's run is still on the
    screen"."""

    TURN_STARTED = "Wed Sep  9 10:00:00 2026"
    AFTER = "Wed Sep  9 10:00:30 2026"
    BEFORE = "Wed Sep  9 09:55:00 2026"

    def running_turn(self, wrapper_pid=10, started=None):
        conn = db.connect()
        job_id = db.enqueue(conn, mode="exclusive", kind="run",
                            argv=["/usr/bin/true"], cwd="/tmp", label="gate")
        db.grant(conn, job_id)
        db.claim(conn, job_id, wrapper_pid,
                 self.TURN_STARTED if started is None else started)
        return job_id

    def snapshot_with_a_live_wrapper(self, wrapper_pid=10):
        return {wrapper_pid: procs.Proc(wrapper_pid, 1, "S",
                                        self.TURN_STARTED, "/x/xcq run")}

    def stranger(self, started, pid=49115):
        return procs.Proc(pid, 1, "S", started,
                          "/x/xcodebuild test-without-building -scheme S")

    def status(self, argv, found, snap):
        with mock.patch.object(cli.procs, "snapshot", lambda: snap), \
                mock.patch.object(cli.daemon, "strangers",
                                  lambda s, o: found):
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                rc = cli.cmd_status(argv)
        return rc, out.getvalue()

    def test_a_stranger_that_began_during_a_live_turn_is_attributed(self):
        job_id = self.running_turn()
        _, text = self.status([], [self.stranger(self.AFTER)],
                              self.snapshot_with_a_live_wrapper())
        self.assertIn("orphan: 49115", text)
        self.assertIn("turn #%d's hold" % job_id, text)

    def test_the_attribution_says_it_is_not_ownership(self):
        """This line's whole risk is being read as proof. The caveat rides
        on the line rather than living only in the documentation, because
        a reader who hits it during an incident will not go and look it
        up."""
        self.running_turn()
        _, text = self.status([], [self.stranger(self.AFTER)],
                              self.snapshot_with_a_live_wrapper())
        self.assertIn("timing, not ownership", text)
        self.assertIn("nothing is killed on it", text)

    def test_a_stranger_older_than_the_turn_is_not_attributed(self):
        """The one thing the heuristic can actually rule out: a process
        that was already running before the turn began is not this turn's
        leftover, whatever else it is. It stays a plain stranger."""
        self.running_turn()
        _, text = self.status([], [self.stranger(self.BEFORE)],
                              self.snapshot_with_a_live_wrapper())
        self.assertIn("stranger: 49115", text)
        self.assertNotIn("orphan:", text)

    def test_nothing_is_attributed_when_no_turn_is_live(self):
        """A turn whose wrapper is gone -- the state a killed run leaves
        behind -- has no hold for anything to have begun during, so its
        leftovers are named as strangers and attributed to nobody rather
        than to a dead row's start time."""
        self.running_turn()
        _, text = self.status([], [self.stranger(self.AFTER)], {})
        self.assertIn("stranger: 49115", text)
        self.assertNotIn("orphan:", text)

    def test_a_clean_machine_says_nothing_about_orphans(self):
        self.running_turn()
        _, text = self.status([], [], self.snapshot_with_a_live_wrapper())
        self.assertNotIn("orphan", text)

    def test_json_orphans_is_always_present_even_when_empty(self):
        """A machine-readable field that appears only sometimes is a trap
        for whoever parses it -- the same rule as `strangers`."""
        self.running_turn()
        _, text = self.status(["--json"], [],
                              self.snapshot_with_a_live_wrapper())
        self.assertEqual(json.loads(text)["orphans"], [])

    def test_json_orphans_carry_the_pid_command_started_and_turn(self):
        job_id = self.running_turn()
        _, text = self.status(["--json", "--all"],
                              [self.stranger(self.AFTER)],
                              self.snapshot_with_a_live_wrapper())
        payload = json.loads(text)
        self.assertEqual(len(payload["orphans"]), 1)
        orphan = payload["orphans"][0]
        self.assertEqual(orphan["pid"], 49115)
        self.assertEqual(orphan["started"], self.AFTER)
        self.assertEqual(orphan["turn"], job_id)
        self.assertIn("xcodebuild", orphan["command"])
        # Appended after `strangers`, never inserted: this output is
        # parsed outside this repository.
        keys = list(payload)
        self.assertEqual(keys[-1], "orphans")
        self.assertLess(keys.index("strangers"), keys.index("orphans"))

    def test_the_newest_live_turn_is_the_one_named(self):
        """With several turns running, only the newest one's start is
        evidence at all: an older turn's hold contains everything the
        newer one's does, so attributing to it is strictly less
        informative and strictly more often wrong."""
        older = self.running_turn(wrapper_pid=10, started=self.BEFORE)
        newer = self.running_turn(wrapper_pid=11, started=self.TURN_STARTED)
        snap = {
            10: procs.Proc(10, 1, "S", self.BEFORE, "/x/xcq run"),
            11: procs.Proc(11, 1, "S", self.TURN_STARTED, "/x/xcq run"),
        }
        _, text = self.status([], [self.stranger(self.AFTER)], snap)
        self.assertIn("turn #%d's hold" % newer, text)
        self.assertNotIn("turn #%d's hold" % older, text)

    def test_a_dead_wrappers_turn_never_attributes(self):
        """`reconcile` retires a row whose wrapper is gone, but `status`
        can run in the tick before it does. A dead turn's start time is
        not a hold anything began during."""
        self.running_turn()
        gone = {99: procs.Proc(99, 1, "S", self.TURN_STARTED, "/bin/other")}
        _, text = self.status([], [self.stranger(self.AFTER)], gone)
        self.assertNotIn("orphan:", text)

    def test_status_survives_an_unparseable_orphan_start_time(self):
        """`xcq status` is what an operator runs when already confused: a
        start time that will not parse must leave the process a plain
        stranger, not raise out of the command."""
        self.running_turn()
        for bad in ("", None):
            rc, text = self.status([], [self.stranger(bad)],
                                   self.snapshot_with_a_live_wrapper())
            self.assertEqual(rc, 0)
            self.assertIn("stranger: 49115", text)
            self.assertNotIn("orphan:", text)


class TestStatusHoldTime(TempHome):
    """A turn that is alive but hung looks identical from outside to a
    legitimately slow one -- UI test runs can vary many-fold in duration
    on the same step. So `status`
    reports how long a running turn has held its lock, and enforces
    nothing: no threshold, no flag, no kill. The human reads the number."""

    def test_a_running_job_reports_how_long_it_has_held(self):
        conn = db.connect()
        job_id = db.enqueue(conn, mode="exclusive", kind="submit",
                            argv=["/usr/bin/true"], cwd="/tmp", label="t")
        db.grant(conn, job_id)
        db.claim(conn, job_id, 10, "w")
        conn.execute("UPDATE jobs SET started_at=? WHERE id=?",
                     (time.time() - 700, job_id))
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            cli.cmd_status(["--json"])
        job = json.loads(out.getvalue())["jobs"][0]
        self.assertGreater(job["held_seconds"], 600)

    def test_a_waiting_job_has_no_hold_time(self):
        conn = db.connect()
        job_id = db.enqueue(conn, mode="shared", kind="submit",
                            argv=["/usr/bin/true"], cwd="/tmp", label="t")
        db.publish(conn, job_id)
        # Stamped, so a `held_seconds` that ignored the state would report a
        # number (an assertion failure) instead of tripping over a NULL.
        conn.execute("UPDATE jobs SET started_at=? WHERE id=?",
                     (time.time() - 700, job_id))
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            cli.cmd_status(["--json"])
        self.assertIsNone(json.loads(out.getvalue())["jobs"][0]["held_seconds"])

    def running_with_no_started_at(self, conn):
        """A `running` row with a NULL `started_at`, written past `db.claim`.

        `claim` always stamps it, so this shape needs a hand-edited
        database -- which is exactly the population `xcq status` and
        `cancel --force` exist to serve, and `cmd_status` is documented as
        the command an operator runs when already confused.
        """
        job_id = db.enqueue(conn, mode="exclusive", kind="submit",
                            argv=["/usr/bin/true"], cwd="/tmp", label="t")
        db.grant(conn, job_id)
        db.claim(conn, job_id, 10, "w")
        conn.execute("UPDATE jobs SET started_at=NULL WHERE id=?", (job_id,))
        return job_id

    def test_a_running_row_with_no_start_time_reports_no_hold_time(self):
        """`time.time() - None` is a `TypeError`, and `held_seconds` is
        called once per job line, so one malformed row would take the
        *whole* of `xcq status` down -- machine line, stranger lines and
        every other job with it."""
        conn = db.connect()
        self.running_with_no_started_at(conn)
        self.assertIsNone(cli.held_seconds(db.get(conn, 1)))

    def test_status_survives_a_running_row_with_no_start_time(self):
        """The end-to-end shape of the same defect, in both renderings --
        `held_seconds` feeds the text line and the `--json` key alike."""
        conn = db.connect()
        job_id = self.running_with_no_started_at(conn)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(cli.cmd_status(["--json"]), 0)
        self.assertIsNone(json.loads(out.getvalue())["jobs"][0]["held_seconds"])
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(cli.cmd_status([]), 0)
        self.assertIn("#%d" % job_id, out.getvalue())
        self.assertNotIn("held ", out.getvalue())


class TestCeilingIsVisible(TempHome):
    """A ceiling-ended run exits 143 like any SIGTERM, so
    the reason the daemon stored has to reach the caller and `status`."""

    def cancelled(self, conn, reason, mode="shared"):
        job_id = db.enqueue(conn, mode=mode, kind="submit",
                            argv=["/usr/bin/true"], cwd="/tmp", label="t")
        db.grant(conn, job_id)
        db.claim(conn, job_id, 10, "w")
        db.request_cancel(conn, job_id, reason)
        db.finish(conn, job_id, 143)
        return job_id

    def reported(self, conn, job_id):
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            cli._report_cancel(conn, job_id)
        return err.getvalue()

    def status_lines(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            cli.cmd_status(["--all"])
        return out.getvalue().splitlines()

    def test_run_reports_why_it_was_cancelled(self):
        conn = db.connect()
        job_id = self.cancelled(conn, daemon.ceiling_reason(3600))
        self.assertEqual(
            self.reported(conn, job_id),
            "xcq: #%d ended: exceeded the 3600s run ceiling (XCQ_MAX_RUN)\n"
            % job_id)

    def test_an_ordinary_run_reports_nothing(self):
        conn = db.connect()
        job_id = db.enqueue(conn, mode="shared", kind="submit",
                            argv=["/usr/bin/true"], cwd="/tmp", label="t")
        db.grant(conn, job_id)
        db.claim(conn, job_id, 10, "w")
        db.finish(conn, job_id, 0)
        self.assertEqual(self.reported(conn, job_id), "")

    def test_a_cancel_without_a_reason_reports_nothing(self):
        conn = db.connect()
        job_id = self.cancelled(conn, None)
        self.assertEqual(self.reported(conn, job_id), "")

    def test_status_all_appends_a_terminal_rows_reason(self):
        conn = db.connect()
        reason = daemon.ceiling_reason(3600)
        job_id = self.cancelled(conn, reason)
        waiting = db.enqueue(conn, mode="shared", kind="submit",
                             argv=["/usr/bin/true"], cwd="/tmp", label="w")
        db.publish(conn, waiting)
        lines = self.status_lines()
        mine = [l for l in lines if l.startswith("  #%-4d " % job_id)]
        other = [l for l in lines if l.startswith("  #%-4d " % waiting)]
        self.assertEqual(len(mine), 1)
        self.assertTrue(mine[0].endswith("  — " + reason), mine[0])
        self.assertEqual(len(other), 1)
        self.assertNotIn("—", other[0])

    def test_exec_reports_the_reason_after_finishing(self):
        conn = db.connect()
        job_id = db.enqueue(conn, mode="shared", kind="submit",
                            argv=["/bin/true"], cwd="/tmp", label="true")
        db.grant(conn, job_id)

        def ended_by_the_ceiling(conn, job, **_kwargs):
            db.request_cancel(conn, job["id"], daemon.ceiling_reason(2))
            return 143

        err = io.StringIO()
        with mock.patch.object(cli.runner, "run_claimed",
                               side_effect=ended_by_the_ceiling), \
                contextlib.redirect_stderr(err):
            rc = cli.cmd_exec([str(job_id)])
        self.assertEqual(rc, 143)
        self.assertEqual(
            err.getvalue(),
            "xcq: #%d ended: exceeded the 2s run ceiling (XCQ_MAX_RUN)\n"
            % job_id)

    def test_a_reason_with_a_newline_stays_on_one_line(self):
        conn = db.connect()
        job_id = self.cancelled(conn, "first\nsecond\x1b[31m")
        mine = [l for l in self.status_lines() if "#%-4d" % job_id in l]
        self.assertEqual(len(mine), 1)
        self.assertTrue(mine[0].endswith("— first second [31m"), mine[0])
        self.assertNotIn("\x1b", mine[0])

    def test_the_stderr_line_is_one_line_too(self):
        conn = db.connect()
        job_id = self.cancelled(conn, "a\nb")
        self.assertEqual(self.reported(conn, job_id),
                         "xcq: #%d ended: a b\n" % job_id)


class TestPermissions(TempHome):
    """Lock files are private to the user, and so is the root that holds them."""

    def test_a_new_lock_file_is_0600(self):
        # umask 0 so the requested mode is what lands on disk: under the usual
        # 022 a 0o666 request would show up as 0644 and the check would still
        # say "not 0600" for the wrong reason.
        old = os.umask(0)
        try:
            locks.probe("machine")
        finally:
            os.umask(old)
        mode = stat.S_IMODE(os.stat(locks.lock_path("machine")).st_mode)
        self.assertEqual(mode, 0o600)

    def test_ensure_home_tightens_a_0755_root(self):
        os.chmod(self.home, 0o755)
        locks.ensure_home()
        self.assertEqual(stat.S_IMODE(os.stat(self.home).st_mode), 0o700)

    def test_ensure_home_leaves_a_0700_root_alone(self):
        os.chmod(self.home, 0o700)
        with mock.patch("os.chmod") as chmod:
            locks.ensure_home()
        chmod.assert_not_called()

    def _fresh_root(self):
        """Point XCQ_HOME at a root that does not exist yet, under umask 022."""
        old_umask = os.umask(0o022)
        old_home = os.environ["XCQ_HOME"]
        self.addCleanup(os.umask, old_umask)
        self.addCleanup(os.environ.__setitem__, "XCQ_HOME", old_home)
        root = os.path.join(self.home, "fresh root")
        os.environ["XCQ_HOME"] = root
        return root

    def test_a_client_creating_a_fresh_root_makes_it_0700(self):
        root = self._fresh_root()
        db.connect().close()
        self.assertEqual(stat.S_IMODE(os.stat(root).st_mode), 0o700)

    def test_a_lock_probe_creating_a_fresh_root_makes_it_0700(self):
        root = self._fresh_root()
        locks.probe("machine")
        self.assertEqual(stat.S_IMODE(os.stat(root).st_mode), 0o700)

    def test_the_daemon_lock_is_0600(self):
        old = os.umask(0)
        try:
            fd = daemon._single_instance()
        finally:
            os.umask(old)
        os.close(fd)
        mode = stat.S_IMODE(os.stat(os.path.join(self.home, "daemon.lock")).st_mode)
        self.assertEqual(mode, 0o600)

    def test_serve_tightens_the_root(self):
        os.chmod(self.home, 0o755)
        with mock.patch.object(daemon, "_single_instance", return_value=None), \
                contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(daemon.serve(), 0)
        self.assertEqual(stat.S_IMODE(os.stat(self.home).st_mode), 0o700)


class TestServeUnderHomebrew(TempHome):
    """serve() under `brew services`: a launchd start outside the GUI
    session is refused before the lock, and a daemon whose files an upgrade
    removed exits 1."""

    LABEL = daemon.AGENT_LABEL

    def setUp(self):
        super().setUp()
        self._sigs = {s: signal.getsignal(s)
                      for s in (signal.SIGINT, signal.SIGTERM)}
        self.addCleanup(self._restore_signals)

    def _restore_signals(self):
        for s, h in self._sigs.items():
            signal.signal(s, h)

    def _serve(self, xpc, session, single=None, **kw):
        """serve() with the given launchd job name and session type; returns
        (exit code, stderr, the _single_instance mock)."""
        err = io.StringIO()
        single = mock.Mock(return_value=None) if single is None else single
        with mock.patch.dict(os.environ, {"XPC_SERVICE_NAME": xpc}), \
                mock.patch.object(daemon, "session_type", return_value=session), \
                mock.patch.object(daemon, "_single_instance", single), \
                contextlib.redirect_stderr(err):
            code = daemon.serve(**kw)
        return code, err.getvalue(), single

    def test_a_launchd_start_outside_the_gui_session_exits_0_before_the_lock(self):
        code, err, single = self._serve(self.LABEL, "Background")
        self.assertEqual(code, 0)
        single.assert_not_called()
        self.assertIn("not in the GUI login session", err)

    def test_a_refused_start_leaves_the_daemon_lock_free(self):
        self._serve(self.LABEL, "Background")
        fd = daemon._single_instance()
        self.assertIsNotNone(fd)
        os.close(fd)

    def test_a_launchd_start_in_the_gui_session_proceeds(self):
        code, err, single = self._serve(self.LABEL, "Aqua")
        self.assertEqual(code, 0)
        single.assert_called_once()

    def test_a_manual_start_is_never_refused(self):
        _code, _err, single = self._serve("0", "Background")
        single.assert_called_once()

    def test_an_unknown_session_type_does_not_refuse(self):
        _code, _err, single = self._serve(self.LABEL, None)
        single.assert_called_once()

    def test_an_empty_session_type_is_unknown(self):
        done = subprocess.CompletedProcess([], 0, stdout="\n", stderr="")
        with mock.patch.object(daemon.subprocess, "run", return_value=done):
            self.assertIsNone(daemon.session_type())

    def test_a_launchd_start_with_an_empty_session_type_does_not_refuse(self):
        done = subprocess.CompletedProcess([], 0, stdout="", stderr="")
        single = mock.Mock(return_value=None)
        with mock.patch.dict(os.environ, {"XPC_SERVICE_NAME": self.LABEL}), \
                mock.patch.object(daemon.subprocess, "run", return_value=done), \
                mock.patch.object(daemon, "_single_instance", single), \
                contextlib.redirect_stderr(io.StringIO()):
            daemon.serve()
        single.assert_called_once()

    def test_serve_exits_1_when_its_entry_point_is_gone(self):
        gone = os.path.join(self.home, "no-such-version", "xcq")
        err = io.StringIO()

        class Runaway(BaseException):
            """Not an Exception, so serve()'s tick guard cannot swallow it."""

        # Bounds the loop: without the entry-point check, the first tick
        # ends the test with a failure instead of spinning forever.
        with mock.patch.object(daemon, "xcq_bin", return_value=gone), \
                mock.patch.object(daemon, "tick",
                                  side_effect=Runaway) as tick, \
                contextlib.redirect_stderr(err):
            try:
                code = daemon.serve(poll=0)
            except Runaway:
                code = "ran a tick"
        self.assertEqual(code, 1)
        tick.assert_not_called()
        self.assertIn("own files are gone", err.getvalue())


class TestCleanFailures(TempHome):
    """Four ways an ordinary mistake must not surface as a traceback or a
    misleading line. (The fourth, Ctrl-C during the acquire
    wait, needs a real process and a real signal: it is a shell test.)"""

    def test_cancel_does_not_call_a_client_it_may_not_signal_gone(self):
        conn = db.connect()
        job_id = db.enqueue(conn, mode="exclusive", kind="run",
                            argv=["/usr/bin/true"], cwd="/tmp", label="t",
                            client_pid=os.getpid())
        db.grant(conn, job_id)
        out = io.StringIO()
        with mock.patch.object(cli.os, "kill", side_effect=PermissionError(
                errno.EPERM, "Operation not permitted")):
            with contextlib.redirect_stdout(out):
                cli.cmd_cancel([str(job_id)])
        self.assertNotIn("already gone", out.getvalue())
        self.assertIn("could not be signalled", out.getvalue())

    def test_incompatible_schema_is_one_line_and_78(self):
        conn = db.connect()
        conn.execute("UPDATE meta SET value='99' WHERE key='schema_version'")
        conn.commit()
        conn.close()
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            rc = cli.main(["status"])
        self.assertEqual(rc, 78)
        self.assertIn("schema_version 99", err.getvalue())
        self.assertNotIn("Traceback", err.getvalue())

    def test_exec_with_a_non_numeric_id_is_64(self):
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as caught:
                cli.main(["exec", "abc"])
        self.assertEqual(caught.exception.code, 64)

    def test_cancel_reports_an_already_gone_client(self):
        """A granted run-kind row's client_pid is signalled bare; when that
        process has already exited, saying "signalled" is false."""
        conn = db.connect()
        job_id = db.enqueue(conn, mode="exclusive", kind="run",
                            argv=["/usr/bin/true"], cwd="/tmp", label="t",
                            client_pid=os.getpid())
        db.grant(conn, job_id)
        out = io.StringIO()
        with mock.patch("os.kill", side_effect=ProcessLookupError):
            with contextlib.redirect_stdout(out):
                rc = cli.cmd_cancel([str(job_id)])
        self.assertEqual(rc, 0)
        self.assertIn("already gone", out.getvalue())
        self.assertNotIn("signalled", out.getvalue())

class TestNoNegativeAges(TempHome):
    """A clock step or a start time a moment ahead of `time.time()` must
    not print a negative age."""

    def test_a_stranger_started_in_the_future_is_age_zero(self):
        with mock.patch.object(cli.procs, "started_epoch",
                               return_value=time.time() + 5):
            self.assertEqual(cli._stranger_age("whatever"), 0)

    def test_a_holder_started_in_the_future_is_zero_seconds(self):
        line = locks.describe_holder({"label": "l", "mode": "shared",
                                      "pid": 1, "started": time.time() + 5})
        self.assertTrue(line.endswith(", 0s)"), line)

    def test_a_running_row_started_in_the_future_has_held_zero(self):
        self.assertEqual(cli.held_seconds(
            {"state": "running", "started_at": time.time() + 5}), 0)


class TestEnvLifetime(TempHome):
    """env.json lives until the job's wrapper has claimed its turn."""

    def submit_granted(self):
        with mock.patch.object(cli.daemon, "ensure_daemon"), \
                contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(cli.cmd_submit(["--shared", "--", "/bin/true"]), 0)
        conn = db.connect()
        job_id = conn.execute("SELECT max(id) FROM jobs").fetchone()[0]
        self.assertTrue(os.path.exists(db.env_path(job_id)))
        db.grant(conn, job_id)
        return job_id

    def test_exec_removes_env_json_once_claimed(self):
        job_id = self.submit_granted()
        with mock.patch.object(cli.runner, "run_claimed", return_value=0):
            cli.cmd_exec([str(job_id)])
        self.assertFalse(os.path.exists(db.env_path(job_id)))

    def test_a_failed_claim_keeps_env_json(self):
        # A revoked grant is re-granted and respawned, and that spawn
        # reads env.json (daemon.job_env).
        job_id = self.submit_granted()
        with mock.patch.object(cli.db, "claim", return_value=False), \
                mock.patch.object(cli.runner, "run_claimed") as run, \
                contextlib.redirect_stderr(io.StringIO()):
            cli.cmd_exec([str(job_id)])
        run.assert_not_called()
        self.assertTrue(os.path.exists(db.env_path(job_id)))

    def test_terminal_envs_lists_only_terminal_rows_with_a_file(self):
        conn = db.connect()
        ids = []
        for _ in range(3):
            ids.append(db.enqueue(conn, mode="shared", kind="submit",
                                  argv=["true"], cwd="/tmp", label="true"))
        for i in ids[:2]:
            with open(os.path.join(db.jobs_dir(i), "env.json"), "w") as f:
                f.write("{}")
        db.mark(conn, ids[1], "cancelled", "test")
        db.mark(conn, ids[2], "cancelled", "test")
        self.assertEqual(db.terminal_envs(conn, 10), [ids[1]])
        self.assertEqual(db.terminal_envs(conn, 0), [])

    def test_env_path_and_discard_create_nothing(self):
        self.assertFalse(db.discard_env(77))
        self.assertFalse(os.path.exists(os.path.dirname(db.env_path(77))))


class TestRunCeiling(TempHome):
    """The daemon ends a `running` turn held past `XCQ_MAX_RUN`.

    `os.kill` (or `runner.signal_if_still`) is patched around every
    `enforce_ceiling` call but the end-to-end one's, for
    `TestCancelSignalsAnIdentity`'s reason: the only pid a test can be sure
    is live is its own, so the fixture wrapper is the test runner, and an
    unpatched call would SIGTERM it.
    """

    def test_a_non_finite_max_run_falls_back_to_the_default(self):
        for value in ("nan", "NaN", "inf", "-inf"):
            with mock.patch.dict(os.environ, {"XCQ_MAX_RUN": value}):
                self.assertEqual(daemon.max_run(),
                                 float(daemon.MAX_RUN_DEFAULT), value)

    def setUp(self):
        # Before TempHome.setUp, so restoring the environment afterwards
        # does not undo TempHome.tearDown's own XCQ_HOME restore.
        env = mock.patch.dict(os.environ)
        env.start()
        self.addCleanup(env.stop)
        os.environ.pop("XCQ_MAX_RUN", None)
        super().setUp()
        # Module-level, keyed by job id, and ids restart at 1 in every
        # throwaway home -- a leftover entry would turn a first sight into
        # an escalation.
        daemon._ceiling_fired.clear()
        self.addCleanup(daemon._ceiling_fired.clear)

    def me(self):
        return procs.started_of(os.getpid(), procs.snapshot())

    def running(self, conn, pid, started, age, kind="submit"):
        job_id = db.enqueue(conn, mode="shared", kind=kind,
                            argv=["/usr/bin/true"], cwd="/tmp", label="t")
        db.grant(conn, job_id)
        db.claim(conn, job_id, pid, started)
        began = db.get(conn, job_id)["started_at"]
        return job_id, began + age

    def enforce(self, conn, now, snap=None):
        """`enforce_ceiling` with `os.kill` recorded, not delivered."""
        sent = []
        with mock.patch("os.kill", lambda pid, sig: sent.append((pid, sig))), \
                contextlib.redirect_stderr(io.StringIO()):
            ids = daemon.enforce_ceiling(conn, snap or {}, now=now)
        return ids, sent

    def escalating(self, conn, owned, snap):
        """A ceiling-old row, with ownership and signalling both faked, so
        the SIGKILL targets are exactly `owned` and nothing is delivered."""
        job_id, now = self.running(conn, os.getpid(), self.me(), 4000)
        sent = []

        def record(pid, started, sig):
            sent.append((pid, started, sig))
            return True

        def enforce(at):
            with mock.patch.object(procs, "owned_by_turn",
                                   return_value=dict(owned)), \
                    mock.patch.object(runner, "signal_if_still", record), \
                    contextlib.redirect_stderr(io.StringIO()):
                return daemon.enforce_ceiling(conn, snap, now=at)

        return job_id, now, sent, enforce

    def test_max_run_parsing(self):
        cases = [(None, 3600.0), ("abc", 3600.0), ("", 3600.0),
                 ("0", None), ("-5", None), ("90", 90.0)]
        for raw, want in cases:
            with self.subTest(raw=raw):
                if raw is None:
                    os.environ.pop("XCQ_MAX_RUN", None)
                else:
                    os.environ["XCQ_MAX_RUN"] = raw
                self.assertEqual(daemon.max_run(), want)

    def test_a_run_over_the_ceiling_is_flagged_then_termed(self):
        conn = db.connect()
        job_id, now = self.running(conn, os.getpid(), self.me(), 4000)
        ids, sent = self.enforce(conn, now)
        self.assertEqual(ids, [job_id])
        row = db.get(conn, job_id)
        self.assertEqual(row["cancel_requested"], 1)
        self.assertEqual(row["reason"], daemon.ceiling_reason(3600))
        self.assertEqual(sent, [(os.getpid(), signal.SIGTERM)])

    def test_a_run_under_the_ceiling_is_untouched(self):
        conn = db.connect()
        job_id, now = self.running(conn, os.getpid(), self.me(), 100)
        ids, sent = self.enforce(conn, now)
        self.assertEqual(ids, [])
        self.assertEqual(sent, [])
        self.assertEqual(db.get(conn, job_id)["cancel_requested"], 0)

    def test_null_identity_or_start_is_skipped(self):
        conn = db.connect()
        no_start, now = self.running(conn, os.getpid(), self.me(), 4000)
        conn.execute("UPDATE jobs SET started_at=NULL WHERE id=?",
                     (no_start,))
        no_ident, _ = self.running(conn, os.getpid(), self.me(), 4000)
        conn.execute("UPDATE jobs SET wrapper_started=NULL WHERE id=?",
                     (no_ident,))
        ids, sent = self.enforce(conn, now)
        self.assertEqual(ids, [])
        self.assertEqual(sent, [])
        for job_id in (no_start, no_ident):
            self.assertEqual(db.get(conn, job_id)["cancel_requested"], 0)

    def test_escalation_kills_the_turns_processes_not_the_wrapper(self):
        conn = db.connect()
        snap = {4242: procs.Proc(4242, 1, "S", "S", "/bin/sleep 30")}
        job_id, now, sent, enforce = self.escalating(
            conn, {4242: "S"}, snap)
        self.assertEqual(enforce(now), [job_id])
        self.assertEqual(sent, [(os.getpid(), self.me(), signal.SIGTERM)])
        del sent[:]
        self.assertEqual(enforce(now + 31), [])
        self.assertIn((4242, "S", signal.SIGKILL), sent)
        self.assertEqual(
            [s for s in sent if s[0] == os.getpid()], [])

    def test_no_escalation_before_30s(self):
        conn = db.connect()
        snap = {4242: procs.Proc(4242, 1, "S", "S", "/bin/sleep 30")}
        _, now, sent, enforce = self.escalating(conn, {4242: "S"}, snap)
        enforce(now)
        del sent[:]
        enforce(now + 29)
        self.assertEqual([s for s in sent if s[2] == signal.SIGKILL], [])

    def test_escalation_re_arms_rather_than_repeating_every_tick(self):
        """After a SIGKILL round the next one is CEILING_KILL_AFTER away,
        not one poll away."""
        conn = db.connect()
        snap = {4242: procs.Proc(4242, 1, "S", "S", "/bin/sleep 30")}
        _, now, sent, enforce = self.escalating(conn, {4242: "S"}, snap)
        enforce(now)
        enforce(now + 31)
        del sent[:]
        enforce(now + 32)
        self.assertEqual(sent, [])
        enforce(now + 62)
        self.assertEqual(sent, [(4242, "S", signal.SIGKILL)])

    def test_tick_runs_the_ceiling(self):
        conn = db.connect()
        job_id, _ = self.running(conn, os.getpid(), self.me(), 0)
        conn.execute("UPDATE jobs SET started_at=? WHERE id=?",
                     (time.time() - 4000, job_id))
        sent = []
        with mock.patch("os.kill", lambda pid, sig: sent.append((pid, sig))), \
                contextlib.redirect_stderr(io.StringIO()):
            daemon.tick(conn)
        self.assertEqual(db.get(conn, job_id)["cancel_requested"], 1)
        self.assertEqual(sent, [(os.getpid(), signal.SIGTERM)])

    def test_shared_infrastructure_is_never_killed(self):
        """`runner.NEVER_REAPED` applies here as it does at release."""
        conn = db.connect()
        snap = {4242: procs.Proc(4242, 1, "S", "S",
                                 "/usr/libexec/testmanagerd")}
        _, now, sent, enforce = self.escalating(conn, {4242: "S"}, snap)
        enforce(now)
        del sent[:]
        enforce(now + 31)
        self.assertEqual(sent, [])

    def test_a_restart_re_terms_rather_than_kills(self):
        conn = db.connect()
        snap = {4242: procs.Proc(4242, 1, "S", "S", "/bin/sleep 30")}
        job_id, now, sent, enforce = self.escalating(
            conn, {4242: "S"}, snap)
        enforce(now)
        daemon._ceiling_fired.clear()      # the daemon restarted
        del sent[:]
        self.assertEqual(enforce(now + 31), [job_id])
        self.assertEqual(sent, [(os.getpid(), self.me(), signal.SIGTERM)])

    def test_a_malformed_running_row_does_not_stop_the_grants(self):
        """One `running` row whose `started_at` is not a number must not
        abort the tick before its grant loop."""
        conn = db.connect()
        bad, _ = self.running(conn, os.getpid(), self.me(), 0)
        conn.execute("UPDATE jobs SET started_at='garbage' WHERE id=?",
                     (bad,))
        queued = db.enqueue(conn, mode="shared", kind="run",
                            argv=["/usr/bin/true"], cwd="/tmp", label="t",
                            client_pid=os.getpid())
        sent = []
        err = io.StringIO()
        with mock.patch("os.kill", lambda pid, sig: sent.append((pid, sig))), \
                mock.patch.object(daemon, "strangers", lambda snap, owners: []), \
                contextlib.redirect_stderr(err):
            daemon.tick(conn)
        self.assertEqual(db.get(conn, queued)["state"], "granted")
        self.assertEqual(db.get(conn, bad)["state"], "running")
        # Signal 0 is a liveness probe; nothing else may be sent.
        self.assertEqual([s for s in sent if s[1] != 0], [])
        self.assertIn("run ceiling skipped row #%d" % bad, err.getvalue())

    def test_escalation_skips_the_wrapper_even_if_owned_lists_it(self):
        """The SIGKILL loop's own guard, independent of `owned_by_turn`."""
        conn = db.connect()
        snap = {4242: procs.Proc(4242, 1, "S", "S", "/bin/sleep 30")}
        _, now, sent, enforce = self.escalating(
            conn, {4242: "S", os.getpid(): self.me()}, snap)
        enforce(now)
        del sent[:]
        enforce(now + 31)
        self.assertEqual(sent, [(4242, "S", signal.SIGKILL)])

    def test_reconcile_keeps_the_ceiling_reason(self):
        conn = db.connect()
        job_id, now = self.running(conn, 999999, "never", 4000)
        self.enforce(conn, now)
        self.assertEqual(db.get(conn, job_id)["cancel_requested"], 1)
        daemon.reconcile(conn, snap={})
        row = db.get(conn, job_id)
        self.assertEqual(row["state"], "cancelled")
        self.assertEqual(row["reason"], daemon.ceiling_reason(3600))

    def test_disabled_ceiling_does_nothing(self):
        os.environ["XCQ_MAX_RUN"] = "0"
        conn = db.connect()
        job_id, now = self.running(conn, os.getpid(), self.me(), 10000)
        ids, sent = self.enforce(conn, now)
        self.assertEqual(ids, [])
        self.assertEqual(sent, [])
        self.assertEqual(db.get(conn, job_id)["cancel_requested"], 0)

    def test_a_ceiling_ended_run_lands_cancelled(self):
        """End to end: a real `sleep 30` under a real `xcq exec`
        wrapper, ended by the ceiling. `cancelled` rather than `done`/143
        is the proof that the flag went down before the signal -- the
        wrapper's `db.finish` is what reads it.

        Every signal here goes to a process this test started: the
        wrapper, or the `sleep` it ran (found by ancestry from it).
        """
        os.environ["XCQ_MAX_RUN"] = "1"
        conn = db.connect()
        job_id = db.enqueue(conn, mode="shared", kind="submit",
                            argv=["/bin/sleep", "30"], cwd=self.home,
                            label="sleep")
        db.grant(conn, job_id)
        xcq = os.path.join(os.path.dirname(os.path.realpath(__file__)),
                           "xcq")
        wrapper = subprocess.Popen([xcq, "exec", str(job_id)],
                                   stdout=subprocess.DEVNULL,
                                   stderr=subprocess.PIPE)
        job = {}

        def reap():
            if wrapper.poll() is None:
                wrapper.kill()
                wrapper.wait()
            if job:
                runner.signal_if_still(job["pid"], job["started"],
                                       signal.SIGKILL)
            wrapper.stderr.close()
        self.addCleanup(reap)

        # Wait for the job itself, not just the claim: the wrapper only
        # forwards SIGTERM once `locks.spawn` has started it, and a TERM
        # before that would kill the wrapper outright.
        deadline = time.time() + 5
        while not job and time.time() < deadline:
            snap = procs.snapshot()
            row = db.get(conn, job_id)
            if row["state"] == "running" and row["wrapper_started"]:
                for pid in procs.descendants_of(
                        wrapper.pid, row["wrapper_started"], snap):
                    if snap[pid].command.startswith("/bin/sleep 30"):
                        job.update(pid=pid, started=snap[pid].started)
            time.sleep(0.1)
        self.assertTrue(job, "the job never started")
        # Not pollable: the forwarder is a signal handler inside the wrapper
        # process, and nothing outside it can observe that it is installed.
        time.sleep(0.2)       # spawn installs its forwarder after Popen

        row = db.get(conn, job_id)
        with contextlib.redirect_stderr(io.StringIO()):
            ids = daemon.enforce_ceiling(conn, procs.snapshot(),
                                         now=row["started_at"] + 2)
        self.assertEqual(ids, [job_id])
        _, err = wrapper.communicate(timeout=10)
        self.assertEqual(wrapper.returncode, 143, err)
        row = db.get(conn, job_id)
        self.assertEqual(row["state"], "cancelled")
        self.assertEqual(row["exit_code"], 143)
        self.assertEqual(row["reason"], daemon.ceiling_reason(1))


class TestAgentWithATimeLimit(TempHome):
    """A caller with a hard tool ceiling polls with `wait` and reads how
    much of its budget the queue took."""

    def enqueue_one(self):
        conn = db.connect()
        job_id = db.enqueue(conn, mode="shared", kind="submit",
                            argv=["true"], cwd="/tmp", label="true")
        return conn, job_id

    def test_wait_starts_a_dead_daemon_while_the_job_is_not_terminal(self):
        conn, job_id = self.enqueue_one()
        db.mark(conn, job_id, "waiting")
        with mock.patch.object(cli.daemon, "ensure_daemon") as ensure, \
                mock.patch.object(cli.db, "daemon_alive", return_value=False), \
                contextlib.redirect_stderr(io.StringIO()):
            rc = cli.cmd_wait(["--timeout", "0.3", str(job_id)])
        self.assertEqual(rc, 75)
        ensure.assert_called()

    def test_wait_on_a_terminal_job_needs_no_daemon(self):
        conn, job_id = self.enqueue_one()
        db.mark(conn, job_id, "done")
        conn.execute("UPDATE jobs SET exit_code = 7 WHERE id = ?", (job_id,))
        conn.commit()
        with mock.patch.object(cli.daemon, "ensure_daemon") as ensure, \
                mock.patch.object(cli.db, "daemon_alive", return_value=False):
            rc = cli.cmd_wait([str(job_id)])
        self.assertEqual(rc, 7)
        ensure.assert_not_called()

    def drive_await(self, grant_on_first_poll):
        """Run await_turn to a grant; the clock jumps 12 s while it sleeps."""
        conn, job_id = self.enqueue_one()
        clock = [1000.0]
        if grant_on_first_poll:
            db.grant(conn, job_id)

        def sleep(_s):
            clock[0] += 12.0
            db.grant(conn, job_id)

        err = io.StringIO()
        with mock.patch.object(cli.time, "time", lambda: clock[0]), \
                mock.patch.object(cli.time, "sleep", sleep), \
                mock.patch.object(cli.db, "daemon_alive", return_value=True), \
                contextlib.redirect_stderr(err):
            self.assertEqual(cli.await_turn(conn, job_id, None), "granted")
        return job_id, err.getvalue()

    def test_a_granted_waiter_says_how_long_it_queued(self):
        job_id, err = self.drive_await(grant_on_first_poll=False)
        self.assertIn("xcq: queued as #%d" % job_id, err)
        self.assertIn("xcq: #%d granted after 12s\n" % job_id, err)

    def test_an_immediate_grant_says_nothing_extra(self):
        _, err = self.drive_await(grant_on_first_poll=True)
        self.assertNotIn("granted after", err)
        self.assertNotIn("queued as", err)


class TestHousekeeping(TempHome):
    """The daemon's tick prunes, drops terminal rows' env.json, and sweeps
    lock files, at most once a day and in batches."""

    ROOT = os.path.dirname(os.path.realpath(__file__))
    NOW = 2000000000.0
    DUE = "housekeeping_due"

    def old_row(self, conn):
        job_id = db.enqueue(conn, mode="shared", kind="run",
                            argv=["/usr/bin/true"], cwd="/tmp", label="t")
        db.mark(conn, job_id, "done")
        # `prune` judges age by the real clock, not by `housekeep`'s `now`.
        conn.execute("UPDATE jobs SET ended_at=? WHERE id=?",
                     (time.time() - 30 * 86400, job_id))
        db.jobs_dir(job_id)
        return job_id

    def recent_row_with_env(self, conn):
        job_id = db.enqueue(conn, mode="shared", kind="submit",
                            argv=["true"], cwd="/tmp", label="t")
        db.mark(conn, job_id, "done")
        with open(os.path.join(db.jobs_dir(job_id), "env.json"), "w") as f:
            f.write("{}")
        return job_id

    def count(self, conn):
        return conn.execute("SELECT count(*) FROM jobs").fetchone()[0]

    def test_first_sight_seeds_due_a_day_out(self):
        conn = db.connect()
        old = self.old_row(conn)
        self.assertFalse(daemon.housekeep(conn, now=self.NOW))
        self.assertEqual(float(db.get_meta(conn, self.DUE)),
                         self.NOW + 86400)
        # Seeding is all a first sight does: nothing is pruned yet.
        self.assertIsNotNone(db.get(conn, old))

    def test_a_restart_does_not_reset_due(self):
        conn = db.connect()
        self.assertFalse(daemon.housekeep(conn, now=self.NOW))
        # A new process, so no module state of this one carries over.
        script = ("import sys; sys.path.insert(0, sys.argv[1]);"
                  " from xcqlib import daemon, db;"
                  " print(daemon.housekeep(db.connect(),"
                  " now=float(sys.argv[2])))")
        out = subprocess.run(
            ["/usr/bin/python3", "-c", script, self.ROOT,
             repr(self.NOW + 3600)],
            stdout=subprocess.PIPE, check=True, timeout=30).stdout
        self.assertEqual(out, b"False\n")
        self.assertEqual(float(db.get_meta(conn, self.DUE)),
                         self.NOW + 86400)

    def test_due_housekeeping_works_in_batches(self):
        conn = db.connect()
        old = [self.old_row(conn) for _ in range(25)]
        recent = [self.recent_row_with_env(conn) for _ in range(12)]
        db.set_meta(conn, self.DUE, repr(self.NOW - 1))
        with mock.patch.object(daemon, "HOUSEKEEPING_BATCH", 10):
            self.assertTrue(daemon.housekeep(conn, now=self.NOW))
            self.assertEqual(self.count(conn), 15 + 12)
            self.assertTrue(daemon.housekeep(conn, now=self.NOW + 1))
            self.assertFalse(daemon.housekeep(conn, now=self.NOW + 2))
        self.assertEqual(self.count(conn), 12)
        for job_id in old:
            self.assertFalse(os.path.exists(
                os.path.join(self.home, "jobs", str(job_id))))
        for job_id in recent:
            self.assertIsNotNone(db.get(conn, job_id))
            self.assertFalse(os.path.exists(db.env_path(job_id)))
        self.assertEqual(float(db.get_meta(conn, self.DUE)),
                         self.NOW + 2 + 86400)
        # And done for the day: the next call does nothing.
        self.old_row(conn)
        self.assertFalse(daemon.housekeep(conn, now=self.NOW + 3))
        self.assertEqual(self.count(conn), 13)

    def test_missing_jobs_dir_is_harmless(self):
        conn = db.connect()
        old = self.old_row(conn)
        shutil.rmtree(os.path.join(self.home, "jobs"))
        db.set_meta(conn, self.DUE, repr(self.NOW - 1))
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            self.assertFalse(daemon.housekeep(conn, now=self.NOW))
        self.assertEqual(err.getvalue(), "")
        self.assertIsNone(db.get(conn, old))

    def test_a_jobs_dir_with_no_row_is_left_alone(self):
        conn = db.connect()
        orphan = os.path.join(self.home, "jobs", "999")
        os.makedirs(orphan)
        with open(os.path.join(orphan, "env.json"), "w") as f:
            f.write("{}")
        db.set_meta(conn, self.DUE, repr(self.NOW - 1))
        self.assertFalse(daemon.housekeep(conn, now=self.NOW))
        self.assertTrue(os.path.exists(os.path.join(orphan, "env.json")))

    def test_an_unreadable_due_is_seeded_afresh(self):
        conn = db.connect()
        db.set_meta(conn, self.DUE, "not a number")
        self.assertFalse(daemon.housekeep(conn, now=self.NOW))
        self.assertEqual(float(db.get_meta(conn, self.DUE)),
                         self.NOW + 86400)

    def test_a_failed_pass_waits_a_day_before_trying_again(self):
        # Otherwise every tick would retry it, and log it.
        conn = db.connect()
        db.set_meta(conn, self.DUE, repr(self.NOW - 1))
        err = io.StringIO()
        with mock.patch.object(daemon.db, "prune",
                               side_effect=RuntimeError("boom")) as prune, \
                contextlib.redirect_stderr(err):
            self.assertFalse(daemon.housekeep(conn, now=self.NOW))
            self.assertFalse(daemon.housekeep(conn, now=self.NOW + 1))
        self.assertEqual(prune.call_count, 1)
        self.assertIn("xcq: housekeeping: prune failed: RuntimeError('boom')",
                      err.getvalue())
        self.assertEqual(float(db.get_meta(conn, self.DUE)),
                         self.NOW + 86400)

    def test_a_housekeeping_failure_does_not_escape_tick(self):
        conn = db.connect()
        db.set_meta(conn, self.DUE, repr(time.time() - 1))
        err = io.StringIO()
        with mock.patch.object(daemon.db, "prune",
                               side_effect=RuntimeError("boom")) as prune, \
                contextlib.redirect_stderr(err):
            daemon.tick(conn)
        prune.assert_called_once()
        self.assertIn("xcq: housekeeping: prune failed: RuntimeError('boom')",
                      err.getvalue())

    def test_one_env_that_cannot_be_removed_does_not_block_the_rest(self):
        conn = db.connect()
        ids = [self.recent_row_with_env(conn) for _ in range(3)]
        db.set_meta(conn, self.DUE, repr(self.NOW - 1))
        real = db.discard_env

        def discard(job_id):
            if job_id == ids[0]:
                raise PermissionError(errno.EACCES, "denied")
            real(job_id)

        err = io.StringIO()
        with mock.patch.object(daemon, "HOUSEKEEPING_BATCH", 2), \
                mock.patch.object(daemon.db, "discard_env",
                                  side_effect=discard), \
                contextlib.redirect_stderr(err):
            daemon.housekeep(conn, now=self.NOW)
            daemon.housekeep(conn, now=self.NOW + 1)
        for job_id in ids[1:]:
            self.assertFalse(os.path.exists(db.env_path(job_id)))
        self.assertTrue(os.path.exists(db.env_path(ids[0])))
        self.assertIn("#%d" % ids[0], err.getvalue())

    def test_a_full_batch_of_unremovable_env_files_is_out_of_work(self):
        conn = db.connect()
        self.recent_row_with_env(conn)
        with mock.patch.object(daemon.db, "discard_env",
                               side_effect=PermissionError(errno.EACCES,
                                                           "denied")), \
                contextlib.redirect_stderr(io.StringIO()):
            busy = daemon._env_pass(conn, 1, self.NOW)
        self.assertFalse(busy)

    def test_a_failing_pass_does_not_stop_the_others_or_push_due_back(self):
        conn = db.connect()
        job_id = self.recent_row_with_env(conn)
        db.set_meta(conn, self.DUE, repr(self.NOW - 1))
        err = io.StringIO()
        with mock.patch.object(daemon, "HOUSEKEEPING_BATCH", 1), \
                mock.patch.object(daemon.db, "prune",
                                  side_effect=RuntimeError("boom")), \
                contextlib.redirect_stderr(err):
            # The env pass filled its batch, so there may be more.
            self.assertTrue(daemon.housekeep(conn, now=self.NOW))
            self.assertFalse(os.path.exists(db.env_path(job_id)))
            self.assertEqual(float(db.get_meta(conn, self.DUE)),
                             self.NOW - 1)
            # Now every pass is out of work.
            self.assertFalse(daemon.housekeep(conn, now=self.NOW + 1))
        self.assertEqual(float(db.get_meta(conn, self.DUE)),
                         self.NOW + 1 + daemon.HOUSEKEEPING_EVERY)

    def test_a_due_in_the_far_future_is_clamped(self):
        conn = db.connect()
        db.set_meta(conn, self.DUE, repr(self.NOW + 10 * 86400))
        self.assertFalse(daemon.housekeep(conn, now=self.NOW))
        self.assertEqual(float(db.get_meta(conn, self.DUE)),
                         self.NOW + daemon.HOUSEKEEPING_EVERY)

    def test_housekeeping_runs_after_the_grant_loop(self):
        conn = db.connect()
        job_id = db.enqueue(conn, mode="shared", kind="run",
                            argv=["/bin/true"], cwd="/tmp", label="x")
        seen = []

        def record(c):
            seen.append(db.get(c, job_id)["state"])
            return False

        with mock.patch.object(daemon, "housekeep", side_effect=record):
            daemon.tick(conn)
        self.assertEqual(seen, ["granted"])


class TestLockSweep(TempHome):
    """Unused dd lock files are swept, and the sweep never lets two
    processes hold one lock exclusively on two different inodes."""

    def try_exclusive(self, path):
        """LOCK_EX|LOCK_NB on `path` as it stands now, from another process,
        the way a second `acquire` would open it. 'acquired' or 'busy'."""
        script = (
            "import fcntl, os, sys\n"
            "fd = os.open(sys.argv[1], os.O_RDWR | os.O_CREAT, 0o600)\n"
            "try:\n"
            "    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)\n"
            "    print('acquired')\n"
            "except OSError:\n"
            "    print('busy')\n")
        return subprocess.run(
            ["/usr/bin/python3", "-c", script, path],
            stdout=subprocess.PIPE, check=True, timeout=30,
        ).stdout.decode().strip()

    def backdate(self, name):
        os.utime(locks.lock_path(name), (time.time() - 3600,) * 2)

    def test_a_failed_mtime_bump_still_returns_the_held_lock(self):
        """The mtime only decides sweep eligibility; failing to set it must
        not lose the lock that was just taken."""
        path = locks.lock_path("dd-x")
        with mock.patch("os.utime", side_effect=OSError(errno.EPERM, "no")):
            fd = locks.acquire("dd-x", True, None, "test")
        try:
            self.assertEqual(self.try_exclusive(path), "busy")
        finally:
            os.close(fd)

    def test_a_swept_inode_is_never_held_beside_its_replacement(self):
        path = locks.lock_path("dd-x")
        swept = []

        def sweeper_runs_between_open_and_flock(name, fd):
            if swept:
                return
            self.backdate(name)
            swept.extend(locks.sweep_unused(max_age=0, limit=10))

        with mock.patch.object(locks, "_after_open",
                               sweeper_runs_between_open_and_flock):
            fd = locks.acquire("dd-x", True, None, "test")
        try:
            # The sweep really did fall into the window ...
            self.assertEqual(swept, ["dd-x"])
            # ... and still nobody else can take the lock at the path.
            self.assertEqual(self.try_exclusive(path), "busy")
        finally:
            os.close(fd)

    def test_probe_reads_the_file_the_path_names(self):
        # Swept between probe's open and its flock, with the path's new file
        # then held exclusively by someone else. The old file is free; the
        # lock is not.
        path = locks.lock_path("dd-p")
        holder = []
        script = (
            "import fcntl, os, sys\n"
            "fd = os.open(sys.argv[1], os.O_RDWR | os.O_CREAT, 0o600)\n"
            "fcntl.flock(fd, fcntl.LOCK_EX)\n"
            "print('held', flush=True)\n"
            "sys.stdin.read()\n")

        def swept_then_retaken(name, fd):
            if holder:
                return
            self.backdate(name)
            self.assertEqual(locks.sweep_unused(max_age=0, limit=10),
                             ["dd-p"])
            proc = subprocess.Popen(
                ["/usr/bin/python3", "-c", script, path],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE)
            holder.append(proc)
            self.assertEqual(proc.stdout.readline(), b"held\n")

        try:
            with mock.patch.object(locks, "_after_open", swept_then_retaken):
                self.assertEqual(locks.probe("dd-p"), "exclusive")
        finally:
            for proc in holder:
                proc.stdin.close()
                proc.wait(timeout=30)
                proc.stdout.close()

    def test_machine_is_never_swept(self):
        for name in ("machine", "dd-a"):
            os.close(locks.acquire(name, True, None, "test"))
            self.backdate(name)
        self.assertEqual(locks.sweep_unused(max_age=0, limit=10), ["dd-a"])
        self.assertTrue(os.path.exists(locks.lock_path("machine")))
        self.assertFalse(os.path.exists(locks.lock_path("dd-a")))

    def test_a_held_lock_is_not_swept(self):
        path = locks.lock_path("dd-h")
        fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_SH)
            self.backdate("dd-h")
            self.assertEqual(locks.sweep_unused(max_age=0, limit=10), [])
            self.assertEqual(os.stat(path).st_ino, os.fstat(fd).st_ino)
        finally:
            os.close(fd)

    def test_a_recently_used_lock_is_not_swept(self):
        # Created long ago, and used just now: `acquire` is the clock.
        os.close(os.open(locks.lock_path("dd-r"),
                         os.O_RDWR | os.O_CREAT, 0o600))
        self.backdate("dd-r")
        os.close(locks.acquire("dd-r", False, None, "test"))
        self.assertEqual(locks.sweep_unused(max_age=600, limit=10), [])
        self.assertTrue(os.path.exists(locks.lock_path("dd-r")))

    def test_a_sweeper_never_unlinks_a_file_it_did_not_lock(self):
        # Another sweep unlinked the file this one had just opened, and a
        # new holder made and locked the path's next file before this one
        # took its flock on the old one.
        path = locks.lock_path("dd-s")
        os.close(os.open(path, os.O_RDWR | os.O_CREAT, 0o600))
        self.backdate("dd-s")
        real_open = os.open
        new = []

        def open_then_replaced(p, flags, *rest):
            fd = real_open(p, flags, *rest)
            if p == path and not new:
                os.unlink(path)
                new.append(real_open(path, os.O_RDWR | os.O_CREAT, 0o600))
                fcntl.flock(new[0], fcntl.LOCK_EX)
            return fd

        try:
            with mock.patch.object(locks.os, "open", open_then_replaced):
                self.assertEqual(locks.sweep_unused(max_age=0, limit=10), [])
            self.assertEqual(os.stat(path).st_ino, os.fstat(new[0]).st_ino)
        finally:
            for fd in new:
                os.close(fd)

    def test_a_swept_locks_holder_dir_goes_if_empty(self):
        for name in ("dd-e", "dd-f"):
            os.close(locks.acquire(name, True, None, "test"))
            self.backdate(name)
        # A record left by a process that died: dd-f's directory is not
        # empty, so it stays.
        with open(os.path.join(locks.holders_dir("dd-f"), "1.json"), "w"):
            pass
        locks.holders_dir("dd-e")
        self.assertEqual(locks.sweep_unused(max_age=0, limit=10),
                         ["dd-e", "dd-f"])
        holders = os.path.join(self.home, "holders")
        self.assertFalse(os.path.exists(os.path.join(holders, "dd-e")))
        self.assertTrue(os.path.exists(os.path.join(holders, "dd-f")))

    def test_write_holder_survives_its_dir_vanishing(self):
        # The sweep's rmdir just after `holders_dir` made the directory.
        real = locks.holders_dir
        calls = []

        def made_then_removed(name):
            d = real(name)
            if not calls:
                os.rmdir(d)
            calls.append(name)
            return d

        with mock.patch.object(locks, "holders_dir", made_then_removed):
            p = locks.write_holder("dd-w", "exclusive", "t", ["true"])
        with open(p) as f:
            self.assertEqual(json.load(f)["pid"], os.getpid())

    def test_write_holder_survives_its_dir_vanishing_inside_makedirs(self):
        # The sweep's rmdir between makedirs' mkdir (EEXIST) and its isdir
        # check, which makedirs reports as FileExistsError. Only
        # seen under stress.
        real = os.makedirs
        calls = []

        def raced(d, *args, **kwargs):
            real(d, *args, **kwargs)
            if not calls and os.path.basename(d) == "dd-m":
                calls.append(d)
                os.rmdir(d)
                raise FileExistsError(errno.EEXIST, "File exists", d)

        with mock.patch.object(locks.os, "makedirs", raced):
            p = locks.write_holder("dd-m", "exclusive", "t", ["true"])
        self.assertEqual(len(calls), 1)
        with open(p) as f:
            self.assertEqual(json.load(f)["pid"], os.getpid())

    def test_write_holder_survives_the_einval_apfs_gives_mid_rmdir(self):
        real = open
        calls = []

        def raced(path, *args, **kwargs):
            if not calls and path.endswith(".json.tmp"):
                calls.append(path)
                raise OSError(errno.EINVAL, "Invalid argument", path)
            return real(path, *args, **kwargs)

        with mock.patch.object(locks, "open", raced, create=True):
            p = locks.write_holder("dd-i", "exclusive", "t", ["true"])
        self.assertEqual(len(calls), 1)
        with open(p) as f:
            self.assertEqual(json.load(f)["pid"], os.getpid())

    def test_write_holder_does_not_retry_forever(self):
        with mock.patch.object(locks, "holders_dir",
                               side_effect=FileExistsError(errno.EEXIST, "x")):
            with self.assertRaises(FileExistsError):
                locks.write_holder("dd-f", "exclusive", "t", ["true"])
            self.assertEqual(locks.holders_dir.call_count, 2)

    def test_live_holders_of_a_swept_name_is_empty(self):
        self.assertEqual(locks.live_holders("dd-gone"), [])
        # And it reads without making the directory again.
        self.assertFalse(os.path.exists(
            os.path.join(self.home, "holders", "dd-gone")))

    def test_housekeeping_sweeps_week_old_locks_in_batches(self):
        conn = db.connect()
        now = time.time()
        db.set_meta(conn, "housekeeping_due", repr(now - 1))
        ages = {"dd-a": 8, "dd-b": 8, "dd-c": 8, "dd-young": 6, "machine": 8}
        for name, days in ages.items():
            os.close(locks.acquire(name, False, None, "test"))
            os.utime(locks.lock_path(name), (now - days * 86400,) * 2)
        with mock.patch.object(daemon, "HOUSEKEEPING_BATCH", 2):
            self.assertTrue(daemon.housekeep(conn, now=now))
            self.assertFalse(daemon.housekeep(conn, now=now + 1))
        self.assertEqual(sorted(os.listdir(os.path.join(self.home, "locks"))),
                         ["dd-young.lock", "machine.lock"])


class TestVersion(unittest.TestCase):
    def test_version_prints_the_package_version(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = cli.main(["--version"])
        self.assertEqual(rc, 0)
        self.assertEqual(out.getvalue(), "xcq %s\n" % xcqlib.__version__)


if __name__ == "__main__":
    unittest.main(verbosity=2)
