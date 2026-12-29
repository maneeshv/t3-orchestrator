import fcntl
import hashlib
import json
import os
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS bootstrap(started REAL);
CREATE TABLE IF NOT EXISTS settings(binding TEXT PRIMARY KEY, heartbeat REAL);
CREATE TABLE IF NOT EXISTS streams(env TEXT, name TEXT, cursor TEXT, checked REAL, PRIMARY KEY(env,name));
CREATE TABLE IF NOT EXISTS subscriptions(
 id TEXT PRIMARY KEY, worker TEXT, run TEXT, floor INTEGER, checkpoint INTEGER, state TEXT);
CREATE TABLE IF NOT EXISTS assignments(
 request TEXT PRIMARY KEY, worker TEXT, digest TEXT, state TEXT, run TEXT);
CREATE TABLE IF NOT EXISTS results(
 id TEXT PRIMARY KEY, worker TEXT, run TEXT, outcome TEXT, state TEXT, wake TEXT, created REAL);
CREATE TABLE IF NOT EXISTS interests(
 result TEXT, subscription TEXT, PRIMARY KEY(result,subscription));
CREATE TABLE IF NOT EXISTS episodes(worker TEXT PRIMARY KEY,identity TEXT);
CREATE TABLE IF NOT EXISTS blockers(
 id TEXT PRIMARY KEY, reason TEXT, since REAL);
"""


def digest(*parts):
    return hashlib.sha256(json.dumps(parts, sort_keys=True).encode()).hexdigest()


@contextmanager
def lock(path):
    with path.open("a") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


class Ledger:
    def __init__(self, path: Path, config):
        path.mkdir(mode=0o700, exist_ok=True, parents=True)
        if (
            path.is_symlink()
            or path.stat().st_uid != os.getuid()
            or path.stat().st_mode & 0o077
        ):
            raise ValueError("private directory required")
        self.path = path
        self.db = sqlite3.connect(
            path / "ledger.sqlite", timeout=5, check_same_thread=False
        )
        self.db.row_factory = sqlite3.Row
        self.sql = self.db.execute
        self.db.executescript(SCHEMA)
        binding = digest(config.model_dump(exclude={"interval"}))
        with self.db:
            self.sql("BEGIN IMMEDIATE")
            if "scope" not in {
                r["name"] for r in self.sql("PRAGMA table_info(subscriptions)")
            }:
                self.sql(
                    "ALTER TABLE subscriptions ADD COLUMN scope TEXT NOT NULL DEFAULT 'my_assignments' CHECK(scope IN ('my_assignments','all_activity'))"
                )
                # Do not backfill older runs when upgrading an existing watch.
                self.sql(
                    "UPDATE subscriptions SET floor=max(floor,checkpoint) WHERE run IS NULL AND state='active'"
                )
            self.sql(
                "INSERT INTO settings SELECT ?, NULL WHERE NOT EXISTS (SELECT 1 FROM settings)",
                (binding,),
            )
            if self.sql("SELECT binding FROM settings").fetchone()[0] != binding:
                raise ValueError("configuration mismatch")

    def rows(self, sql, *args):
        return [dict(row) for row in self.sql(sql, args)]

    def block(self, key, reason=None):
        if reason:
            self.sql(
                "INSERT INTO blockers VALUES(?,?,?) ON CONFLICT(id) DO UPDATE SET reason=excluded.reason",
                (key, reason, time.time()),
            )
        else:
            self.sql("DELETE FROM blockers WHERE id=?", (key,))

    def recover(self):
        # Caller holds operations lock. An in-flight write therefore lost its owner.
        with self.db:
            for table, column in (("assignments", "request"), ("results", "id")):
                for row in self.rows(
                    f"SELECT {column} AS key FROM {table} WHERE state='sending'"
                ):
                    self.block(table + ":" + row["key"], "unknown delivery")
                self.sql(f"UPDATE {table} SET state='unknown' WHERE state='sending'")

    def status(self, interval):
        heartbeat = self.sql("SELECT heartbeat FROM settings").fetchone()[0]
        blockers = self.rows("SELECT * FROM blockers ORDER BY since")
        return dict(
            heartbeat=heartbeat,
            healthy=bool(
                heartbeat
                and 0 <= time.time() - heartbeat < max(30, interval * 3)
                and not blockers
            ),
            streams=self.rows("SELECT * FROM streams"),
            blockers=blockers,
            counts=self.rows("SELECT state,count(*) AS n FROM results GROUP BY state"),
        )

    def subscriptions(self):
        return self.rows(
            "SELECT * FROM subscriptions WHERE state='active' ORDER BY worker,id"
        )

    def notice(self, notice_id):
        rows = self.rows("SELECT * FROM results WHERE id=?", notice_id)
        return rows[0] if rows else None

    def pending(self):
        return self.rows(
            "SELECT * FROM results WHERE state IN ('pending','unknown','sending') ORDER BY created"
        )

    def dashboard(self, interval):
        return dict(
            self.status(interval),
            subscriptions=self.subscriptions(),
            pending=self.pending(),
            assignments=self.rows(
                "SELECT request,worker,state,run FROM assignments ORDER BY rowid DESC LIMIT 50"
            ),
            recent=self.rows("SELECT * FROM results ORDER BY created DESC LIMIT 50"),
        )
