"""SQLite schema and transaction boundary for the simulator."""
from __future__ import annotations

import contextlib
import sqlite3
from pathlib import Path


class State:
    SCHEMA_VERSION = 2

    def __init__(self, path: str | Path):
        self.path = str(path)
        self.db = sqlite3.connect(self.path, timeout=2.0, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("PRAGMA busy_timeout=2000")
        version = self.db.execute("PRAGMA user_version").fetchone()[0]
        if version not in (0, self.SCHEMA_VERSION):
            raise RuntimeError(f"unsupported schema version {version}")
        if version == 0:
            try:
                self.db.execute("BEGIN IMMEDIATE")
                self._create()
                self.db.execute(f"PRAGMA user_version={self.SCHEMA_VERSION}")
                self.db.execute("COMMIT")
            except BaseException:
                self.db.execute("ROLLBACK")
                raise

    def _create(self) -> None:
        statements = """
        CREATE TABLE nodes (node_id TEXT PRIMARY KEY, capabilities TEXT NOT NULL,
          available INTEGER NOT NULL, revoked INTEGER NOT NULL, created_at REAL NOT NULL);
        CREATE TABLE goals (goal_id TEXT PRIMARY KEY, idempotency_key TEXT UNIQUE NOT NULL,
          payload TEXT NOT NULL, state TEXT NOT NULL, created_at REAL NOT NULL,
          deadline_at REAL NOT NULL, paused INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE tasks (goal_id TEXT NOT NULL REFERENCES goals(goal_id), task_id TEXT NOT NULL,
          payload TEXT NOT NULL, state TEXT NOT NULL, generation INTEGER NOT NULL DEFAULT 0,
          PRIMARY KEY(goal_id, task_id));
        CREATE TABLE dependencies (goal_id TEXT NOT NULL, task_id TEXT NOT NULL,
          depends_on TEXT NOT NULL, PRIMARY KEY(goal_id,task_id,depends_on),
          FOREIGN KEY(goal_id,task_id) REFERENCES tasks(goal_id,task_id),
          FOREIGN KEY(goal_id,depends_on) REFERENCES tasks(goal_id,task_id));
        CREATE TABLE attempts (attempt_id TEXT PRIMARY KEY, goal_id TEXT NOT NULL, task_id TEXT NOT NULL,
          generation INTEGER NOT NULL, node_id TEXT NOT NULL REFERENCES nodes(node_id), workspace_id TEXT NOT NULL,
          work_order TEXT NOT NULL, state TEXT NOT NULL, dispatched_at REAL NOT NULL,
          lease_expires_at REAL NOT NULL, attempt_deadline_at REAL NOT NULL, acknowledged_at REAL, UNIQUE(goal_id,task_id,generation),
          UNIQUE(goal_id,task_id,workspace_id),
          FOREIGN KEY(goal_id,task_id) REFERENCES tasks(goal_id,task_id));
        CREATE TABLE results (attempt_id TEXT PRIMARY KEY REFERENCES attempts(attempt_id), payload TEXT NOT NULL,
          disposition TEXT NOT NULL, accepted_at REAL NOT NULL);
        CREATE TABLE late_results (id INTEGER PRIMARY KEY, attempt_id TEXT NOT NULL, payload TEXT NOT NULL,
          actor_id TEXT NOT NULL, reason TEXT NOT NULL, received_at REAL NOT NULL,
          UNIQUE(attempt_id,payload,actor_id,reason));
        CREATE TABLE usage_counters (goal_id TEXT NOT NULL REFERENCES goals(goal_id), category TEXT NOT NULL,
          used INTEGER NOT NULL, PRIMARY KEY(goal_id,category));
        CREATE TABLE events (id INTEGER PRIMARY KEY, goal_id TEXT, attempt_id TEXT, kind TEXT NOT NULL,
          detail TEXT NOT NULL, at REAL NOT NULL);
        """.split(";")
        for statement in statements:
            if statement.strip():
                self.db.execute(statement)

    @contextlib.contextmanager
    def transaction(self):
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield self.db
        except BaseException:
            self.db.execute("ROLLBACK")
            raise
        else:
            self.db.execute("COMMIT")

    def close(self) -> None:
        self.db.close()
