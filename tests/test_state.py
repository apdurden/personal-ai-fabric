import multiprocessing
import sqlite3

import pytest

from fabric.scheduler import Actor, FabricManager
from fabric.state import State
from test_scheduler import plan


def _concurrent_dispatch(database, barrier, queue):
    manager = FabricManager(database, clock=lambda: 100.0)
    barrier.wait(timeout=10)
    try:
        order = manager.dispatch(Actor.owner(), "goal-1", "task-a")
        queue.put(("ok", order.attempt_id if order else None))
    except Exception as error:  # surfaced in parent assertion
        queue.put(("error", repr(error)))
    finally:
        manager.close()


def test_two_processes_race_to_claim_one_task_without_double_spend(tmp_path):
    """Would fail if SQLite allocation was safe only for sequential manager calls."""
    database = str(tmp_path / "fabric.db")
    owner = Actor.owner()
    manager = FabricManager(database, clock=lambda: 100.0)
    manager.register_worker(owner, "worker-1", {"lab.read"})
    manager.submit_goal(owner, plan())
    manager.close()
    context = multiprocessing.get_context("spawn")
    barrier, queue = context.Barrier(2), context.Queue()
    workers = [context.Process(target=_concurrent_dispatch, args=(database, barrier, queue)) for _ in range(2)]
    for worker in workers:
        worker.start()
    received = [queue.get(timeout=15) for _ in workers]
    for worker in workers:
        worker.join(timeout=15)
        assert worker.exitcode == 0
    assert received == [("ok", received[0][1]), ("ok", received[0][1])]
    reopened = FabricManager(database, clock=lambda: 100.0)
    assert reopened.state.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 1
    assert reopened.usage("goal-1")["task"] == 1


def test_transaction_rollback_keeps_event_and_counter_absent(tmp_path):
    """Would fail if a pre-commit interruption left an event or budget mutation durable."""
    manager = FabricManager(tmp_path / "fabric.db", clock=lambda: 100.0)
    manager.submit_goal(Actor.owner(), plan())
    with pytest.raises(RuntimeError, match="crash"):
        with manager.state.transaction() as db:
            db.execute("UPDATE usage_counters SET used=used+1 WHERE goal_id='goal-1' AND category='task'")
            db.execute("INSERT INTO events(goal_id,attempt_id,kind,detail,at) VALUES('goal-1',NULL,'test','crash',100)")
            raise RuntimeError("crash before commit")
    assert manager.usage("goal-1")["task"] == 0
    assert not [event for event in manager.events("goal-1") if event["kind"] == "test"]


def test_interrupted_schema_bootstrap_rolls_back_then_reopens(tmp_path, monkeypatch):
    """Would fail if a crash during schema creation left a partial version-zero database."""
    import fabric.state as state_module

    native_connect = sqlite3.connect

    class InterruptedConnection(sqlite3.Connection):
        def execute(self, statement, parameters=()):
            if "CREATE TABLE tasks" in statement:
                raise RuntimeError("crash during bootstrap")
            return super().execute(statement, parameters)

    def interrupted_connect(*args, **kwargs):
        kwargs["factory"] = InterruptedConnection
        return native_connect(*args, **kwargs)

    database = tmp_path / "fabric.db"
    monkeypatch.setattr(state_module.sqlite3, "connect", interrupted_connect)
    with pytest.raises(RuntimeError, match="bootstrap"):
        State(database)
    monkeypatch.setattr(state_module.sqlite3, "connect", native_connect)
    reopened = State(database)
    assert reopened.db.execute("PRAGMA user_version").fetchone()[0] == State.SCHEMA_VERSION
    assert reopened.db.execute("SELECT count(*) FROM nodes").fetchone()[0] == 0


def test_released_schema_version_is_rejected_before_using_incompatible_columns(tmp_path):
    """Would fail if an older database passed a stale version check then failed mid-operation."""
    database = tmp_path / "fabric.db"
    current = State(database)
    current.db.execute("INSERT INTO nodes VALUES('worker-1','[]',1,0,0)")
    current.db.execute("PRAGMA user_version=1")
    current.close()
    with pytest.raises(RuntimeError, match="unsupported schema version 1"):
        State(database)
    preserved = sqlite3.connect(database)
    assert preserved.execute("SELECT node_id FROM nodes").fetchone()[0] == "worker-1"


def test_attempt_rejects_goal_task_pair_without_a_task_row(tmp_path):
    """Would fail if attempts could point at a real goal but an orphaned task identifier."""
    state = State(tmp_path / "fabric.db")
    with state.transaction() as db:
        db.execute("INSERT INTO nodes VALUES('worker-1','[]',1,0,0)")
        db.execute("INSERT INTO goals VALUES('goal-1','key-1','{}','active',0,60,0)")
        db.execute("INSERT INTO tasks VALUES('goal-1','real','{}','queued',0)")
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("INSERT INTO attempts VALUES(?,?,?,?,?,?,?,?,?,?,?,NULL)",
                ('attempt-1','goal-1','missing',1,'worker-1','workspace-1','{}','dispatched',0,1,2))
