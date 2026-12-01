"""Runnable deterministic fake-worker paths; never starts a worker process or model."""
from __future__ import annotations

import json
import tempfile
from pathlib import Path

from .contracts import GoalPlan, WorkResult
from .scheduler import Actor, FabricManager


def _plan(goal_id: str, key: str, task_id: str) -> GoalPlan:
    return GoalPlan(version="v1", goal_id=goal_id, idempotency_key=key, objective="Synthetic scenario",
        policy_version="v1", deadline_seconds=300.0, tasks=({"task_id": task_id, "objective": "Inspect synthetic data",
        "repository_id": "synthetic-board", "base_revision": "a" * 40, "required_capabilities": ("lab.read",),
        "destinations": ("result-store",), "input_digests": ("sha256:" + "b" * 64,),
        "evidence_expectations": ("pytest",), "timeout_seconds": 60.0, "lease_seconds": 30.0, "max_attempts": 2},))


def _success(order) -> WorkResult:
    return WorkResult(version="v1", goal_id=order.goal_id, task_id=order.task_id, attempt_id=order.attempt_id,
        generation=order.generation, node_id=order.node_id, repository_id=order.repository_id,
        base_revision=order.base_revision, workspace_id=order.workspace_id, outcome="succeeded", facts=("Fake pytest passed.",),
        hypotheses=(), blockers=(), commands=({"command": "pytest", "exit_status": 0, "required": True},),
        artifact_digests=("sha256:" + "c" * 64,), patch_digest=None)


def _run(database: Path) -> dict[str, object]:
    now = [100.0]
    clock = lambda: now[0]
    owner = Actor.owner()
    manager = FabricManager(database, clock=clock)
    manager.register_worker(owner, "worker-1", {"lab.read"})
    manager.submit_goal(owner, _plan("goal-normal", "normal-key", "normal-task"))
    normal = manager.dispatch(owner, "goal-normal", "normal-task")
    manager.acknowledge(Actor.worker("worker-1"), normal.attempt_id)
    assert manager.submit_result(Actor.worker("worker-1"), _success(normal)) == "accepted"

    manager.submit_goal(owner, _plan("goal-recovery", "recovery-key", "recovery-task"))
    interrupted = manager.dispatch(owner, "goal-recovery", "recovery-task")
    manager.acknowledge(Actor.worker("worker-1"), interrupted.attempt_id)
    manager.close()
    restarted = FabricManager(database, clock=clock)
    restarted.reconcile(owner, interrupted.attempt_id, stopped=True)
    retry = restarted.dispatch(owner, "goal-recovery", "recovery-task")
    summary = {"normal": "succeeded", "recovered_generation": retry.generation,
               "simulation_only": True, "model_calls": 0, "worker_processes": 0}
    restarted.close()
    return summary


def run_scenarios(database: str | Path | None = None) -> dict[str, object]:
    """Run normal completion and explicit restart/reconcile/retry without persistent state by default."""
    if database is not None:
        return _run(Path(database))
    with tempfile.TemporaryDirectory(prefix="fabric-simulation-") as directory:
        return _run(Path(directory) / "fabric.db")


if __name__ == "__main__":
    print(json.dumps(run_scenarios(), sort_keys=True))
