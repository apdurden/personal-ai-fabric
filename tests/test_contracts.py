import math

import pytest
from pydantic import ValidationError

from fabric.contracts import GoalPlan, TaskSpec, WorkOrder, WorkResult


def task(task_id="investigate", **changes):
    data = {
        "task_id": task_id,
        "objective": "Inspect synthetic board behavior",
        "repository_id": "synthetic-board",
        "base_revision": "a" * 40,
        "required_capabilities": ("lab.read",),
        "destinations": ("result-store",),
        "input_digests": ("sha256:" + "b" * 64,),
        "evidence_expectations": ("pytest",),
        "timeout_seconds": 60.0,
        "lease_seconds": 30.0,
        "max_attempts": 2,
    }
    data.update(changes)
    return data


def plan(**changes):
    data = {
        "version": "v1",
        "goal_id": "goal-1",
        "idempotency_key": "submit-1",
        "objective": "Diagnose a synthetic failure",
        "policy_version": "v1",
        "deadline_seconds": 300.0,
        "tasks": (task(),),
    }
    data.update(changes)
    return data


def test_goal_plan_is_strict_frozen_and_rejects_unsafe_limits():
    """Would fail if unknown/coerced/nonfinite or oversized limits entered scheduling."""
    valid = GoalPlan(**plan())
    assert valid.tasks[0].task_id == "investigate"
    with pytest.raises(ValidationError):
        GoalPlan(**plan(extra="no"))
    with pytest.raises(ValidationError):
        GoalPlan(**plan(deadline_seconds="300"))
    with pytest.raises(ValidationError):
        GoalPlan(**plan(deadline_seconds=math.inf))
    with pytest.raises(ValidationError):
        GoalPlan(**plan(deadline_seconds=3601.0))
    with pytest.raises(ValidationError):
        GoalPlan(**plan(tasks=(task(timeout_seconds=601.0),)))
    with pytest.raises(ValidationError):
        valid.goal_id = "other"


def test_result_binds_assignment_and_requires_passing_command_evidence():
    """Would fail if prose success could bypass assignment identity or command evidence."""
    good = {
        "version": "v1", "goal_id": "goal-1", "task_id": "investigate",
        "attempt_id": "investigate.a1", "generation": 1, "node_id": "worker-1",
        "repository_id": "synthetic-board", "base_revision": "a" * 40,
        "workspace_id": "workspace-goal-1-investigate-1", "outcome": "succeeded",
        "facts": ("The test passed.",), "hypotheses": (), "blockers": (),
        "commands": ({"command": "pytest", "exit_status": 0, "required": True},),
        "artifact_digests": ("sha256:" + "c" * 64,), "patch_digest": None,
    }
    assert WorkResult(**good).outcome == "succeeded"
    with pytest.raises(ValidationError):
        WorkResult(**{**good, "commands": ()})
    with pytest.raises(ValidationError):
        WorkResult(**{**good, "commands": ({"command": "pytest", "exit_status": 1, "required": True},)})
    with pytest.raises(ValidationError):
        WorkResult(**{**good, "workspace_id": "/host/chosen/path"})
    with pytest.raises(ValidationError):
        WorkResult(**{**good, "facts": ("x" * 1001,)})


def test_work_order_rejects_unbounded_worker_path_and_nonfinite_lease():
    """Would fail if a dispatcher could hand a worker an arbitrary host path or invalid lease."""
    data = {
        "goal_id": "goal-1", "task_id": "investigate", "attempt_id": "investigate.a1",
        "generation": 1, "node_id": "worker-1", "workspace_id": "workspace-goal-1-investigate-1",
        "policy_version": "v1", "objective": "Inspect", "repository_id": "synthetic-board",
        "base_revision": "a" * 40, "required_capabilities": ("lab.read",),
        "destinations": ("result-store",), "input_digests": ("sha256:" + "b" * 64,),
        "evidence_expectations": ("pytest",), "dependencies": (), "timeout_seconds": 60.0, "lease_seconds": 30.0,
        "issued_at": 100.0, "lease_expires_at": 130.0, "attempt_deadline_at": 160.0, "goal_deadline_at": 300.0,
    }
    assert WorkOrder(**data).node_id == "worker-1"
    with pytest.raises(ValidationError):
        WorkOrder(**{**data, "workspace_id": "/tmp/worker-choice"})
    with pytest.raises(ValidationError):
        WorkOrder(**{**data, "lease_seconds": math.nan})


def test_work_order_carries_manager_authorization_window_and_dependencies():
    """Would fail if workers had to infer scope or authorization expiry from receipt time."""
    data = {
        "goal_id": "goal-1", "task_id": "investigate", "attempt_id": "attempt-goal-1-investigate-1",
        "generation": 1, "node_id": "worker-1", "workspace_id": "workspace-goal-1-investigate-1",
        "policy_version": "v1", "objective": "Inspect", "repository_id": "synthetic-board",
        "base_revision": "a" * 40, "required_capabilities": ("lab.read",),
        "destinations": ("result-store",), "input_digests": ("sha256:" + "b" * 64,),
        "evidence_expectations": ("pytest",), "dependencies": ("prepare",),
        "timeout_seconds": 60.0, "lease_seconds": 30.0, "issued_at": 100.0,
        "lease_expires_at": 130.0, "attempt_deadline_at": 160.0, "goal_deadline_at": 300.0,
    }
    assert WorkOrder(**data).dependencies == ("prepare",)
    with pytest.raises(ValidationError):
        WorkOrder(**{**data, "lease_expires_at": math.inf})
    with pytest.raises(ValidationError):
        WorkOrder(**{**data, "lease_expires_at": 161.0})
    with pytest.raises(ValidationError):
        WorkOrder(**{**data, "evidence_expectations": ("x" * 501,)})
    with pytest.raises(ValidationError):
        WorkOrder(**{**data, "lease_expires_at": 131.0})
    with pytest.raises(ValidationError):
        WorkOrder(**{**data, "attempt_deadline_at": 161.0, "goal_deadline_at": 4000.0})
