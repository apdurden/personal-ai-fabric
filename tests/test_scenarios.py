import pytest

from fabric.scheduler import Actor, FabricManager
from fabric.simulation import run_scenarios
from fabric.policy import Policy
from test_scheduler import plan, result


def test_fake_scenarios_demonstrate_completion_and_interruption_retry(tmp_path):
    """Would fail if the promised fake-worker paths stopped exercising recovery."""
    outcomes = run_scenarios(tmp_path / "scenario.db")
    assert outcomes == {"normal": "succeeded", "recovered_generation": 2,
                        "simulation_only": True, "model_calls": 0, "worker_processes": 0}


def test_revocation_and_cancellation_fence_authoritative_results(tmp_path):
    """Would fail if a revoked/cancelled unreachable worker became a completed process."""
    manager = FabricManager(tmp_path / "fabric.db", clock=lambda: 100.0)
    owner = Actor.owner()
    manager.register_worker(owner, "worker-1", {"lab.read"})
    manager.submit_goal(owner, plan())
    order = manager.dispatch(owner, "goal-1", "task-a")
    manager.acknowledge(Actor.worker("worker-1"), order.attempt_id)
    manager.revoke_worker(owner, "worker-1")
    assert manager.submit_result(Actor.worker("worker-1"), result(order)) == "late"
    assert manager.task_state("goal-1", "task-a") == "reconciling"
    manager.cancel_goal(owner, "goal-1")
    assert manager.task_state("goal-1", "task-a") == "reconciling"


def test_reserved_invocations_are_separate_and_persisted(tmp_path):
    """Would fail if task attempts could consume review/synthesis reservations."""
    owner = Actor.owner()
    manager = FabricManager(tmp_path / "fabric.db", clock=lambda: 100.0)
    manager.submit_goal(owner, plan())
    manager.consume_invocation(owner, "goal-1", "planning")
    manager.consume_invocation(owner, "goal-1", "planning")
    with pytest.raises(ValueError, match="exhausted"):
        manager.consume_invocation(owner, "goal-1", "planning")
    assert manager.usage("goal-1") == {"planning": 2, "task": 0, "review": 0, "synthesis": 0}
    manager.close()
    reopened = FabricManager(tmp_path / "fabric.db", clock=lambda: 100.0)
    assert reopened.usage("goal-1")["planning"] == 2


def test_only_one_connection_claims_the_single_task_and_spend(tmp_path):
    """Would fail if independent SQLite managers could allocate competing writers."""
    owner = Actor.owner()
    first = FabricManager(tmp_path / "fabric.db", clock=lambda: 100.0)
    first.register_worker(owner, "worker-1", {"lab.read"})
    first.submit_goal(owner, plan())
    second = FabricManager(tmp_path / "fabric.db", clock=lambda: 100.0)
    claimed = first.dispatch(owner, "goal-1", "task-a")
    replay = second.dispatch(owner, "goal-1", "task-a")
    assert claimed == replay
    assert second.usage("goal-1")["task"] == 1


def test_policy_proposal_cannot_raise_approved_limits():
    """Would fail if a caller could widen the approved worker/attempt envelope."""
    with pytest.raises(ValueError, match="approved"):
        Policy(max_workers=3)
    with pytest.raises(ValueError, match="approved"):
        Policy(task_slots=7)
