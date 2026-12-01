from fabric.scheduler import Actor, FabricManager
from test_scheduler import plan


def test_restart_and_expiry_fence_attempt_until_confirmed_stopped(tmp_path):
    """Would fail if a restart/expired lease blindly replayed a possibly live writer."""
    owner = Actor.owner()
    manager = FabricManager(tmp_path / "fabric.db", clock=lambda: 100.0)
    manager.register_worker(owner, "worker-1", {"lab.read"})
    manager.submit_goal(owner, plan())
    order = manager.dispatch(owner, "goal-1", "task-a")
    manager.acknowledge(Actor.worker("worker-1"), order.attempt_id)
    restarted = FabricManager(tmp_path / "fabric.db", clock=lambda: 200.0)
    assert restarted.task_state("goal-1", "task-a") == "reconciling"
    assert restarted.dispatch(owner, "goal-1", "task-a") is None
    restarted.reconcile(owner, order.attempt_id, stopped=True)
    retry = restarted.dispatch(owner, "goal-1", "task-a")
    assert retry.generation == 2


def test_lease_expiry_boundary_fences_result_before_competing_retry(tmp_path):
    """Would fail if a result at its exact lease boundary still established success."""
    now = [100.0]
    manager = FabricManager(tmp_path / "fabric.db", clock=lambda: now[0])
    owner = Actor.owner()
    manager.register_worker(owner, "worker-1", {"lab.read"})
    manager.submit_goal(owner, plan())
    order = manager.dispatch(owner, "goal-1", "task-a")
    manager.acknowledge(Actor.worker("worker-1"), order.attempt_id)
    now[0] = 130.0
    manager.tick()
    assert manager.task_state("goal-1", "task-a") == "reconciling"
    assert manager.dispatch(owner, "goal-1", "task-a") is None
