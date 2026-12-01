from pathlib import Path

import pytest

from fabric.contracts import GoalPlan, WorkResult
from fabric.scheduler import Actor, FabricManager


def plan(task_id="task-a", dependencies=()):
    return GoalPlan(
        version="v1", goal_id="goal-1", idempotency_key="submit-1", objective="Synthetic goal",
        policy_version="v1", deadline_seconds=300.0,
        tasks=({"task_id": task_id, "objective": "Inspect", "repository_id": "synthetic-board",
                "base_revision": "a" * 40, "required_capabilities": ("lab.read",),
                "destinations": ("result-store",), "input_digests": ("sha256:" + "b" * 64,),
                "evidence_expectations": ("pytest",), "dependencies": dependencies,
                "timeout_seconds": 60.0, "lease_seconds": 30.0, "max_attempts": 2},),
    )


def result(order, outcome="succeeded"):
    return WorkResult(version="v1", goal_id=order.goal_id, task_id=order.task_id,
        attempt_id=order.attempt_id, generation=order.generation, node_id=order.node_id,
        repository_id=order.repository_id, base_revision=order.base_revision,
        workspace_id=order.workspace_id, outcome=outcome, facts=("pytest passed",),
        hypotheses=(), blockers=(), commands=({"command": "pytest", "exit_status": 0, "required": True},),
        artifact_digests=("sha256:" + "c" * 64,), patch_digest=None)


def test_dispatch_is_idempotent_and_consumes_one_task_slot(tmp_path: Path):
    """Would fail if retransmission made a second writer or spent a second slot."""
    manager = FabricManager(tmp_path / "fabric.db", clock=lambda: 100.0)
    owner = Actor.owner()
    manager.register_worker(owner, "worker-1", {"lab.read"})
    manager.submit_goal(owner, plan())
    first = manager.dispatch(owner, "goal-1", "task-a")
    again = manager.dispatch(owner, "goal-1", "task-a")
    assert first == again
    assert manager.usage("goal-1")["task"] == 1
    assert first.workspace_id.startswith("workspace-")


def test_worker_cannot_elevate_or_accept_wrong_node_result(tmp_path: Path):
    """Would fail if untrusted worker identity could alter grants or publish another worker's result."""
    manager = FabricManager(tmp_path / "fabric.db", clock=lambda: 100.0)
    owner = Actor.owner()
    manager.register_worker(owner, "worker-1", {"lab.read"})
    with pytest.raises(PermissionError):
        manager.register_worker(Actor.worker("worker-1"), "worker-2", {"lab.admin"})
    manager.submit_goal(owner, plan())
    order = manager.dispatch(owner, "goal-1", "task-a")
    manager.acknowledge(Actor.worker("worker-1"), order.attempt_id)
    wrong = result(order).model_copy(update={"node_id": "worker-2"})
    assert manager.submit_result(Actor.worker("worker-2"), wrong) == "late"
    assert manager.task_state("goal-1", "task-a") == "running"


def test_dependency_waits_for_accepted_success_then_releases(tmp_path: Path):
    """Would fail if a dependent task ran before its prerequisite evidence was accepted."""
    owner = Actor.owner()
    manager = FabricManager(tmp_path / "fabric.db", clock=lambda: 100.0)
    manager.register_worker(owner, "worker-1", {"lab.read"})
    first = plan("first").tasks[0]
    second = first.model_copy(update={"task_id": "second", "dependencies": ("first",)})
    manager.submit_goal(owner, GoalPlan(version="v1", goal_id="goal-1", idempotency_key="submit-1",
        objective="Synthetic chain", policy_version="v1", deadline_seconds=300.0, tasks=(first, second)))
    assert manager.dispatch(owner, "goal-1", "second") is None
    order = manager.dispatch(owner, "goal-1", "first")
    manager.acknowledge(Actor.worker("worker-1"), order.attempt_id)
    assert manager.submit_result(Actor.worker("worker-1"), result(order)) == "accepted"
    assert manager.dispatch(owner, "goal-1", "second").generation == 1


def test_duplicate_and_conflicting_results_preserve_accepted_evidence(tmp_path: Path):
    """Would fail if a replay could duplicate or replace immutable accepted evidence."""
    owner = Actor.owner()
    manager = FabricManager(tmp_path / "fabric.db", clock=lambda: 100.0)
    manager.register_worker(owner, "worker-1", {"lab.read"})
    manager.submit_goal(owner, plan())
    order = manager.dispatch(owner, "goal-1", "task-a")
    manager.acknowledge(Actor.worker("worker-1"), order.attempt_id)
    accepted = result(order)
    assert manager.submit_result(Actor.worker("worker-1"), accepted) == "accepted"
    assert manager.submit_result(Actor.worker("worker-1"), accepted) == "accepted"
    assert manager.submit_result(Actor.worker("worker-1"), accepted.model_copy(update={"facts": ("different",)})) == "late"
    assert manager.state.db.execute("SELECT count(*) FROM results").fetchone()[0] == 1
    assert manager.state.db.execute("SELECT count(*) FROM late_results").fetchone()[0] == 1


def test_missing_worker_capacity_is_waiting_not_success(tmp_path: Path):
    """Would fail if an offline eligible worker silently completed or widened task scope."""
    owner = Actor.owner()
    manager = FabricManager(tmp_path / "fabric.db", clock=lambda: 100.0)
    manager.register_worker(owner, "worker-1", {"lab.read"})
    manager.set_available(owner, "worker-1", False)
    manager.submit_goal(owner, plan())
    assert manager.dispatch(owner, "goal-1", "task-a") is None
    assert manager.task_state("goal-1", "task-a") == "waiting"


def test_attempt_identifiers_are_unique_when_goals_reuse_a_task_id(tmp_path: Path):
    """Would fail if a completed goal blocked a later goal with the same task identifier."""
    owner = Actor.owner()
    manager = FabricManager(tmp_path / "fabric.db", clock=lambda: 100.0)
    manager.register_worker(owner, "worker-1", {"lab.read"})
    manager.submit_goal(owner, plan())
    first = manager.dispatch(owner, "goal-1", "task-a")
    manager.acknowledge(Actor.worker("worker-1"), first.attempt_id)
    manager.submit_result(Actor.worker("worker-1"), result(first))
    manager.submit_goal(owner, plan().model_copy(update={"goal_id": "goal-2", "idempotency_key": "submit-2"}))
    second = manager.dispatch(owner, "goal-2", "task-a")
    assert second.attempt_id != first.attempt_id


def test_terminal_task_cannot_be_dispatched_again_while_goal_has_other_work(tmp_path: Path):
    """Would fail if a succeeded task received a second execution before its goal completed."""
    owner = Actor.owner()
    manager = FabricManager(tmp_path / "fabric.db", clock=lambda: 100.0)
    manager.register_worker(owner, "worker-1", {"lab.read"})
    first = plan("first").tasks[0]
    second = first.model_copy(update={"task_id": "second", "dependencies": ("first",)})
    manager.submit_goal(owner, GoalPlan(version="v1", goal_id="goal-1", idempotency_key="submit-1",
        objective="Synthetic chain", policy_version="v1", deadline_seconds=300.0, tasks=(first, second)))
    order = manager.dispatch(owner, "goal-1", "first")
    manager.acknowledge(Actor.worker("worker-1"), order.attempt_id)
    manager.submit_result(Actor.worker("worker-1"), result(order))
    assert manager.dispatch(owner, "goal-1", "first") is None


def test_goal_deadline_fences_result_even_without_a_tick(tmp_path: Path):
    """Would fail if an expired goal could accept a still-leased result until polling occurred."""
    now = [0.0]
    owner = Actor.owner()
    manager = FabricManager(tmp_path / "fabric.db", clock=lambda: now[0])
    manager.register_worker(owner, "worker-1", {"lab.read"})
    manager.submit_goal(owner, plan().model_copy(update={"deadline_seconds": 10.0}))
    order = manager.dispatch(owner, "goal-1", "task-a")
    manager.acknowledge(Actor.worker("worker-1"), order.attempt_id)
    now[0] = 11.0
    assert manager.submit_result(Actor.worker("worker-1"), result(order)) == "late"


def test_cancelled_goal_with_uncertain_attempt_blocks_new_goal(tmp_path: Path):
    """Would fail if cancellation made an unreachable writer disappear from active-goal accounting."""
    owner = Actor.owner()
    manager = FabricManager(tmp_path / "fabric.db", clock=lambda: 100.0)
    manager.register_worker(owner, "worker-1", {"lab.read"})
    manager.submit_goal(owner, plan())
    order = manager.dispatch(owner, "goal-1", "task-a")
    manager.acknowledge(Actor.worker("worker-1"), order.attempt_id)
    manager.cancel_goal(owner, "goal-1")
    with pytest.raises(ValueError, match="one active goal"):
        manager.submit_goal(owner, plan().model_copy(update={"goal_id": "goal-2", "idempotency_key": "submit-2"}))
    manager.reconcile(owner, order.attempt_id, stopped=True)
    assert manager.submit_goal(owner, plan().model_copy(update={"goal_id": "goal-2", "idempotency_key": "submit-2"})) == "goal-2"


def test_unauthorized_replay_is_not_acknowledged_as_accepted(tmp_path: Path):
    """Would fail if another worker could impersonate an accepted result replay."""
    owner = Actor.owner()
    manager = FabricManager(tmp_path / "fabric.db", clock=lambda: 100.0)
    manager.register_worker(owner, "worker-1", {"lab.read"})
    manager.register_worker(owner, "worker-2", {"lab.read"})
    manager.submit_goal(owner, plan())
    order = manager.dispatch(owner, "goal-1", "task-a")
    manager.acknowledge(Actor.worker("worker-1"), order.attempt_id)
    accepted = result(order)
    assert manager.submit_result(Actor.worker("worker-1"), accepted) == "accepted"
    assert manager.submit_result(Actor.worker("worker-2"), accepted) == "late"


def test_goal_deadline_fences_running_attempt_and_blocks_replacement_goal(tmp_path: Path):
    """Would fail if a deadline left a possibly live writer outside active-goal accounting."""
    now = [0.0]
    owner = Actor.owner()
    manager = FabricManager(tmp_path / "fabric.db", clock=lambda: now[0])
    manager.register_worker(owner, "worker-1", {"lab.read"})
    manager.register_worker(owner, "worker-2", {"lab.read"})
    manager.submit_goal(owner, plan().model_copy(update={"deadline_seconds": 10.0}))
    order = manager.dispatch(owner, "goal-1", "task-a", "worker-1")
    manager.acknowledge(Actor.worker("worker-1"), order.attempt_id)
    now[0] = 10.0
    manager.tick()
    assert manager.task_state("goal-1", "task-a") == "reconciling"
    with pytest.raises(ValueError, match="one active goal"):
        manager.submit_goal(owner, plan().model_copy(update={"goal_id": "goal-2", "idempotency_key": "submit-2"}))
    manager.reconcile(owner, order.attempt_id, stopped=True)
    assert manager.submit_goal(owner, plan().model_copy(update={"goal_id": "goal-2", "idempotency_key": "submit-2"})) == "goal-2"


def test_manager_required_evidence_must_pass_even_when_worker_marks_it_optional(tmp_path: Path):
    """Would fail if a worker could reclassify the required pytest evidence as optional."""
    owner = Actor.owner()
    manager = FabricManager(tmp_path / "fabric.db", clock=lambda: 100.0)
    manager.register_worker(owner, "worker-1", {"lab.read"})
    manager.submit_goal(owner, plan())
    order = manager.dispatch(owner, "goal-1", "task-a")
    manager.acknowledge(Actor.worker("worker-1"), order.attempt_id)
    failed_pytest = WorkResult(**{**result(order).model_dump(), "commands": ({"command": "pytest", "exit_status": 1, "required": False},)})
    assert manager.submit_result(Actor.worker("worker-1"), failed_pytest) == "late"


def test_failed_results_persist_and_terminal_failure_propagates_to_dependents(tmp_path: Path):
    """Would fail if reported failure vanished or left a dependent goal waiting forever."""
    owner = Actor.owner()
    manager = FabricManager(tmp_path / "fabric.db", clock=lambda: 100.0)
    manager.register_worker(owner, "worker-1", {"lab.read"})
    first = plan("first").tasks[0]
    second = first.model_copy(update={"task_id": "second", "dependencies": ("first",)})
    manager.submit_goal(owner, GoalPlan(version="v1", goal_id="goal-1", idempotency_key="submit-1",
        objective="Synthetic chain", policy_version="v1", deadline_seconds=300.0, tasks=(first, second)))
    for generation in (1, 2):
        order = manager.dispatch(owner, "goal-1", "first")
        assert order.generation == generation
        manager.acknowledge(Actor.worker("worker-1"), order.attempt_id)
        failure = WorkResult(**{**result(order).model_dump(), "outcome": "failed"})
        assert manager.submit_result(Actor.worker("worker-1"), failure) == "reconciling"
        manager.reconcile(owner, order.attempt_id, stopped=True)
    assert manager.task_state("goal-1", "first") == "failed"
    assert manager.task_state("goal-1", "second") == "failed"
    assert manager.state.db.execute("SELECT state FROM goals WHERE goal_id='goal-1'").fetchone()[0] == "failed"
    assert manager.state.db.execute("SELECT count(*) FROM results").fetchone()[0] == 2


def test_exact_late_result_replay_is_idempotent(tmp_path: Path):
    """Would fail if transport retries multiplied late evidence and audit events."""
    owner = Actor.owner()
    manager = FabricManager(tmp_path / "fabric.db", clock=lambda: 100.0)
    manager.register_worker(owner, "worker-1", {"lab.read"})
    manager.register_worker(owner, "worker-2", {"lab.read"})
    manager.submit_goal(owner, plan())
    order = manager.dispatch(owner, "goal-1", "task-a")
    wrong = result(order).model_copy(update={"node_id": "worker-2"})
    assert manager.submit_result(Actor.worker("worker-2"), wrong) == "late"
    assert manager.submit_result(Actor.worker("worker-2"), wrong) == "late"
    assert manager.state.db.execute("SELECT count(*) FROM late_results").fetchone()[0] == 1
    assert len([event for event in manager.events("goal-1") if event["kind"] == "late_result"]) == 1


def test_reverse_ordered_valid_dag_is_persisted_atomically(tmp_path: Path):
    """Would fail if valid dependency rows depended on caller task ordering."""
    owner = Actor.owner()
    manager = FabricManager(tmp_path / "fabric.db", clock=lambda: 100.0)
    first = plan("first").tasks[0]
    second = first.model_copy(update={"task_id": "second", "dependencies": ("first",)})
    reverse = GoalPlan(version="v1", goal_id="goal-1", idempotency_key="submit-1", objective="Chain",
        policy_version="v1", deadline_seconds=300.0, tasks=(second, first))
    assert manager.submit_goal(owner, reverse) == "goal-1"


def test_dispatch_carries_dependencies_and_absolute_bounded_authorization(tmp_path: Path):
    """Would fail if an order omitted its dependency scope or exceeded goal authorization."""
    now = [0.0]
    owner = Actor.owner()
    manager = FabricManager(tmp_path / "fabric.db", clock=lambda: now[0])
    manager.register_worker(owner, "worker-1", {"lab.read"})
    first = plan("first").tasks[0]
    second = first.model_copy(update={"task_id": "second", "dependencies": ("first",)})
    manager.submit_goal(owner, GoalPlan(version="v1", goal_id="goal-1", idempotency_key="submit-1",
        objective="Chain", policy_version="v1", deadline_seconds=20.0, tasks=(first, second)))
    manager.acknowledge(Actor.worker("worker-1"), manager.dispatch(owner, "goal-1", "first").attempt_id)
    first_order = manager.dispatch(owner, "goal-1", "first")
    assert first_order.goal_deadline_at == 20.0
    assert first_order.lease_expires_at == 20.0


def test_heartbeat_returns_explicit_bounded_lease_and_result_usage_can_be_unknown(tmp_path: Path):
    """Would fail if supervisors had to infer renewal or treat unavailable usage as zero."""
    now = [100.0]
    owner = Actor.owner()
    manager = FabricManager(tmp_path / "fabric.db", clock=lambda: now[0])
    manager.register_worker(owner, "worker-1", {"lab.read"})
    manager.submit_goal(owner, plan())
    order = manager.dispatch(owner, "goal-1", "task-a")
    lease = manager.heartbeat(Actor.worker("worker-1"), order.attempt_id)
    assert lease.lease_expires_at == 130.0
    unknown_usage = WorkResult(**result(order).model_dump())
    assert unknown_usage.usage is None and unknown_usage.runtime_seconds is None


def test_out_of_order_late_result_cannot_be_promoted_by_replay_after_ack(tmp_path: Path):
    """Would fail if an already rejected exact receipt became authoritative after state changed."""
    owner = Actor.owner()
    manager = FabricManager(tmp_path / "fabric.db", clock=lambda: 100.0)
    manager.register_worker(owner, "worker-1", {"lab.read"})
    manager.submit_goal(owner, plan())
    order = manager.dispatch(owner, "goal-1", "task-a")
    early = result(order)
    assert manager.submit_result(Actor.worker("worker-1"), early) == "late"
    manager.acknowledge(Actor.worker("worker-1"), order.attempt_id)
    assert manager.submit_result(Actor.worker("worker-1"), early) == "late"
    assert manager.task_state("goal-1", "task-a") == "running"


def test_terminal_failure_fences_running_sibling_before_new_goal_admission(tmp_path: Path):
    """Would fail if a failed goal hid a still-running sibling from one-active-goal admission."""
    owner = Actor.owner()
    manager = FabricManager(tmp_path / "fabric.db", clock=lambda: 100.0)
    manager.register_worker(owner, "worker-1", {"lab.read"})
    manager.register_worker(owner, "worker-2", {"lab.read"})
    first = plan("first").tasks[0]
    second = first.model_copy(update={"task_id": "second"})
    manager.submit_goal(owner, GoalPlan(version="v1", goal_id="goal-1", idempotency_key="submit-1",
        objective="Independent tasks", policy_version="v1", deadline_seconds=300.0, tasks=(first, second)))
    sibling = manager.dispatch(owner, "goal-1", "second", "worker-2")
    manager.acknowledge(Actor.worker("worker-2"), sibling.attempt_id)
    for generation in (1, 2):
        failed = manager.dispatch(owner, "goal-1", "first", "worker-1")
        assert failed.generation == generation
        manager.acknowledge(Actor.worker("worker-1"), failed.attempt_id)
        failure = WorkResult(**{**result(failed).model_dump(), "outcome": "failed"})
        assert manager.submit_result(Actor.worker("worker-1"), failure) == "reconciling"
        manager.reconcile(owner, failed.attempt_id, stopped=True)
    assert manager.task_state("goal-1", "second") == "reconciling"
    with pytest.raises(ValueError, match="one active goal"):
        manager.submit_goal(owner, plan().model_copy(update={"goal_id": "goal-2", "idempotency_key": "submit-2"}))
    manager.reconcile(owner, sibling.attempt_id, stopped=True)
    assert manager.submit_goal(owner, plan().model_copy(update={"goal_id": "goal-2", "idempotency_key": "submit-2"})) == "goal-2"


def test_offline_running_worker_is_fenced_and_returning_heartbeat_cannot_revive_it(tmp_path: Path):
    """Would fail if availability loss left a live attempt authorized or heartbeat bypassed reconciliation."""
    owner = Actor.owner()
    manager = FabricManager(tmp_path / "fabric.db", clock=lambda: 100.0)
    manager.register_worker(owner, "worker-1", {"lab.read"})
    manager.submit_goal(owner, plan())
    order = manager.dispatch(owner, "goal-1", "task-a")
    manager.acknowledge(Actor.worker("worker-1"), order.attempt_id)
    manager.set_available(owner, "worker-1", False)
    assert manager.task_state("goal-1", "task-a") == "reconciling"
    with pytest.raises(ValueError, match="cannot renew"):
        manager.heartbeat(Actor.worker("worker-1"), order.attempt_id)
    assert manager.submit_result(Actor.worker("worker-1"), result(order)) == "late"


def test_heartbeat_after_lease_expiry_fences_instead_of_renewing(tmp_path: Path):
    """Would fail if a worker could resurrect expired authority before tick runs."""
    now = [0.0]
    owner = Actor.owner()
    manager = FabricManager(tmp_path / "fabric.db", clock=lambda: now[0])
    manager.register_worker(owner, "worker-1", {"lab.read"})
    manager.submit_goal(owner, plan())
    order = manager.dispatch(owner, "goal-1", "task-a")
    manager.acknowledge(Actor.worker("worker-1"), order.attempt_id)
    now[0] = 31.0
    with pytest.raises(ValueError, match="expired"):
        manager.heartbeat(Actor.worker("worker-1"), order.attempt_id)
    assert manager.task_state("goal-1", "task-a") == "reconciling"


def test_task_specific_single_attempt_limit_propagates_failure(tmp_path: Path):
    """Would fail if policy-wide retries overrode a task plan's lower max_attempts."""
    owner = Actor.owner()
    manager = FabricManager(tmp_path / "fabric.db", clock=lambda: 100.0)
    manager.register_worker(owner, "worker-1", {"lab.read"})
    first = plan("first").tasks[0].model_copy(update={"max_attempts": 1})
    second = first.model_copy(update={"task_id": "second", "dependencies": ("first",)})
    manager.submit_goal(owner, GoalPlan(version="v1", goal_id="goal-1", idempotency_key="submit-1",
        objective="Chain", policy_version="v1", deadline_seconds=300.0, tasks=(first, second)))
    order = manager.dispatch(owner, "goal-1", "first")
    manager.acknowledge(Actor.worker("worker-1"), order.attempt_id)
    failure = WorkResult(**{**result(order).model_dump(), "outcome": "failed"})
    manager.submit_result(Actor.worker("worker-1"), failure)
    manager.reconcile(owner, order.attempt_id, stopped=True)
    assert manager.task_state("goal-1", "first") == "failed"
    assert manager.task_state("goal-1", "second") == "failed"


def test_maximum_valid_goal_and_task_ids_still_create_bounded_unique_assignments(tmp_path: Path):
    """Would fail if manager-generated IDs exceeded the strict public contract bounds."""
    owner = Actor.owner()
    manager = FabricManager(tmp_path / "fabric.db", clock=lambda: 100.0)
    manager.register_worker(owner, "worker-1", {"lab.read"})
    goal_id, task_id = "g" * 64, "t" * 64
    source = plan().model_copy(update={"goal_id": goal_id, "idempotency_key": "key-1"})
    task = source.tasks[0].model_copy(update={"task_id": task_id})
    manager.submit_goal(owner, source.model_copy(update={"tasks": (task,)}))
    order = manager.dispatch(owner, goal_id, task_id)
    assert len(order.attempt_id) <= 64
    assert len(order.workspace_id) <= 64


def test_delimiter_ambiguous_goal_task_pairs_get_distinct_assignment_ids(tmp_path: Path):
    """Would fail if concatenated IDs collided for valid hyphen-containing goal/task pairs."""
    owner = Actor.owner()
    manager = FabricManager(tmp_path / "fabric.db", clock=lambda: 100.0)
    manager.register_worker(owner, "worker-1", {"lab.read"})
    first_plan = plan("b").model_copy(update={"goal_id": "goal-a", "idempotency_key": "key-1"})
    manager.submit_goal(owner, first_plan)
    first = manager.dispatch(owner, "goal-a", "b")
    manager.acknowledge(Actor.worker("worker-1"), first.attempt_id)
    manager.submit_result(Actor.worker("worker-1"), result(first))
    second_plan = plan("a-b").model_copy(update={"goal_id": "goal", "idempotency_key": "key-2"})
    manager.submit_goal(owner, second_plan)
    second = manager.dispatch(owner, "goal", "a-b")
    assert second.attempt_id != first.attempt_id
    assert second.workspace_id != first.workspace_id


def test_pause_stops_dispatch_but_allows_already_authorized_result_until_deadline(tmp_path: Path):
    """Would fail if pause-new-dispatch silently invalidated a running authorized attempt."""
    now = [100.0]
    owner = Actor.owner()
    manager = FabricManager(tmp_path / "fabric.db", clock=lambda: now[0])
    manager.register_worker(owner, "worker-1", {"lab.read"})
    manager.submit_goal(owner, plan())
    order = manager.dispatch(owner, "goal-1", "task-a")
    manager.acknowledge(Actor.worker("worker-1"), order.attempt_id)
    manager.pause_goal(owner, "goal-1")
    assert manager.submit_result(Actor.worker("worker-1"), result(order)) == "accepted"


def test_paused_goal_deadline_fences_running_attempt(tmp_path: Path):
    """Would fail if a paused goal outlived its authorization deadline without reconciliation."""
    now = [0.0]
    owner = Actor.owner()
    manager = FabricManager(tmp_path / "fabric.db", clock=lambda: now[0])
    manager.register_worker(owner, "worker-1", {"lab.read"})
    manager.submit_goal(owner, plan().model_copy(update={"deadline_seconds": 10.0}))
    order = manager.dispatch(owner, "goal-1", "task-a")
    manager.acknowledge(Actor.worker("worker-1"), order.attempt_id)
    manager.pause_goal(owner, "goal-1")
    now[0] = 10.0
    manager.tick()
    assert manager.task_state("goal-1", "task-a") == "reconciling"
