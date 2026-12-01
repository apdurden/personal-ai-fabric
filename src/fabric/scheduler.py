"""Deterministic task manager for fake workers; no transport or task execution."""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

from .contracts import GoalPlan, LeaseStatus, WorkOrder, WorkResult
from .policy import Policy
from .state import State


@dataclass(frozen=True)
class Actor:
    role: str
    node_id: str | None = None
    @classmethod
    def owner(cls) -> "Actor":
        return cls("owner")
    @classmethod
    def worker(cls, node_id: str) -> "Actor":
        return cls("worker", node_id)


class FabricManager:
    """Authoritative simulator. Actor is explicit test context, not authentication."""
    def __init__(
        self, database: str | Path, *, clock: Callable[[], float], policy: Policy = Policy()
    ) -> None:
        self.state, self.clock, self.policy = State(database), clock, policy
        with self.state.transaction() as db:
            for r in db.execute("SELECT attempt_id,goal_id,task_id FROM attempts WHERE state IN ('dispatched','running')"):
                db.execute("UPDATE attempts SET state='reconciling' WHERE attempt_id=?", (r['attempt_id'],))
                db.execute("UPDATE tasks SET state='reconciling' WHERE goal_id=? AND task_id=?", (r['goal_id'], r['task_id']))
                self._event(db, r['goal_id'], r['attempt_id'], 'restart_reconciling', 'outstanding attempt fenced')
    @staticmethod
    def _json(value: object) -> str:
        return json.dumps(value, sort_keys=True, separators=(",", ":"))

    def _event(self, db, goal: str | None, attempt: str | None, kind: str, detail: str) -> None:
        db.execute(
            "INSERT INTO events(goal_id,attempt_id,kind,detail,at) VALUES(?,?,?,?,?)",
            (goal, attempt, kind, detail, self.clock()),
        )
    @staticmethod
    def _owner(actor: Actor) -> None:
        if actor.role != "owner":
            raise PermissionError("trusted owner operation required")
    @staticmethod
    def _worker(actor: Actor, node: str) -> None:
        if actor.role != "worker" or actor.node_id != node:
            raise PermissionError("worker identity mismatch")
    @staticmethod
    def _attempt_id(goal_id: str, task_id: str, generation: int) -> str:
        """Globally unique deterministic ID derived from the full goal/task identity."""
        identity = json.dumps(["attempt", goal_id, task_id, generation], separators=(",", ":"))
        return "attempt-" + hashlib.sha256(identity.encode()).hexdigest()[:56]

    @staticmethod
    def _workspace_id(goal_id: str, task_id: str, generation: int) -> str:
        identity = json.dumps(["workspace", goal_id, task_id, generation], separators=(",", ":"))
        return "workspace-" + hashlib.sha256(identity.encode()).hexdigest()[:54]

    def _fence_attempt(self, db, attempt, event_kind: str, detail: str) -> None:
        """Persist uncertainty before an authorization-loss response is returned."""
        if attempt["state"] not in ("dispatched", "running"):
            return
        db.execute("UPDATE attempts SET state='reconciling' WHERE attempt_id=?", (attempt["attempt_id"],))
        db.execute("UPDATE tasks SET state='reconciling' WHERE goal_id=? AND task_id=?", (attempt["goal_id"], attempt["task_id"]))
        self._event(db, attempt["goal_id"], attempt["attempt_id"], event_kind, detail)

    def register_worker(self, actor: Actor, node_id: str, capabilities: set[str]) -> None:
        self._owner(actor)
        if not capabilities:
            raise ValueError("worker needs named synthetic capabilities")
        with self.state.transaction() as db:
            existing = db.execute("SELECT 1 FROM nodes WHERE node_id=?", (node_id,)).fetchone()
            worker_count = db.execute("SELECT count(*) FROM nodes").fetchone()[0]
            if not existing and worker_count >= self.policy.max_workers:
                raise ValueError("worker limit reached")
            db.execute(
                "INSERT INTO nodes(node_id,capabilities,available,revoked,created_at) VALUES(?,?,1,0,?) "
                "ON CONFLICT(node_id) DO UPDATE SET capabilities=excluded.capabilities,available=1,revoked=0",
                (node_id, self._json(sorted(capabilities)), self.clock()),
            )
            self._event(db, None, None, "worker_registered", node_id)

    def grant_capability(self, actor: Actor, node_id: str, capability: str) -> None:
        self._owner(actor)
        with self.state.transaction() as db:
            node = db.execute("SELECT capabilities FROM nodes WHERE node_id=?", (node_id,)).fetchone()
            if not node:
                raise KeyError(node_id)
            grants = set(json.loads(node["capabilities"]))
            grants.add(capability)
            db.execute("UPDATE nodes SET capabilities=? WHERE node_id=?", (self._json(sorted(grants)), node_id))
            self._event(db, None, None, "capability_granted", f"{node_id}:{capability}")

    def set_available(self, actor: Actor, node_id: str, available: bool) -> None:
        self._owner(actor)
        with self.state.transaction() as db:
            changed = db.execute("UPDATE nodes SET available=? WHERE node_id=?", (int(available), node_id)).rowcount
            if changed != 1:
                raise KeyError(node_id)
            self._event(db, None, None, "availability", f"{node_id}:{available}")
            if not available:
                active_attempts = db.execute(
                    "SELECT * FROM attempts WHERE node_id=? AND state IN ('dispatched','running')", (node_id,)
                ).fetchall()
                for attempt in active_attempts:
                    self._fence_attempt(db, attempt, "offline_uncertain", node_id)
    def heartbeat(self, actor: Actor, attempt_id: str | None = None) -> LeaseStatus | None:
        if actor.role != "worker" or not actor.node_id:
            raise PermissionError("worker required")
        expired = False
        with self.state.transaction() as db:
            changed = db.execute("UPDATE nodes SET available=1 WHERE node_id=? AND revoked=0", (actor.node_id,)).rowcount
            if changed != 1:
                raise PermissionError("unknown or revoked worker")
            if attempt_id is None:
                return None
            attempt = db.execute("SELECT * FROM attempts WHERE attempt_id=?", (attempt_id,)).fetchone()
            if not attempt or attempt["node_id"] != actor.node_id or attempt["state"] not in ("dispatched", "running"):
                raise ValueError("attempt cannot renew authorization")
            order = WorkOrder.model_validate_json(attempt["work_order"])
            now = self.clock()
            if now >= attempt["lease_expires_at"] or now >= order.attempt_deadline_at or now >= order.goal_deadline_at:
                self._fence_attempt(db, attempt, "heartbeat_expired_uncertain", "authorization expired")
                expired = True
            else:
                renewed = min(now + order.lease_seconds, order.attempt_deadline_at, order.goal_deadline_at)
                db.execute("UPDATE attempts SET lease_expires_at=? WHERE attempt_id=?", (renewed, attempt_id))
                self._event(db, attempt["goal_id"], attempt_id, "lease_renewed", actor.node_id)
                return LeaseStatus(
                    attempt_id=attempt_id,
                    generation=attempt["generation"],
                    lease_expires_at=renewed,
                    attempt_deadline_at=order.attempt_deadline_at,
                    goal_deadline_at=order.goal_deadline_at,
                )
        if expired:
            raise ValueError("authorization expired")
        return None
    def revoke_worker(self, actor: Actor, node_id: str) -> None:
        self._owner(actor)
        with self.state.transaction() as db:
            changed = db.execute("UPDATE nodes SET revoked=1,available=0 WHERE node_id=?", (node_id,)).rowcount
            if changed != 1:
                raise KeyError(node_id)
            attempts = db.execute(
                "SELECT * FROM attempts "
                "WHERE node_id=? AND state IN ('dispatched','running')", (node_id,)
            ).fetchall()
            for attempt in attempts:
                self._fence_attempt(db, attempt, "revoked_uncertain", node_id)

    def submit_goal(self, actor: Actor, plan: GoalPlan) -> str:
        self._owner(actor)
        payload = self._json(plan.model_dump(mode="json"))
        graph = {task.task_id: set(task.dependencies) for task in plan.tasks}
        remaining = set(graph)
        while remaining:
            free = {task_id for task_id in remaining if not graph[task_id] & remaining}
            if not free:
                raise ValueError("task dependency cycle")
            remaining -= free
        with self.state.transaction() as db:
            previous = db.execute("SELECT payload,goal_id FROM goals WHERE idempotency_key=?", (plan.idempotency_key,)).fetchone()
            if previous:
                if previous["payload"] != payload:
                    raise ValueError("idempotency key payload changed")
                return previous["goal_id"]
            previous = db.execute("SELECT payload FROM goals WHERE goal_id=?", (plan.goal_id,)).fetchone()
            if previous:
                if previous["payload"] != payload:
                    raise ValueError("goal identifier payload changed")
                return plan.goal_id
            active = db.execute("""SELECT count(*) FROM goals WHERE state IN ('active','paused')
                OR goal_id IN (SELECT goal_id FROM attempts
                               WHERE state IN ('dispatched','running','reconciling'))""").fetchone()[0]
            if active:
                raise ValueError("one active goal limit")
            now = self.clock()
            db.execute("INSERT INTO goals VALUES(?,?,?,?,?,?,0)", (plan.goal_id, plan.idempotency_key, payload, "active", now, now + plan.deadline_seconds))
            for task in plan.tasks:
                db.execute("INSERT INTO tasks(goal_id,task_id,payload,state,generation) VALUES(?,?,?,?,0)",
                           (plan.goal_id, task.task_id, self._json(task.model_dump(mode="json")), "queued"))
            for task in plan.tasks:
                for dependency in task.dependencies:
                    db.execute("INSERT INTO dependencies VALUES(?,?,?)", (plan.goal_id, task.task_id, dependency))
            for category in ("planning", "task", "review", "synthesis"):
                db.execute("INSERT INTO usage_counters VALUES(?,?,0)", (plan.goal_id, category))
            self._event(db, plan.goal_id, None, "goal_submitted", "validated DAG")
        return plan.goal_id
    def _eligible(self, db, task, preferred):
        q="SELECT * FROM nodes WHERE available=1 AND revoked=0" + (' AND node_id=?' if preferred else '')
        for n in db.execute(q, (preferred,) if preferred else ()):
            if not set(task['required_capabilities']) <= set(json.loads(n['capabilities'])): continue
            if not db.execute("SELECT 1 FROM attempts WHERE node_id=? AND state IN ('dispatched','running','reconciling')",(n['node_id'],)).fetchone(): return n
        return None
    def dispatch(
        self, actor: Actor, goal_id: str, task_id: str, node_id: str | None = None
    ) -> WorkOrder | None:
        self._owner(actor)
        with self.state.transaction() as db:
            goal = db.execute("SELECT * FROM goals WHERE goal_id=?", (goal_id,)).fetchone()
            task_row = db.execute(
                "SELECT * FROM tasks WHERE goal_id=? AND task_id=?", (goal_id, task_id)
            ).fetchone()
            if not goal or not task_row:
                raise KeyError((goal_id, task_id))
            if goal["state"] != "active" or goal["paused"] or self.clock() >= goal["deadline_at"]:
                return None
            if task_row["state"] in ("succeeded", "failed", "cancelled", "budget_exhausted"):
                return None
            previous = db.execute(
                "SELECT work_order,state FROM attempts WHERE goal_id=? AND task_id=? "
                "ORDER BY generation DESC LIMIT 1", (goal_id, task_id)
            ).fetchone()
            if previous and previous["state"] in ("dispatched", "running"):
                return WorkOrder.model_validate_json(previous["work_order"])
            if previous and previous["state"] == "reconciling":
                return None
            dependencies = db.execute(
                "SELECT depends_on FROM dependencies WHERE goal_id=? AND task_id=?", (goal_id, task_id)
            ).fetchall()
            dependency_complete = all(
                db.execute("SELECT state FROM tasks WHERE goal_id=? AND task_id=?", (goal_id, row["depends_on"])).fetchone()[0] == "succeeded"
                for row in dependencies
            )
            if not dependency_complete:
                db.execute("UPDATE tasks SET state='waiting' WHERE goal_id=? AND task_id=?", (goal_id, task_id))
                return None
            task = json.loads(task_row["payload"])
            node = self._eligible(db, task, node_id)
            if not node:
                db.execute("UPDATE tasks SET state='waiting' WHERE goal_id=? AND task_id=?", (goal_id, task_id))
                return None
            used = db.execute("SELECT used FROM usage_counters WHERE goal_id=? AND category='task'", (goal_id,)).fetchone()[0]
            if used >= self.policy.task_slots:
                db.execute("UPDATE tasks SET state='budget_exhausted' WHERE goal_id=? AND task_id=?", (goal_id, task_id))
                return None
            generation = task_row["generation"] + 1
            if generation > task["max_attempts"]:
                db.execute("UPDATE tasks SET state='failed' WHERE goal_id=? AND task_id=?", (goal_id, task_id))
                return None
            attempt_id = self._attempt_id(goal_id, task_id, generation)
            workspace_id = self._workspace_id(goal_id, task_id, generation)
            issued_at = self.clock()
            attempt_deadline = min(issued_at + task["timeout_seconds"], goal["deadline_at"])
            lease_expires = min(issued_at + task["lease_seconds"], attempt_deadline)
            fields = {key: task[key] for key in ("objective", "repository_id", "base_revision", "timeout_seconds", "lease_seconds")}
            fields.update({key: tuple(task[key]) for key in ("required_capabilities", "destinations", "input_digests", "evidence_expectations")})
            fields["dependencies"] = tuple(task["dependencies"])
            order = WorkOrder(goal_id=goal_id, task_id=task_id, attempt_id=attempt_id, generation=generation,
                node_id=node["node_id"], workspace_id=workspace_id, policy_version=self.policy.version,
                issued_at=issued_at, lease_expires_at=lease_expires, attempt_deadline_at=attempt_deadline,
                goal_deadline_at=goal["deadline_at"], **fields)
            db.execute("INSERT INTO attempts VALUES(?,?,?,?,?,?,?,?,?,?,?,NULL)",
                (attempt_id, goal_id, task_id, generation, node["node_id"], workspace_id,
                 self._json(order.model_dump(mode="json")), "dispatched", issued_at, lease_expires, attempt_deadline))
            db.execute("UPDATE tasks SET state='assigned',generation=? WHERE goal_id=? AND task_id=?", (generation, goal_id, task_id))
            db.execute("UPDATE usage_counters SET used=used+1 WHERE goal_id=? AND category='task'", (goal_id,))
            self._event(db, goal_id, attempt_id, "dispatched", node["node_id"])
            return order
    def acknowledge(self, actor: Actor, attempt_id: str) -> None:
        with self.state.transaction() as db:
            attempt = db.execute("SELECT * FROM attempts WHERE attempt_id=?", (attempt_id,)).fetchone()
            if not attempt:
                raise KeyError(attempt_id)
            self._worker(actor, attempt["node_id"])
            if attempt["state"] != "dispatched" or self.clock() >= attempt["lease_expires_at"]:
                raise ValueError("attempt cannot be acknowledged")
            db.execute("UPDATE attempts SET state='running',acknowledged_at=? WHERE attempt_id=?", (self.clock(), attempt_id))
            db.execute("UPDATE tasks SET state='running' WHERE goal_id=? AND task_id=?", (attempt["goal_id"], attempt["task_id"]))
            self._event(db, attempt["goal_id"], attempt_id, "acknowledged", attempt["node_id"])
    def _late(self, db, actor: Actor, result: WorkResult, reason: str) -> str:
        payload = self._json(result.model_dump(mode="json"))
        actor_id = actor.node_id or actor.role
        inserted = db.execute(
            "INSERT OR IGNORE INTO late_results(attempt_id,payload,actor_id,reason,received_at) VALUES(?,?,?,?,?)",
            (result.attempt_id, payload, actor_id, reason, self.clock()),
        ).rowcount
        if inserted:
            self._event(db, result.goal_id, result.attempt_id, "late_result", reason)
        return "late"
    def submit_result(self, actor: Actor, result: WorkResult) -> str:
        payload = self._json(result.model_dump(mode="json"))
        with self.state.transaction() as db:
            attempt = db.execute("SELECT * FROM attempts WHERE attempt_id=?", (result.attempt_id,)).fetchone()
            if not attempt:
                return self._late(db, actor, result, "unknown attempt")
            actor_id = actor.node_id or actor.role
            prior_late = db.execute(
                'SELECT 1 FROM late_results WHERE attempt_id=? AND payload=? AND actor_id=?',
                (result.attempt_id, payload, actor_id),
            ).fetchone()
            if prior_late:
                return "late"
            if actor.role != "worker" or actor.node_id != attempt["node_id"] or result.node_id != attempt["node_id"]:
                return self._late(db, actor, result, "node mismatch")
            accepted = db.execute("SELECT payload,disposition FROM results WHERE attempt_id=?", (result.attempt_id,)).fetchone()
            if accepted:
                return accepted["disposition"] if accepted["payload"] == payload else self._late(db, actor, result, "conflicting accepted result")
            identity_fields = ("goal_id", "task_id", "generation", "node_id", "workspace_id")
            if any(getattr(result, field) != attempt[field] for field in identity_fields):
                return self._late(db, actor, result, "assignment mismatch")
            order = json.loads(attempt["work_order"])
            if result.repository_id != order["repository_id"] or result.base_revision != order["base_revision"]:
                return self._late(db, actor, result, "base mismatch")
            revoked = db.execute("SELECT revoked FROM nodes WHERE node_id=?", (attempt["node_id"],)).fetchone()["revoked"]
            goal = db.execute("SELECT state,deadline_at FROM goals WHERE goal_id=?", (attempt["goal_id"],)).fetchone()
            expired = self.clock() >= attempt["lease_expires_at"] or self.clock() >= goal["deadline_at"]
            if attempt["state"] != "running" or expired or goal["state"] not in ("active", "paused") or revoked:
                return self._late(db, actor, result, "fenced attempt")
            if result.outcome == "succeeded":
                for expected in order['evidence_expectations']:
                    matching = [command for command in result.commands if command.command == expected]
                    if len(matching) != 1 or matching[0].exit_status != 0:
                        return self._late(db, actor, result, "missing or failed required evidence")
                db.execute("INSERT INTO results VALUES(?,?,?,?)", (result.attempt_id, payload, "accepted", self.clock()))
                db.execute("UPDATE attempts SET state='succeeded' WHERE attempt_id=?", (result.attempt_id,))
                db.execute("UPDATE tasks SET state='succeeded' WHERE goal_id=? AND task_id=?", (attempt["goal_id"], attempt["task_id"]))
                self._event(db, attempt["goal_id"], result.attempt_id, "result_accepted", "succeeded")
                incomplete = db.execute("SELECT count(*) FROM tasks WHERE goal_id=? AND state!='succeeded'", (attempt["goal_id"],)).fetchone()[0]
                if incomplete == 0:
                    db.execute("UPDATE goals SET state='succeeded' WHERE goal_id=?", (attempt["goal_id"],))
                return "accepted"
            db.execute("INSERT INTO results VALUES(?,?,?,?)", (result.attempt_id, payload, "reconciling", self.clock()))
            db.execute("UPDATE attempts SET state='reconciling' WHERE attempt_id=?", (result.attempt_id,))
            db.execute("UPDATE tasks SET state='reconciling' WHERE goal_id=? AND task_id=?", (attempt["goal_id"], attempt["task_id"]))
            self._event(db, attempt["goal_id"], result.attempt_id, "reported_failure", "needs confirmed stop")
            return "reconciling"
    def reconcile(self, actor: Actor, attempt_id: str, *, stopped: bool) -> None:
        self._owner(actor)
        with self.state.transaction() as db:
            attempt = db.execute("SELECT * FROM attempts WHERE attempt_id=?", (attempt_id,)).fetchone()
            if not attempt:
                raise KeyError(attempt_id)
            if attempt["state"] != "reconciling":
                raise ValueError("attempt is not uncertain")
            if not stopped:
                self._event(db, attempt["goal_id"], attempt_id, "reconciliation_pending", "still uncertain")
                return
            db.execute("UPDATE attempts SET state='stopped' WHERE attempt_id=?", (attempt_id,))
            goal = db.execute("SELECT state FROM goals WHERE goal_id=?", (attempt["goal_id"],)).fetchone()
            if goal["state"] == "cancelled":
                next_state = "cancelled"
            elif goal["state"] == "failed" or attempt["generation"] >= json.loads(
                db.execute("SELECT payload FROM tasks WHERE goal_id=? AND task_id=?", (attempt["goal_id"], attempt["task_id"])).fetchone()["payload"]
            )["max_attempts"]:
                next_state = "failed"
            else:
                next_state = "queued"
            db.execute("UPDATE tasks SET state=? WHERE goal_id=? AND task_id=?", (next_state, attempt["goal_id"], attempt["task_id"]))
            if next_state == "failed":
                frontier = [attempt["task_id"]]
                while frontier:
                    failed = frontier.pop()
                    children = db.execute("SELECT task_id FROM dependencies WHERE goal_id=? AND depends_on=?", (attempt["goal_id"], failed)).fetchall()
                    for child in children:
                        changed = db.execute("UPDATE tasks SET state='failed' WHERE goal_id=? AND task_id=? AND state IN ('queued','waiting')", (attempt["goal_id"], child["task_id"])).rowcount
                        if changed:
                            frontier.append(child["task_id"])
                db.execute("UPDATE goals SET state='failed' WHERE goal_id=?", (attempt["goal_id"],))
                siblings = db.execute(
                    "SELECT attempt_id,task_id FROM attempts WHERE goal_id=? "
                    "AND attempt_id!=? AND state IN ('dispatched','running')",
                    (attempt["goal_id"], attempt_id),
                ).fetchall()
                for sibling in siblings:
                    sibling_attempt = db.execute("SELECT * FROM attempts WHERE attempt_id=?", (sibling["attempt_id"],)).fetchone()
                    self._fence_attempt(db, sibling_attempt, "goal_failed_uncertain", "reconciliation required")
            self._event(db, attempt["goal_id"], attempt_id, "confirmed_stopped", next_state)

    def tick(self) -> None:
        with self.state.transaction() as db:
            now = self.clock()
            expired_attempts = db.execute("SELECT * FROM attempts WHERE state IN ('dispatched','running') AND lease_expires_at <= ?", (now,)).fetchall()
            for attempt in expired_attempts:
                self._fence_attempt(db, attempt, "lease_expired_uncertain", "reconciliation required")
            for g in db.execute("SELECT goal_id FROM goals WHERE state IN ('active','paused') AND deadline_at <= ?",(now,)):
                for attempt in db.execute("SELECT attempt_id,task_id FROM attempts WHERE goal_id=? AND state IN ('dispatched','running')", (g['goal_id'],)):
                    active_attempt = db.execute("SELECT * FROM attempts WHERE attempt_id=?", (attempt['attempt_id'],)).fetchone()
                    self._fence_attempt(db, active_attempt, 'deadline_uncertain', 'reconciliation required')
                db.execute("UPDATE goals SET state='failed' WHERE goal_id=?", (g['goal_id'],))
                db.execute("UPDATE tasks SET state='failed' WHERE goal_id=? AND state IN ('queued','waiting')", (g['goal_id'],))
                self._event(db, g['goal_id'], None, 'deadline_expired', 'new dispatch stopped')

    def consume_invocation(self, actor: Actor, goal_id: str, category: str) -> None:
        self._owner(actor)
        if category not in ("planning", "review", "synthesis"):
            raise ValueError("only non-task reservations may be consumed explicitly")
        with self.state.transaction() as db:
            changed = db.execute("UPDATE usage_counters SET used=used+1 WHERE goal_id=? AND category=? AND used < ?", (goal_id, category, self.policy.slots(category))).rowcount
            if changed != 1:
                raise ValueError("reservation exhausted")
            self._event(db, goal_id, None, "invocation_consumed", category)
    def pause_goal(self, actor: Actor, goal_id: str) -> None:
        self._owner(actor)
        with self.state.transaction() as db:
            db.execute("UPDATE goals SET paused=1,state='paused' WHERE goal_id=? AND state='active'", (goal_id,))
            self._event(db, goal_id, None, "paused", "new dispatch stopped")

    def cancel_goal(self, actor: Actor, goal_id: str) -> None:
        self._owner(actor)
        with self.state.transaction() as db:
            db.execute("UPDATE goals SET state='cancelled',paused=1 WHERE goal_id=?", (goal_id,))
            db.execute("UPDATE tasks SET state='cancelled' WHERE goal_id=? AND state IN ('queued','waiting')", (goal_id,))
            active_attempts = db.execute("SELECT attempt_id,task_id FROM attempts WHERE goal_id=? AND state IN ('dispatched','running')", (goal_id,)).fetchall()
            for attempt in active_attempts:
                full_attempt = db.execute("SELECT * FROM attempts WHERE attempt_id=?", (attempt["attempt_id"],)).fetchone()
                self._fence_attempt(db, full_attempt, "cancelled_uncertain", "reconciliation required")
            self._event(db, goal_id, None, "cancelled", "active work may remain uncertain")

    def usage(self, goal_id: str) -> dict[str, int]:
        rows = self.state.db.execute("SELECT category,used FROM usage_counters WHERE goal_id=?", (goal_id,))
        return {row["category"]: row["used"] for row in rows}

    def task_state(self, goal_id: str, task_id: str) -> str:
        task = self.state.db.execute("SELECT state FROM tasks WHERE goal_id=? AND task_id=?", (goal_id, task_id)).fetchone()
        if not task:
            raise KeyError((goal_id, task_id))
        return task["state"]

    def events(self, goal_id: str):
        return list(self.state.db.execute("SELECT * FROM events WHERE goal_id=? ORDER BY id", (goal_id,)))

    def close(self) -> None:
        self.state.close()
