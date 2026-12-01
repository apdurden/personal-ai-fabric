# personal-ai-fabric

Deterministic multi-agent orchestration and safety control plane built around strict Pydantic contracts, transactional SQLite state, and capability/lease fencing.

## Problem & Motivation

Unconstrained multi-agent execution loops fail in predictable ways when real failures happen:

- **Split-brain retries after timeouts or restarts:** A coordinator assumes a timed-out worker died and dispatches a second attempt while the original worker is still running and mutating state.
- **Unverified completion claims:** A worker reports prose success without running or passing required verification commands.
- **Implicit privilege escalation:** Workers self-grant capabilities, submit results for another node's assignment, or specify arbitrary host paths in work orders and results.
- **Unbounded retry and invocation spend:** Retries, concurrent goals, and non-task LLM steps consume budgets without hard, transactional caps.

`personal-ai-fabric` isolates the core control plane as an offline, deterministic state machine (`src/fabric/`) so every safety invariant, fencing transition, and recovery path can be proven under a synthetic clock without spawning live processes or external model calls.

## Architecture

```mermaid
flowchart LR
    subgraph ControlPlane["Control Plane (src/fabric)"]
        Manager["FabricManager"]
        Manager --> Policy["Policy (Immutable Ceilings)"]
        Manager --> State["SQLite State (BEGIN IMMEDIATE + WAL)"]
        Manager --> Fencing["Lease & Reconciliation Fencing"]
    end
    Owner["Actor.owner()"] -->|"submit_goal / dispatch / pause / cancel / reconcile"| Manager
    Manager -->|"WorkOrder + bounded lease"| Worker["Actor.worker(node_id)"]
    Worker -->|"acknowledge / heartbeat (LeaseStatus)"| Manager
    Worker -->|"WorkResult + CommandEvidence"| Manager
    Fencing -->|"timeout / offline / revoke / restart / cancel"| Reconcile["state = reconciling"]
    Reconcile -->|"Owner confirms stopped=True"| Manager
```

### Module Layout

- [`src/fabric/contracts.py`](src/fabric/contracts.py): Strict, frozen Pydantic v2 contracts (`GoalPlan`, `TaskSpec`, `WorkOrder`, `LeaseStatus`, `WorkResult`, `CommandEvidence`, `UsageMetadata`).
- [`src/fabric/policy.py`](src/fabric/policy.py): Immutable `Policy` limits and segregated invocation slot budgets (`planning`, `task`, `review`, `synthesis`).
- [`src/fabric/state.py`](src/fabric/state.py): SQLite `State` wrapper (`SCHEMA_VERSION = 2`), `BEGIN IMMEDIATE` transactions, `WAL` journal mode, `synchronous=FULL`, and foreign-key enforcement.
- [`src/fabric/scheduler.py`](src/fabric/scheduler.py): `Actor` principal context and `FabricManager` DAG validation, capacity matching, lease renewal, fencing, reconciliation, and late-result accounting.
- [`src/fabric/simulation.py`](src/fabric/simulation.py): Zero-process, zero-model deterministic scenario runner exercising normal completion and restart/reconcile/retry recovery.

## Core Safety & Fencing Invariants

1. **Strict Contract & Digest Boundaries:** All contracts inherit from `Contract` (`extra="forbid"`, `strict=True`, `frozen=True`). Identifiers are bounded (`^[A-Za-z][A-Za-z0-9._:-]{0,63}$`), revisions are exact 40-hex strings, and inputs/artifacts use `sha256:` digests — worker-selected host paths and executable payloads are rejected at validation time.
2. **Explicit Owner vs. Worker Principal Separation:** `FabricManager` separates `Actor.owner()` operations (`register_worker`, `grant_capability`, `set_available`, `revoke_worker`, `submit_goal`, `dispatch`, `reconcile`, `consume_invocation`, `pause_goal`, `cancel_goal`) from `Actor.worker(node_id)` operations (`acknowledge`, `heartbeat`, `submit_result`). Worker calls with mismatched `node_id` raise `PermissionError` on `acknowledge`, raise `ValueError` on `heartbeat`, or are recorded as `late` on `submit_result`.
3. **Hard Policy Ceilings & Segregated Budgets:** `Policy` rejects instantiations exceeding approved bounds (`max_workers=2`, `max_tasks=3`, `max_attempts_per_task=2`, `max_goal_seconds=3600.0`, `max_attempt_seconds=600.0`, `max_lease_seconds=45.0`). Task dispatches spend `task_slots` (`6`), while `planning_slots` (`2`), `review_slots` (`1`), and `synthesis_slots` (`1`) are tracked separately via `consume_invocation`.
4. **Timeouts & Restarts Never Prove Stoppage:** When a manager restarts (`__init__`), a lease or goal deadline expires (`tick()` or `heartbeat()`), a node is marked offline or revoked (`set_available(..., False)` / `revoke_worker`), a goal is cancelled (`cancel_goal`), or an attempt reports `outcome="failed"`, active attempts are fenced into `reconciling` rather than immediately retried. No new attempt for that task—and no new goal under the one-active-goal rule—can proceed until the owner calls `reconcile(..., stopped=True)`.
5. **Manager-Authoritative Evidence Verification:** A `WorkResult` with `outcome="succeeded"` must supply passing `CommandEvidence` for every command listed in the manager's `evidence_expectations` (exact single match with `exit_status == 0`), even if the worker marked a command `required=False`.
6. **Pause & Idempotency Guarantees:** `pause_goal()` halts new `dispatch()` calls while allowing already-authorized `running` attempts to finish or renew leases up to their `lease_expires_at` / `goal_deadline_at`. `attempt_id` and `workspace_id` are derived deterministically via SHA-256 over `[kind, goal_id, task_id, generation]`, preventing delimiter collisions, while `results` and `late_results` preserve immutable evidence and deduplicate transport replays.

## Offline Verification

Run the Stage 1 core test suite and deterministic simulation offline with Python 3.12 and `uv`:

```bash
uv run --python 3.12 --group dev pytest -v
PYTHONPATH=src uv run --python 3.12 python -m fabric.simulation
```

On Windows PowerShell:

```powershell
uv run --python 3.12 --group dev pytest -v
$env:PYTHONPATH = "src"; uv run --python 3.12 python -m fabric.simulation
```

The simulation exits `0` and prints deterministic JSON with zero model calls and zero spawned worker processes:

```json
{"model_calls": 0, "normal": "succeeded", "recovered_generation": 2, "simulation_only": true, "worker_processes": 0}
```

## Architecture Roadmap (Stage 2 Conceptual Summary)

Beyond this Stage 1 deterministic core, the architecture extends conceptually to distributed execution by pairing `FabricManager` with OS-isolated, unprivileged worker runners behind transport-authenticated endpoints, enforcing per-workspace capability boundaries, verifying process quiescence before calling `reconcile(..., stopped=True)`, and attaching content-addressed artifact retention policies. This repository intentionally includes only the self-contained Stage 1 control plane so every state invariant can be inspected and verified locally with zero external dependencies.

## AI-Assisted Development Note

This repository was designed and iteratively verified using AI-assisted engineering workflows, with strict contract boundaries and deterministic test suites acting as the authoritative verification gate.

## Notice

**All Rights Reserved** — published strictly as an architecture and engineering showcase for portfolio review; not licensed for production or commercial use.
