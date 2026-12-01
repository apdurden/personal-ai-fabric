# AGENTS.md

Repository rules for working in `personal-ai-fabric` (Stage 1 deterministic control-plane core).

## Core Invariants

1. **Strict Versioned Contracts (`src/fabric/contracts.py`):** Keep all schemas strict (`extra="forbid"`, `strict=True`, `frozen=True`), finite-checked, and digest/identifier-only. Never accept worker-selected host paths or executable payloads.
2. **Immutable Policy Ceilings (`src/fabric/policy.py`):** Do not raise or bypass approved `Policy` maxima or merge segregated `usage_counters` categories (`planning`, `task`, `review`, `synthesis`).
3. **Transactional SQLite State (`src/fabric/state.py`):** Perform all state mutations inside `State.transaction()` (`BEGIN IMMEDIATE`), preserve `SCHEMA_VERSION` enforcement, and keep foreign keys enabled.
4. **Explicit Principal Separation (`src/fabric/scheduler.py`):** Enforce `Actor.owner()` vs. `Actor.worker(node_id)` at every boundary. Never allow worker actors to register nodes, alter capability grants, dispatch tasks, or confirm stops.
5. **Never Weaken Fencing Semantics:** Timeouts, restarts, offline nodes, revocations, cancellations, and reported failures must fence active attempts into `reconciling`. Never allow retries or new goals while an uncertain attempt remains unreconciled.

## Verification

Every change must pass both checks cleanly on Python 3.12:

```bash
uv run --python 3.12 --group dev pytest -v
PYTHONPATH=src uv run --python 3.12 python -m fabric.simulation
```
