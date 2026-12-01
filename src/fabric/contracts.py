"""Strict, versioned contracts used by the in-process simulator.

They carry identifiers and digest references only; they never carry worker-selected
host paths or executable task payloads.
"""
from __future__ import annotations

import math
import re
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

_ID = re.compile(r"^[A-Za-z][A-Za-z0-9._:-]{0,63}$")
_DIGEST = re.compile(r"^sha256:[0-9a-f]{64}$")
_REVISION = re.compile(r"^[0-9a-f]{40}$")
EvidenceText = Annotated[str, Field(min_length=1, max_length=1000)]
EvidenceExpectation = Annotated[str, Field(min_length=1, max_length=500)]


class Contract(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


def _identifier(value: str) -> str:
    if not _ID.fullmatch(value):
        raise ValueError("must be a bounded identifier")
    return value


def _digest(value: str) -> str:
    if not _DIGEST.fullmatch(value):
        raise ValueError("must be a sha256 digest reference")
    return value


class TaskSpec(Contract):
    task_id: str
    objective: str = Field(min_length=1, max_length=1000)
    repository_id: str
    base_revision: str
    required_capabilities: tuple[str, ...] = Field(max_length=16)
    destinations: tuple[str, ...] = Field(min_length=1, max_length=8)
    input_digests: tuple[str, ...] = Field(max_length=32)
    evidence_expectations: tuple[EvidenceExpectation, ...] = Field(min_length=1, max_length=16)
    dependencies: tuple[str, ...] = Field(default=(), max_length=2)
    timeout_seconds: float = Field(gt=0, le=600)
    lease_seconds: float = Field(gt=0, le=45)
    max_attempts: int = Field(ge=1, le=2)

    @field_validator("task_id", "repository_id", "required_capabilities", "destinations", "dependencies")
    @classmethod
    def identifiers(cls, value: str | tuple[str, ...]):
        return tuple(_identifier(item) for item in value) if isinstance(value, tuple) else _identifier(value)

    @field_validator("base_revision")
    @classmethod
    def revision(cls, value: str) -> str:
        if not _REVISION.fullmatch(value):
            raise ValueError("must be an exact 40-character synthetic revision")
        return value

    @field_validator("input_digests")
    @classmethod
    def digests(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        return tuple(_digest(item) for item in value)

    @field_validator("timeout_seconds", "lease_seconds")
    @classmethod
    def finite(cls, value: float) -> float:
        if not math.isfinite(value):
            raise ValueError("must be finite")
        return value

    @model_validator(mode="after")
    def consistent(self) -> "TaskSpec":
        if len(set(self.required_capabilities)) != len(self.required_capabilities):
            raise ValueError("capabilities must be unique")
        if len(set(self.dependencies)) != len(self.dependencies) or self.task_id in self.dependencies:
            raise ValueError("dependencies must be unique and exclude the task")
        if self.lease_seconds > self.timeout_seconds:
            raise ValueError("lease cannot exceed attempt timeout")
        return self


class GoalPlan(Contract):
    version: Literal["v1"]
    goal_id: str
    idempotency_key: str
    objective: str = Field(min_length=1, max_length=1000)
    policy_version: Literal["v1"]
    deadline_seconds: float = Field(gt=0, le=3600)
    tasks: tuple[TaskSpec, ...] = Field(min_length=1, max_length=3)

    @field_validator("goal_id", "idempotency_key")
    @classmethod
    def identifiers(cls, value: str) -> str:
        return _identifier(value)

    @field_validator("deadline_seconds")
    @classmethod
    def finite(cls, value: float) -> float:
        if not math.isfinite(value):
            raise ValueError("must be finite")
        return value

    @model_validator(mode="after")
    def unique_tasks(self) -> "GoalPlan":
        ids = [task.task_id for task in self.tasks]
        if len(ids) != len(set(ids)):
            raise ValueError("task identifiers must be unique")
        known = set(ids)
        if any(not set(task.dependencies) <= known for task in self.tasks):
            raise ValueError("dependencies must be within this goal")
        return self


class WorkOrder(Contract):
    version: Literal["v1"] = "v1"
    goal_id: str
    task_id: str
    attempt_id: str
    generation: int = Field(ge=1)
    node_id: str
    workspace_id: str
    policy_version: Literal["v1"]
    objective: str = Field(min_length=1, max_length=1000)
    repository_id: str
    base_revision: str
    required_capabilities: tuple[str, ...] = Field(max_length=16)
    destinations: tuple[str, ...] = Field(min_length=1, max_length=8)
    input_digests: tuple[str, ...] = Field(max_length=32)
    evidence_expectations: tuple[EvidenceExpectation, ...] = Field(min_length=1, max_length=16)
    dependencies: tuple[str, ...] = Field(max_length=2)
    timeout_seconds: float = Field(gt=0, le=600)
    lease_seconds: float = Field(gt=0, le=45)
    issued_at: float
    lease_expires_at: float
    attempt_deadline_at: float
    goal_deadline_at: float

    @field_validator("goal_id", "task_id", "attempt_id", "node_id", "workspace_id", "repository_id",
                     "required_capabilities", "destinations", "dependencies")
    @classmethod
    def identifiers(cls, value: str | tuple[str, ...]):
        return tuple(_identifier(item) for item in value) if isinstance(value, tuple) else _identifier(value)

    @field_validator("base_revision")
    @classmethod
    def revision(cls, value: str) -> str:
        if not _REVISION.fullmatch(value):
            raise ValueError("must be an exact 40-character synthetic revision")
        return value

    @field_validator("input_digests")
    @classmethod
    def digests(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        return tuple(_digest(item) for item in value)

    @field_validator("timeout_seconds", "lease_seconds", "issued_at", "lease_expires_at", "attempt_deadline_at", "goal_deadline_at")
    @classmethod
    def finite(cls, value: float) -> float:
        if not math.isfinite(value):
            raise ValueError("must be finite")
        return value

    @model_validator(mode="after")
    def consistent(self) -> "WorkOrder":
        if self.lease_seconds > self.timeout_seconds:
            raise ValueError("lease cannot exceed attempt timeout")
        if not self.issued_at < self.lease_expires_at <= self.attempt_deadline_at <= self.goal_deadline_at:
            raise ValueError("authorization timestamps must be ordered and bounded")
        if self.lease_expires_at - self.issued_at > self.lease_seconds:
            raise ValueError("lease expiry exceeds the configured lease")
        if self.attempt_deadline_at - self.issued_at > self.timeout_seconds:
            raise ValueError("attempt deadline exceeds the configured timeout")
        if self.goal_deadline_at - self.issued_at > 3600:
            raise ValueError("goal deadline exceeds approved maximum")
        return self


class CommandEvidence(Contract):
    command: str = Field(min_length=1, max_length=500)
    exit_status: int = Field(ge=0, le=255)
    required: bool


class UsageMetadata(Contract):
    """Optional observed usage; None explicitly means unavailable rather than zero."""
    model_invocations: int | None = Field(default=None, ge=0)
    input_tokens: int | None = Field(default=None, ge=0)
    output_tokens: int | None = Field(default=None, ge=0)


class LeaseStatus(Contract):
    attempt_id: str
    generation: int = Field(ge=1)
    lease_expires_at: float
    attempt_deadline_at: float
    goal_deadline_at: float

    @field_validator("attempt_id")
    @classmethod
    def attempt_identifier(cls, value: str) -> str:
        return _identifier(value)

    @field_validator("lease_expires_at", "attempt_deadline_at", "goal_deadline_at")
    @classmethod
    def finite_expiry(cls, value: float) -> float:
        if not math.isfinite(value):
            raise ValueError("must be finite")
        return value

    @model_validator(mode="after")
    def ordered_expiry(self) -> "LeaseStatus":
        if not self.lease_expires_at <= self.attempt_deadline_at <= self.goal_deadline_at:
            raise ValueError("authorization expiries must be ordered")
        return self


class WorkResult(Contract):
    version: Literal["v1"]
    goal_id: str
    task_id: str
    attempt_id: str
    generation: int = Field(ge=1)
    node_id: str
    repository_id: str
    base_revision: str
    workspace_id: str
    outcome: Literal["succeeded", "failed"]
    facts: tuple[EvidenceText, ...] = Field(max_length=32)
    hypotheses: tuple[EvidenceText, ...] = Field(max_length=32)
    blockers: tuple[EvidenceText, ...] = Field(max_length=32)
    commands: tuple[CommandEvidence, ...] = Field(max_length=32)
    artifact_digests: tuple[str, ...] = Field(max_length=32)
    patch_digest: str | None = None
    runtime_seconds: float | None = Field(default=None, ge=0, le=600)
    usage: UsageMetadata | None = None

    @field_validator("goal_id", "task_id", "attempt_id", "node_id", "repository_id", "workspace_id")
    @classmethod
    def identifiers(cls, value: str) -> str:
        return _identifier(value)

    @field_validator("base_revision")
    @classmethod
    def revision(cls, value: str) -> str:
        if not _REVISION.fullmatch(value):
            raise ValueError("must be an exact 40-character synthetic revision")
        return value

    @field_validator("artifact_digests")
    @classmethod
    def artifact_refs(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        return tuple(_digest(item) for item in value)

    @field_validator("patch_digest")
    @classmethod
    def patch_ref(cls, value: str | None) -> str | None:
        return None if value is None else _digest(value)

    @field_validator("runtime_seconds")
    @classmethod
    def finite_runtime(cls, value: float | None) -> float | None:
        if value is not None and not math.isfinite(value):
            raise ValueError("must be finite")
        return value

    @model_validator(mode="after")
    def evidence_for_success(self) -> "WorkResult":
        if self.outcome == "succeeded":
            if not self.commands:
                raise ValueError("successful result needs command evidence")
            if any(command.required and command.exit_status != 0 for command in self.commands):
                raise ValueError("required commands must pass")
        return self
