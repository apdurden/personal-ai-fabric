"""Immutable limits for the synthetic Stage 1 protocol."""
from dataclasses import dataclass


@dataclass(frozen=True)
class Policy:
    version: str = "v1"
    max_workers: int = 2
    max_tasks: int = 3
    max_attempts_per_task: int = 2
    max_goal_seconds: float = 3600.0
    max_attempt_seconds: float = 600.0
    max_lease_seconds: float = 45.0
    planning_slots: int = 2
    task_slots: int = 6
    review_slots: int = 1
    synthesis_slots: int = 1

    def __post_init__(self) -> None:
        approved = {"max_workers": 2, "max_tasks": 3, "max_attempts_per_task": 2,
                    "max_goal_seconds": 3600.0, "max_attempt_seconds": 600.0,
                    "max_lease_seconds": 45.0, "planning_slots": 2, "task_slots": 6,
                    "review_slots": 1, "synthesis_slots": 1}
        for field in ("max_workers", "max_tasks", "max_attempts_per_task", "max_goal_seconds",
                      "max_attempt_seconds", "max_lease_seconds", "planning_slots", "task_slots",
                      "review_slots", "synthesis_slots"):
            if getattr(self, field) > approved[field]:
                raise ValueError(f"{field} cannot raise approved maximum")

    def slots(self, category: str) -> int:
        return {"planning": self.planning_slots, "task": self.task_slots,
                "review": self.review_slots, "synthesis": self.synthesis_slots}[category]
