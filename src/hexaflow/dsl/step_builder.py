"""Internal step and stage builder helpers for the hexaflow DSL.

Notes/Architectural Intent:
    Captures step and stage decorator attributes prior to compiling immutable
    domain definitions in ``hexaflow.dsl.builder``.
"""

from typing import Any

from hexaflow.domain.models import ExecutionPool, StepDefinition, TriggerRule
from hexaflow.domain.retry import RetryPolicy


class _StepBuilder:
    """Internal helper capturing step attributes prior to definition compilation."""

    def __init__(
        self,
        name: str,
        stage_name: str,
        action: Any,
        depends_on: tuple[str, ...] = (),
        trigger_rule: TriggerRule = TriggerRule.ALL_SUCCESS,
        retry_policy: RetryPolicy | None = None,
        retries: RetryPolicy | None = None,
        compensation: Any | None = None,
        timeout_seconds: float | None = None,
        is_split: bool = False,
        is_mapped: bool = False,
        map_over: str | None = None,
        concurrency_limit: int | None = None,
        pool: ExecutionPool = ExecutionPool.ASYNC,
        side_effects: bool = False,
        dry_run: Any | None = None,
        estimated_duration_seconds: float = 1.0,
        description: str = "",
        metadata: dict[str, Any] | None = None,
    ) -> None:
        self.name = name
        self.stage_name = stage_name
        self.action = action
        self.depends_on = depends_on
        self.trigger_rule = trigger_rule
        self.retry_policy = retry_policy or retries
        self.compensation = compensation
        self.timeout_seconds = timeout_seconds
        self.is_split = is_split
        self.is_mapped = is_mapped
        self.map_over = map_over
        self.concurrency_limit = concurrency_limit
        self.pool = pool
        self.side_effects = side_effects
        self.dry_run = dry_run
        self.estimated_duration_seconds = estimated_duration_seconds
        self.description = description
        self.metadata = metadata or {}

    def to_definition(self) -> StepDefinition:
        """Compile into an immutable StepDefinition."""
        return StepDefinition(
            name=self.name,
            action=self.action,
            compensation=self.compensation,
            depends_on=self.depends_on,
            trigger_rule=self.trigger_rule,
            retry_policy=self.retry_policy,
            timeout_seconds=self.timeout_seconds,
            is_split=self.is_split,
            is_mapped=self.is_mapped,
            map_over=self.map_over,
            concurrency_limit=self.concurrency_limit,
            pool=self.pool,
            side_effects=self.side_effects,
            dry_run=self.dry_run,
            estimated_duration_seconds=self.estimated_duration_seconds,
            description=self.description,
            metadata=self.metadata,
        )


__all__ = ["_StepBuilder"]
