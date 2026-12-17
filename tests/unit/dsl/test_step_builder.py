"""Unit tests for internal DSL step and stage builder helpers."""

from unittest.mock import MagicMock

from hexaflow.domain.models import ExecutionPool, TriggerRule
from hexaflow.dsl.builder import _StageContext
from hexaflow.dsl.step_builder import _StepBuilder


def test_step_builder_compiles_definition() -> None:
    """Verify _StepBuilder compiles attributes into an immutable StepDefinition."""
    action = MagicMock()
    builder = _StepBuilder(
        name="step_a",
        stage_name="stage_1",
        action=action,
        depends_on=("prev_step",),
        trigger_rule=TriggerRule.ALL_DONE,
        pool=ExecutionPool.THREAD,
        side_effects=True,
    )
    defn = builder.to_definition()
    assert defn.name == "step_a"
    assert defn.depends_on == ("prev_step",)
    assert defn.trigger_rule == TriggerRule.ALL_DONE
    assert defn.pool == ExecutionPool.THREAD
    assert defn.side_effects is True


def test_stage_context_decorator_and_context_manager() -> None:
    """Verify _StageContext supports decorator and context manager protocols."""
    wf = MagicMock()
    ctx = _StageContext(wf, "init")
    fn = lambda: None  # noqa: E731
    assert ctx(fn) is fn
    with ctx as entered:
        assert entered is wf
