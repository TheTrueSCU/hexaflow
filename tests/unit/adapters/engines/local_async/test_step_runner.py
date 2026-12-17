"""Unit tests for local_async step execution mixin."""

from hexaflow.adapters.engines.local_async.step_runner import _StepExecutionMixin


def test_step_execution_mixin_exposes_methods() -> None:
    """Verify _StepExecutionMixin defines core step execution methods."""
    assert hasattr(_StepExecutionMixin, "_execute_workflow")
    assert hasattr(_StepExecutionMixin, "_execute_stage")
    assert hasattr(_StepExecutionMixin, "_execute_step")
    assert hasattr(_StepExecutionMixin, "_invoke_callable")
