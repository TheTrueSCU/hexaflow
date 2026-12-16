"""Unit tests for local_async mapped execution mixin."""

from hexaflow.adapters.engines.local_async.map_runner import _MappedExecutionMixin


def test_mapped_execution_mixin_exposes_methods() -> None:
    """Verify _MappedExecutionMixin defines mapped fan-out execution methods."""
    assert hasattr(_MappedExecutionMixin, "_execute_mapped_step")
    assert hasattr(_MappedExecutionMixin, "_execute_mapped_sub_step")
    assert hasattr(_MappedExecutionMixin, "_invoke_mapped_callable")
