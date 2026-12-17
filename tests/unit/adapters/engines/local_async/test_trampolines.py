"""Unit tests for local_async worker-pool trampolines and argument binding."""

from hexaflow.adapters.engines.local_async.trampolines import (
    _bind_mapped_args,
    _bind_step_args,
    _thread_mapped_trampoline,
    _thread_step_trampoline,
)
from hexaflow.domain.state import StepContext


def test_bind_and_trampoline_helpers() -> None:
    """Verify step and mapped argument binding and thread trampolines."""
    ctx = StepContext(
        run_id="r1",
        stage_name="s1",
        step_name="st1",
        inputs={"x": 7},
    )

    def step_fn(x: int) -> int:
        return x + 1

    args, kwargs = _bind_step_args(step_fn, ctx)
    assert args == ()
    assert kwargs == {"x": 7}
    assert _thread_step_trampoline(step_fn, ctx) == 8

    def mapped_fn(item: int, x: int) -> int:
        return item * x

    m_args, m_kwargs = _bind_mapped_args(mapped_fn, 3, ctx)
    assert m_args == (3,)
    assert m_kwargs == {"x": 7}
    assert _thread_mapped_trampoline(mapped_fn, 3, ctx) == 21
