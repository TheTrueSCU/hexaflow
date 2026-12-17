"""Worker-pool trampolines, argument binding, and Sentry capture for local_async."""

import asyncio
import inspect
import logging
from typing import Any

from hexaflow.domain.state import StepContext
from hexaflow.utils.imports import optional_dependency

logger = logging.getLogger(__name__)


def _capture_sentry_step_exception(
    exc: Exception,
    workflow_name: str,
    stage_name: str,
    step_name: str,
    run_id: str,
    attempt: int,
    pool: str | None = None,
) -> None:
    """Push workflow step failure context to Sentry scope if sentry_sdk is active."""
    sentry_sdk = optional_dependency("sentry_sdk")
    if sentry_sdk is None:
        return

    try:
        scope_ctx = (
            sentry_sdk.new_scope() if hasattr(sentry_sdk, "new_scope") else sentry_sdk.push_scope()
        )
        with scope_ctx as scope:
            scope.set_tag("workflow_name", workflow_name)
            scope.set_tag("stage_name", stage_name)
            scope.set_tag("step_name", step_name)
            scope.set_tag("run_id", run_id)
            scope.set_extra("attempt_number", attempt)
            if pool:
                scope.set_tag("execution_pool", pool)
            sentry_sdk.capture_exception(exc)
    except Exception as sentry_exc:
        logger.debug("Failed to push Sentry failure context: %s", sentry_exc)


def _bind_step_args(action: Any, ctx: StepContext) -> tuple[tuple[Any, ...], dict[str, Any]]:
    """Bind arguments for single step invocation matching callable signature."""
    sig = inspect.signature(action)
    params = list(sig.parameters.values())

    if len(params) == 1 and (
        params[0].annotation == StepContext or params[0].name in ("ctx", "context")
    ):
        return (ctx,), {}
    if len(params) == 0:
        return (), {}

    kwargs = {p.name: ctx.inputs[p.name] for p in params if p.name in ctx.inputs}
    return (), kwargs


def _process_step_trampoline(action: Any, ctx_dict: dict[str, Any]) -> Any:
    """Invoked in child process worker for single step."""
    ctx = StepContext.model_validate(ctx_dict)
    args, kwargs = _bind_step_args(action, ctx)
    if inspect.iscoroutinefunction(action):
        return asyncio.run(action(*args, **kwargs))
    return action(*args, **kwargs)


def _thread_step_trampoline(action: Any, ctx: StepContext) -> Any:
    """Invoked in thread worker for single step."""
    args, kwargs = _bind_step_args(action, ctx)
    if inspect.iscoroutinefunction(action):
        return asyncio.run(action(*args, **kwargs))
    return action(*args, **kwargs)


def _bind_mapped_args(
    action: Any, item: Any, ctx: StepContext
) -> tuple[tuple[Any, ...], dict[str, Any]]:
    """Bind arguments for mapped step invocation matching callable signature."""
    sig = inspect.signature(action)
    params = list(sig.parameters.values())
    if not params:
        return (), {}

    first = params[0]
    if first.annotation == StepContext or first.name in ("ctx", "context"):
        if len(params) > 1:
            return (ctx, item), {}
        return (ctx,), {}

    if len(params) == 1:
        return (item,), {}

    second = params[1]
    if second.annotation == StepContext or second.name in ("ctx", "context"):
        return (item, ctx), {}

    kwargs: dict[str, Any] = {}
    for p in params[1:]:
        if p.annotation == StepContext or p.name in ("ctx", "context"):
            kwargs[p.name] = ctx
        elif p.name in ctx.inputs:
            kwargs[p.name] = ctx.inputs[p.name]
    return (item,), kwargs


def _process_mapped_trampoline(action: Any, item: Any, ctx_dict: dict[str, Any]) -> Any:
    """Invoked in child process worker for mapped sub-step."""
    ctx = StepContext.model_validate(ctx_dict)
    args, kwargs = _bind_mapped_args(action, item, ctx)
    if inspect.iscoroutinefunction(action):
        return asyncio.run(action(*args, **kwargs))
    return action(*args, **kwargs)


def _thread_mapped_trampoline(action: Any, item: Any, ctx: StepContext) -> Any:
    """Invoked in thread worker for mapped sub-step."""
    args, kwargs = _bind_mapped_args(action, item, ctx)
    if inspect.iscoroutinefunction(action):
        return asyncio.run(action(*args, **kwargs))
    return action(*args, **kwargs)
