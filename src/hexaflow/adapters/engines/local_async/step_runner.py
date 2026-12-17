"""Stage and single-step execution mixin for AsyncioWorkflowEngine."""

import asyncio
import inspect
import traceback
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Protocol, cast

from hexaflow.adapters.engines.local_async.trampolines import (
    _bind_step_args,
    _capture_sentry_step_exception,
    _process_step_trampoline,
    _thread_step_trampoline,
)
from hexaflow.domain.exceptions import DryRunUnsafeStepError, WorkflowSuspended
from hexaflow.domain.models import (
    ExecutionPool,
    StageDefinition,
    StageExecutionMode,
    StepDefinition,
    WorkflowDefinition,
    evaluate_trigger_rule,
)
from hexaflow.domain.state import (
    CheckpointRecord,
    StepContext,
    StepStatus,
    WorkflowExecutionState,
    WorkflowStatus,
)

if TYPE_CHECKING:
    import concurrent.futures
    from collections.abc import Awaitable, Callable

    from hexaflow.ports.storage import WorkflowStateStorePort


class _MappedStepRunnerProtocol(Protocol):
    """Typed protocol for delegating mapped step execution to _MappedExecutionMixin."""

    async def _execute_mapped_step(
        self,
        state: WorkflowExecutionState,
        stage: StageDefinition,
        step: StepDefinition,
        cached_outputs: dict[str, Any],
        initial_inputs: dict[str, Any],
        step_inputs: dict[str, Any],
        dry_run: bool = False,
        allow_unsafe: bool = False,
        fault_injection: dict[str, Exception] | None = None,
    ) -> list[Any]:
        raise NotImplementedError


class _StepExecutionMixin:
    """Mixin implementing workflow, stage, and single-step execution loops."""

    if TYPE_CHECKING:
        _store: WorkflowStateStorePort

        async def _execute_with_middleware(
            self,
            ctx: StepContext,
            target_action: Callable[[StepContext], Awaitable[Any]],
        ) -> Any:
            raise NotImplementedError

        def _get_process_pool(self) -> concurrent.futures.ProcessPoolExecutor:
            raise NotImplementedError

        def _get_thread_pool(self) -> concurrent.futures.ThreadPoolExecutor:
            raise NotImplementedError

    async def _execute_workflow(
        self,
        state: WorkflowExecutionState,
        workflow: WorkflowDefinition,
        inputs: dict[str, Any],
        skipped_steps: set[str] | None = None,
        dry_run: bool = False,
        allow_unsafe: bool = False,
        fault_injection: dict[str, Exception] | None = None,
    ) -> WorkflowExecutionState:
        """Internal execution loop advancing stages and evaluating DAG dependencies."""
        cached_outputs: dict[str, Any] = {}
        active_skips = set(skipped_steps or ())
        faults = fault_injection or {}

        existing_checkpoints = self._store.get_checkpoints(state.run_id)
        for chk in existing_checkpoints:
            state.step_checkpoints[chk.step_name] = chk
            if chk.status == StepStatus.COMPLETED:
                cached_outputs[chk.step_name] = chk.output_payload
            elif chk.status == StepStatus.SKIPPED:
                cached_outputs[chk.step_name] = None

        for stage in workflow.stages:
            state.current_stage = stage.name
            self._store.save_run(state)

            try:
                await self._execute_stage(
                    state=state,
                    stage=stage,
                    workflow=workflow,
                    cached_outputs=cached_outputs,
                    initial_inputs=inputs,
                    skipped_steps=active_skips,
                    dry_run=dry_run,
                    allow_unsafe=allow_unsafe,
                    fault_injection=faults,
                )
            except WorkflowSuspended as suspended_err:
                state.status = WorkflowStatus.SUSPENDED
                state.error_summary = str(suspended_err)
                self._store.save_run(state)
                return state

        state.status = WorkflowStatus.COMPLETED
        state.finished_at = datetime.now(UTC)
        self._store.save_run(state)
        return state

    async def _execute_stage(
        self,
        state: WorkflowExecutionState,
        stage: StageDefinition,
        workflow: WorkflowDefinition,
        cached_outputs: dict[str, Any],
        initial_inputs: dict[str, Any],
        skipped_steps: set[str],
        dry_run: bool = False,
        allow_unsafe: bool = False,
        fault_injection: dict[str, Exception] | None = None,
    ) -> None:
        """Execute all steps within a single stage according to its execution mode."""
        faults = fault_injection or {}
        if stage.execution_mode == StageExecutionMode.SEQUENTIAL:
            for step in stage.steps:
                res = await self._execute_step(
                    state=state,
                    stage=stage,
                    step=step,
                    cached_outputs=cached_outputs,
                    initial_inputs=initial_inputs,
                    skipped_steps=skipped_steps,
                    dry_run=dry_run,
                    allow_unsafe=allow_unsafe,
                    fault_injection=faults,
                )
                cached_outputs[step.name] = res
        else:

            async def _run_wrapped(step_def: StepDefinition) -> tuple[bool, Any]:
                try:
                    val = await self._execute_step(
                        state=state,
                        stage=stage,
                        step=step_def,
                        cached_outputs=cached_outputs,
                        initial_inputs=initial_inputs,
                        skipped_steps=skipped_steps,
                        dry_run=dry_run,
                        allow_unsafe=allow_unsafe,
                        fault_injection=faults,
                    )
                    return True, val
                except Exception as exc:
                    return False, exc

            tasks = [_run_wrapped(step) for step in stage.steps]
            results = await asyncio.gather(*tasks)
            first_err: Exception | None = None
            for step, (ok, res) in zip(stage.steps, results, strict=True):
                if not ok:
                    if first_err is None:
                        first_err = res
                else:
                    cached_outputs[step.name] = res
            if first_err is not None:
                raise first_err

    async def _invoke_step_action(
        self,
        step: StepDefinition,
        ctx: StepContext,
        dry_run: bool = False,
        allow_unsafe: bool = False,
        fault_injection: dict[str, Exception] | None = None,
    ) -> Any:
        async def _target_action(c: StepContext) -> Any:
            faults = fault_injection or {}
            if step.name in faults:
                raise faults[step.name]

            if not dry_run:
                return await self._invoke_callable(step.action, c, pool=step.pool)

            if step.side_effects and not allow_unsafe:
                if step.dry_run is None:
                    raise DryRunUnsafeStepError(
                        f"Step '{step.name}' has side effects (side_effects=True) "
                        "and cannot be executed during dry-run simulation without "
                        "a mock fallback (dry_run=...) or allow_unsafe=True."
                    )
                if callable(step.dry_run):
                    return await self._invoke_callable(step.dry_run, c, pool=ExecutionPool.ASYNC)
                return step.dry_run

            if step.dry_run is not None:
                if callable(step.dry_run):
                    return await self._invoke_callable(step.dry_run, c, pool=ExecutionPool.ASYNC)
                return step.dry_run

            return await self._invoke_callable(step.action, c, pool=step.pool)

        dispatch_coro = self._execute_with_middleware(ctx, _target_action)
        if step.timeout_seconds:
            return await asyncio.wait_for(dispatch_coro, timeout=step.timeout_seconds)
        return await dispatch_coro

    async def _execute_step(
        self,
        state: WorkflowExecutionState,
        stage: StageDefinition,
        step: StepDefinition,
        cached_outputs: dict[str, Any],
        initial_inputs: dict[str, Any],
        skipped_steps: set[str],
        dry_run: bool = False,
        allow_unsafe: bool = False,
        fault_injection: dict[str, Exception] | None = None,
    ) -> Any:
        """Execute an individual step with checkpoint caching, barrier check, and retries."""
        existing_chk = self._store.get_checkpoint(state.run_id, step.name)
        if existing_chk and existing_chk.status in (
            StepStatus.COMPLETED,
            StepStatus.SKIPPED,
        ):
            return existing_chk.output_payload

        if step.name in skipped_steps:
            start_time = datetime.now(UTC)
            chk = CheckpointRecord(
                run_id=state.run_id,
                stage_name=stage.name,
                step_name=step.name,
                status=StepStatus.SKIPPED,
                attempt_number=1,
                input_payload=initial_inputs,
                output_payload=None,
                started_at=start_time,
                completed_at=start_time,
                duration_seconds=0.0,
            )
            self._store.save_checkpoint(chk)
            state.step_checkpoints[step.name] = chk
            return None

        parent_statuses: list[StepStatus] = []
        for dep in step.depends_on:
            dep_chk = state.step_checkpoints.get(dep) or self._store.get_checkpoint(
                state.run_id, dep
            )
            if not dep_chk:
                raise WorkflowSuspended(
                    run_id=state.run_id,
                    failed_step=step.name,
                    reason=f"Join barrier unsatisfied: parent step '{dep}' not completed or evaluated.",
                )
            parent_statuses.append(dep_chk.status)

        if not evaluate_trigger_rule(step.trigger_rule, parent_statuses):
            start_time = datetime.now(UTC)
            chk = CheckpointRecord(
                run_id=state.run_id,
                stage_name=stage.name,
                step_name=step.name,
                status=StepStatus.SKIPPED,
                attempt_number=1,
                input_payload=initial_inputs,
                output_payload=None,
                started_at=start_time,
                completed_at=start_time,
                duration_seconds=0.0,
            )
            self._store.save_checkpoint(chk)
            state.step_checkpoints[step.name] = chk
            return None

        step_inputs: dict[str, Any] = dict(initial_inputs)
        for dep in step.depends_on:
            step_inputs[dep] = cached_outputs.get(dep)

        if step.is_mapped:
            mapped_runner = cast("_MappedStepRunnerProtocol", self)
            return await mapped_runner._execute_mapped_step(
                state=state,
                stage=stage,
                step=step,
                cached_outputs=cached_outputs,
                initial_inputs=initial_inputs,
                step_inputs=step_inputs,
                dry_run=dry_run,
                allow_unsafe=allow_unsafe,
                fault_injection=fault_injection,
            )

        attempt = 1
        policy = step.retry_policy
        start_time = datetime.now(UTC)

        while True:
            ctx = StepContext(
                run_id=state.run_id,
                stage_name=stage.name,
                step_name=step.name,
                attempt_number=attempt,
                inputs=step_inputs,
                metadata={"dry_run": dry_run},
            )

            try:
                res = await self._invoke_step_action(
                    step=step,
                    ctx=ctx,
                    dry_run=dry_run,
                    allow_unsafe=allow_unsafe,
                    fault_injection=fault_injection,
                )

                end_time = datetime.now(UTC)
                chk = CheckpointRecord(
                    run_id=state.run_id,
                    stage_name=stage.name,
                    step_name=step.name,
                    status=StepStatus.COMPLETED,
                    attempt_number=attempt,
                    input_payload=step_inputs,
                    output_payload=res,
                    started_at=start_time,
                    completed_at=end_time,
                    duration_seconds=(end_time - start_time).total_seconds(),
                )
                self._store.save_checkpoint(chk)
                state.step_checkpoints[step.name] = chk
                return res

            except Exception as exc:
                if policy and policy.should_retry(attempt, exc):
                    delay = policy.calculate_delay(attempt)
                    await asyncio.sleep(delay)
                    attempt += 1
                    continue

                end_time = datetime.now(UTC)
                tb_str = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
                chk = CheckpointRecord(
                    run_id=state.run_id,
                    stage_name=stage.name,
                    step_name=step.name,
                    status=StepStatus.FAILED,
                    attempt_number=attempt,
                    input_payload=step_inputs,
                    error_traceback=tb_str,
                    started_at=start_time,
                    completed_at=end_time,
                    duration_seconds=(end_time - start_time).total_seconds(),
                )
                self._store.save_checkpoint(chk)
                state.step_checkpoints[step.name] = chk
                _capture_sentry_step_exception(
                    exc=exc,
                    workflow_name=state.workflow_name,
                    stage_name=stage.name,
                    step_name=step.name,
                    run_id=state.run_id,
                    attempt=attempt,
                    pool=step.pool.value if hasattr(step.pool, "value") else str(step.pool),
                )

                raise WorkflowSuspended(
                    run_id=state.run_id,
                    failed_step=step.name,
                    reason=f"{type(exc).__name__}: {exc}",
                ) from exc

    async def _invoke_callable(
        self,
        action: Any,
        ctx: StepContext,
        pool: ExecutionPool = ExecutionPool.ASYNC,
    ) -> Any:
        """Invoke action callable according to its execution pool strategy."""
        if pool == ExecutionPool.PROCESS:
            loop = asyncio.get_running_loop()
            ctx_dict = ctx.model_dump()
            return await loop.run_in_executor(
                self._get_process_pool(),
                _process_step_trampoline,
                action,
                ctx_dict,
            )
        if pool == ExecutionPool.THREAD:
            loop = asyncio.get_running_loop()
            return await loop.run_in_executor(
                self._get_thread_pool(),
                _thread_step_trampoline,
                action,
                ctx,
            )

        args, kwargs = _bind_step_args(action, ctx)
        if inspect.iscoroutinefunction(action):
            return await action(*args, **kwargs)
        return action(*args, **kwargs)
