"""Dynamic mapped step fan-out execution mixin for AsyncioWorkflowEngine."""

import asyncio
import inspect
import os
import traceback
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from hexaflow.adapters.engines.local_async.trampolines import (
    _bind_mapped_args,
    _capture_sentry_step_exception,
    _process_mapped_trampoline,
    _thread_mapped_trampoline,
)
from hexaflow.domain.exceptions import DryRunUnsafeStepError, WorkflowSuspended
from hexaflow.domain.models import ExecutionPool, StageDefinition, StepDefinition
from hexaflow.domain.state import (
    CheckpointRecord,
    StepContext,
    StepStatus,
    WorkflowExecutionState,
)

if TYPE_CHECKING:
    import concurrent.futures
    from collections.abc import Awaitable, Callable

    from hexaflow.ports.storage import WorkflowStateStorePort


class _MappedExecutionMixin:
    """Mixin implementing dynamic mapped fan-out step execution."""

    if TYPE_CHECKING:
        _store: WorkflowStateStorePort
        _max_process_workers: int | None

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
        """Execute a dynamically mapped step fanning out across a runtime iterable.

        Args:
            state: Active mutable workflow execution state.
            stage: StageDefinition containing the step.
            step: StepDefinition marked with is_mapped=True.
            cached_outputs: Current map of evaluated step outputs.
            initial_inputs: Root inputs passed to workflow execution.
            step_inputs: Resolved inputs for this step including upstream dependencies.
            dry_run: When True, simulates workflow execution.
            allow_unsafe: When True in dry_run mode, executes side-effecting steps without mocks.
            fault_injection: Optional mapping of step names to simulated Exceptions.

        Returns:
            Ordered list of outputs from all executed mapped sub-steps.

        Raises:
            WorkflowSuspended: If the collection cannot be resolved or is not iterable.

        Notes/Architectural Intent:
            Evaluates the collection at runtime without upfront DAG size constraints.
            Persists individual sub-step checkpoints and skips already-completed sub-steps
            during resumption.
        """
        map_key = step.map_over or ""
        collection = step_inputs.get(map_key)
        if collection is None and map_key in initial_inputs:
            collection = initial_inputs[map_key]
        if collection is None and map_key in cached_outputs:
            collection = cached_outputs[map_key]

        if collection is None:
            raise WorkflowSuspended(
                run_id=state.run_id,
                failed_step=step.name,
                reason=f"Mapped step '{step.name}' target '{map_key}' not found in inputs or parent outputs.",
            )

        if not hasattr(collection, "__iter__"):
            raise WorkflowSuspended(
                run_id=state.run_id,
                failed_step=step.name,
                reason=f"Mapped step '{step.name}' target '{map_key}' is not iterable (got {type(collection).__name__}).",
            )

        items = list(collection.values() if isinstance(collection, dict) else collection)
        start_time = datetime.now(UTC)

        if not items:
            chk = CheckpointRecord(
                run_id=state.run_id,
                stage_name=stage.name,
                step_name=step.name,
                status=StepStatus.COMPLETED,
                attempt_number=1,
                input_payload=step_inputs,
                output_payload=[],
                started_at=start_time,
                completed_at=start_time,
                duration_seconds=0.0,
            )
            self._store.save_checkpoint(chk)
            state.step_checkpoints[step.name] = chk
            return []

        limit = step.concurrency_limit
        if limit is None and step.pool == ExecutionPool.PROCESS:
            limit = self._max_process_workers or (
                getattr(os, "process_cpu_count", os.cpu_count)() or 1
            )

        sem = asyncio.Semaphore(limit) if limit and limit > 0 else None

        async def _run_item(idx: int, item_val: Any) -> Any:
            if sem:
                async with sem:
                    return await self._execute_mapped_sub_step(
                        state=state,
                        stage=stage,
                        step=step,
                        step_inputs=step_inputs,
                        idx=idx,
                        item=item_val,
                        dry_run=dry_run,
                        allow_unsafe=allow_unsafe,
                        fault_injection=fault_injection,
                    )
            return await self._execute_mapped_sub_step(
                state=state,
                stage=stage,
                step=step,
                step_inputs=step_inputs,
                idx=idx,
                item=item_val,
                dry_run=dry_run,
                allow_unsafe=allow_unsafe,
                fault_injection=fault_injection,
            )

        tasks = [_run_item(i, val) for i, val in enumerate(items)]
        results = await asyncio.gather(*tasks)

        end_time = datetime.now(UTC)
        chk = CheckpointRecord(
            run_id=state.run_id,
            stage_name=stage.name,
            step_name=step.name,
            status=StepStatus.COMPLETED,
            attempt_number=1,
            input_payload=step_inputs,
            output_payload=list(results),
            started_at=start_time,
            completed_at=end_time,
            duration_seconds=(end_time - start_time).total_seconds(),
        )
        self._store.save_checkpoint(chk)
        state.step_checkpoints[step.name] = chk
        return list(results)

    async def _invoke_mapped_sub_step(
        self,
        step: StepDefinition,
        item: Any,
        ctx: StepContext,
        dry_run: bool = False,
        allow_unsafe: bool = False,
        fault_injection: dict[str, Exception] | None = None,
    ) -> Any:
        """Execute or simulate mapped sub-step action."""

        async def _target_mapped_action(c: StepContext) -> Any:
            faults = fault_injection or {}
            if c.step_name in faults:
                raise faults[c.step_name]
            if step.name in faults:
                raise faults[step.name]

            effective_item = c.inputs.get("item", item)

            if not dry_run:
                return await self._invoke_mapped_callable(
                    step.action, effective_item, c, pool=step.pool
                )

            if step.side_effects and not allow_unsafe:
                if step.dry_run is None:
                    raise DryRunUnsafeStepError(
                        f"Mapped step '{step.name}' has side effects (side_effects=True) "
                        "and cannot be executed during dry-run simulation without "
                        "a mock fallback (dry_run=...) or allow_unsafe=True."
                    )
                if callable(step.dry_run):
                    return await self._invoke_mapped_callable(
                        step.dry_run, effective_item, c, pool=ExecutionPool.ASYNC
                    )
                return step.dry_run

            if step.dry_run is not None:
                if callable(step.dry_run):
                    return await self._invoke_mapped_callable(
                        step.dry_run, effective_item, c, pool=ExecutionPool.ASYNC
                    )
                return step.dry_run

            return await self._invoke_mapped_callable(
                step.action, effective_item, c, pool=step.pool
            )

        dispatch_coro = self._execute_with_middleware(ctx, _target_mapped_action)
        if step.timeout_seconds:
            return await asyncio.wait_for(dispatch_coro, timeout=step.timeout_seconds)
        return await dispatch_coro

    async def _execute_mapped_sub_step(
        self,
        state: WorkflowExecutionState,
        stage: StageDefinition,
        step: StepDefinition,
        step_inputs: dict[str, Any],
        idx: int,
        item: Any,
        dry_run: bool = False,
        allow_unsafe: bool = False,
        fault_injection: dict[str, Exception] | None = None,
    ) -> Any:
        """Execute an individual sub-step of a mapped fan-out with retries and checkpoints.

        Args:
            state: Active workflow execution state.
            stage: StageDefinition milestone.
            step: Parent StepDefinition metadata.
            step_inputs: Shared inputs dictionary.
            idx: Index of this item in the mapped collection.
            item: The runtime value being processed.
            dry_run: When True, simulates sub-step execution.
            allow_unsafe: When True in dry_run mode, executes side-effecting steps without mocks.
            fault_injection: Optional mapping of step names to simulated Exceptions.

        Returns:
            The output of the sub-step execution.

        Raises:
            WorkflowSuspended: If the sub-step fails permanently.

        Notes/Architectural Intent:
            Maintains per-item checkpoint isolation, allowing granular retry policies
            and partial resumption of failed items without repeating successful items.
        """
        sub_step_name = f"{step.name}[{idx}]"

        existing_chk = self._store.get_checkpoint(state.run_id, sub_step_name)
        if existing_chk and existing_chk.status in (
            StepStatus.COMPLETED,
            StepStatus.SKIPPED,
        ):
            return existing_chk.output_payload

        sub_inputs = dict(step_inputs)
        sub_inputs["item"] = item
        sub_inputs["index"] = idx

        attempt = 1
        policy = step.retry_policy
        start_time = datetime.now(UTC)

        while True:
            ctx = StepContext(
                run_id=state.run_id,
                stage_name=stage.name,
                step_name=sub_step_name,
                attempt_number=attempt,
                inputs=sub_inputs,
                metadata={
                    "dry_run": dry_run,
                    "mapped_index": idx,
                    "parent_step": step.name,
                },
            )

            try:
                res = await self._invoke_mapped_sub_step(
                    step=step,
                    item=item,
                    ctx=ctx,
                    dry_run=dry_run,
                    allow_unsafe=allow_unsafe,
                    fault_injection=fault_injection,
                )

                end_time = datetime.now(UTC)
                chk = CheckpointRecord(
                    run_id=state.run_id,
                    stage_name=stage.name,
                    step_name=sub_step_name,
                    status=StepStatus.COMPLETED,
                    attempt_number=attempt,
                    input_payload={"item": item, "index": idx},
                    output_payload=res,
                    started_at=start_time,
                    completed_at=end_time,
                    duration_seconds=(end_time - start_time).total_seconds(),
                )
                self._store.save_checkpoint(chk)
                state.step_checkpoints[sub_step_name] = chk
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
                    step_name=sub_step_name,
                    status=StepStatus.FAILED,
                    attempt_number=attempt,
                    input_payload={"item": item, "index": idx},
                    error_traceback=tb_str,
                    started_at=start_time,
                    completed_at=end_time,
                    duration_seconds=(end_time - start_time).total_seconds(),
                )
                self._store.save_checkpoint(chk)
                state.step_checkpoints[sub_step_name] = chk
                _capture_sentry_step_exception(
                    exc=exc,
                    workflow_name=state.workflow_name,
                    stage_name=stage.name,
                    step_name=sub_step_name,
                    run_id=state.run_id,
                    attempt=attempt,
                    pool=step.pool.value if hasattr(step.pool, "value") else str(step.pool),
                )

                raise WorkflowSuspended(
                    run_id=state.run_id,
                    failed_step=sub_step_name,
                    reason=f"{type(exc).__name__}: {exc}",
                ) from exc

    async def _invoke_mapped_callable(
        self,
        action: Any,
        item: Any,
        ctx: StepContext,
        pool: ExecutionPool = ExecutionPool.ASYNC,
    ) -> Any:
        """Invoke a mapped action callable matching its signature and execution pool strategy.

        Args:
            action: Forward callable or coroutine.
            item: Current mapped value.
            ctx: StepContext for this sub-step.
            pool: Execution strategy (ASYNC, THREAD, PROCESS).

        Returns:
            Result returned by the action callable.

        Notes/Architectural Intent:
            Introspects callable parameter names and annotations to bind item, ctx,
            or keyword arguments cleanly without forcing rigid user signatures.
            Offloads execution to ProcessPoolExecutor or ThreadPoolExecutor when
            requested by step pool policy.
        """
        if pool == ExecutionPool.PROCESS:
            loop = asyncio.get_running_loop()
            ctx_dict = ctx.model_dump()
            return await loop.run_in_executor(
                self._get_process_pool(),
                _process_mapped_trampoline,
                action,
                item,
                ctx_dict,
            )
        if pool == ExecutionPool.THREAD:
            loop = asyncio.get_running_loop()
            return await loop.run_in_executor(
                self._get_thread_pool(),
                _thread_mapped_trampoline,
                action,
                item,
                ctx,
            )

        args, kwargs = _bind_mapped_args(action, item, ctx)
        if inspect.iscoroutinefunction(action):
            return await action(*args, **kwargs)
        return action(*args, **kwargs)
