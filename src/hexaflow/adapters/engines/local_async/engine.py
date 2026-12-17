"""Localhost asynchronous workflow execution engine.

Notes/Architectural Intent:
    Implements WorkflowEnginePort using standard asyncio primitives. Coordinates
    stage-by-stage and step-by-step DAG execution, evaluates join barriers, invokes
    transient retry backoffs, writes durable checkpoints, and suspends execution cleanly
    upon permanent failure without corrupting state.
"""

import asyncio
import concurrent.futures
import copy
import inspect
import multiprocessing
from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime
from types import TracebackType
from typing import Any
from uuid import uuid4

from hexaflow.adapters.engines.local_async.map_runner import _MappedExecutionMixin
from hexaflow.adapters.engines.local_async.step_runner import _StepExecutionMixin
from hexaflow.adapters.storage.in_memory import InMemoryStateStore
from hexaflow.domain.exceptions import (
    StepNotFoundError,
    WorkflowAborted,
    WorkflowError,
    WorkflowSuspended,
)
from hexaflow.domain.graph import WorkflowGraph
from hexaflow.domain.models import WorkflowDefinition
from hexaflow.domain.state import (
    StepContext,
    StepStatus,
    WorkflowExecutionState,
    WorkflowStatus,
)
from hexaflow.ports.engine import WorkflowEnginePort
from hexaflow.ports.middleware import StepMiddlewarePort
from hexaflow.ports.storage import WorkflowStateStorePort


class AsyncioWorkflowEngine(_StepExecutionMixin, _MappedExecutionMixin, WorkflowEnginePort):
    """Localhost asyncio workflow execution engine supporting splits, joins, and resumption.

    Notes/Architectural Intent:
        Default workflow executor for localhost and embedded environments. Evaluates
        topological frontiers, enforces split/join barriers, and checks state store
        before executing steps to ensure completed steps are skipped during resumption.
        Supports cooperative ASYNC, multi-threaded THREAD, and multi-process PROCESS
        execution strategies.
    """

    def __init__(
        self,
        state_store: WorkflowStateStorePort | None = None,
        max_process_workers: int | None = None,
        max_thread_workers: int | None = None,
        middleware: Sequence[StepMiddlewarePort] | None = None,
    ) -> None:
        """Initialize the engine with an optional state store and worker concurrency bounds.

        Args:
            state_store: Persistence store for checkpoints. Defaults to InMemoryStateStore.
            max_process_workers: Optional maximum worker processes for ExecutionPool.PROCESS.
            max_thread_workers: Optional maximum worker threads for ExecutionPool.THREAD.
            middleware: Optional ordered list of StepMiddlewarePort interceptors.
        """
        self._store: WorkflowStateStorePort = state_store or InMemoryStateStore()
        self._max_process_workers = max_process_workers
        self._max_thread_workers = max_thread_workers
        self._middleware: list[StepMiddlewarePort] = (
            list(middleware) if middleware is not None else []
        )
        self._process_pool: concurrent.futures.ProcessPoolExecutor | None = None
        self._thread_pool: concurrent.futures.ThreadPoolExecutor | None = None

    @property
    def middleware(self) -> list[StepMiddlewarePort]:
        """Return registered step middlewares.

        Returns:
            List of registered StepMiddlewarePort instances.

        Notes/Architectural Intent:
            Exposes defensive list copy of configured step middlewares for inspection and testing.
        """
        return list(self._middleware)

    def use(self, middleware: StepMiddlewarePort) -> "AsyncioWorkflowEngine":
        """Register a StepMiddlewarePort interceptor onto the engine execution pipeline.

        Args:
            middleware: StepMiddlewarePort instance to register.

        Returns:
            Self for fluent method chaining.

        Notes/Architectural Intent:
            Appends interceptor to middleware stack, evaluated in registration order around steps.
        """
        self._middleware.append(middleware)
        return self

    async def _execute_with_middleware(
        self,
        ctx: StepContext,
        target_action: Callable[[StepContext], Awaitable[Any]],
    ) -> Any:
        """Dispatch a step through the onion-layered middleware pipeline.

        Notes/Architectural Intent:
            Chains registered StepMiddlewarePort interceptors using the reversed
            lambda composition pattern matching Hexastack bus middleware execution.
        """

        def _wrap(
            m: StepMiddlewarePort, n: Callable[[StepContext], Any]
        ) -> Callable[[StepContext], Any]:
            def _step_handler(c: StepContext) -> Any:
                return m(c, n)

            return _step_handler

        pipeline: Callable[[StepContext], Any] = target_action
        for mw in reversed(self._middleware):
            pipeline = _wrap(mw, pipeline)

        result = pipeline(ctx)
        if inspect.isawaitable(result):
            return await result
        return result

    def _get_process_pool(self) -> concurrent.futures.ProcessPoolExecutor:
        """Get or lazily instantiate the shared process worker pool."""
        if self._process_pool is None:
            ctx = multiprocessing.get_context("spawn")
            self._process_pool = concurrent.futures.ProcessPoolExecutor(
                max_workers=self._max_process_workers,
                mp_context=ctx,
            )
        return self._process_pool

    def _get_thread_pool(self) -> concurrent.futures.ThreadPoolExecutor:
        """Get or lazily instantiate the shared thread worker pool."""
        if self._thread_pool is None:
            self._thread_pool = concurrent.futures.ThreadPoolExecutor(
                max_workers=self._max_thread_workers
            )
        return self._thread_pool

    def close(self) -> None:
        """Shut down background process and thread worker pools gracefully."""
        if self._process_pool is not None:
            self._process_pool.shutdown(wait=True)
            self._process_pool = None
        if self._thread_pool is not None:
            self._thread_pool.shutdown(wait=True)
            self._thread_pool = None

    async def aclose(self) -> None:
        """Asynchronously shut down background worker pools without blocking the event loop."""
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, self.close)

    def __enter__(self) -> "AsyncioWorkflowEngine":
        """Enter context manager."""
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """Exit context manager, shutting down worker pools."""
        self.close()

    async def __aenter__(self) -> "AsyncioWorkflowEngine":
        """Enter async context manager."""
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """Exit async context manager, asynchronously shutting down worker pools."""
        await self.aclose()

    def run(
        self,
        workflow: WorkflowDefinition,
        initial_inputs: dict[str, Any] | None = None,
        skip_steps: set[str] | list[str] | None = None,
        dry_run: bool = False,
        allow_unsafe: bool = False,
        fault_injection: dict[str, Exception] | None = None,
    ) -> WorkflowExecutionState:
        """Synchronously execute a workflow definition from start to finish.

        Args:
            workflow: Immutable specification of the workflow DAG.
            initial_inputs: Optional dictionary of input arguments.
            skip_steps: Optional collection of step names to explicitly skip.
            dry_run: When True, simulates workflow execution without running side-effecting steps.
            allow_unsafe: When True in dry_run mode, executes side-effecting steps without mocks.
            fault_injection: Optional mapping of step names to simulated Exceptions.

        Returns:
            Terminal or suspended WorkflowExecutionState.
        """
        return asyncio.run(
            self.run_async(
                workflow,
                initial_inputs,
                skip_steps=skip_steps,
                dry_run=dry_run,
                allow_unsafe=allow_unsafe,
                fault_injection=fault_injection,
            )
        )

    async def run_async(
        self,
        workflow: WorkflowDefinition,
        initial_inputs: dict[str, Any] | None = None,
        skip_steps: set[str] | list[str] | None = None,
        dry_run: bool = False,
        allow_unsafe: bool = False,
        fault_injection: dict[str, Exception] | None = None,
    ) -> WorkflowExecutionState:
        """Asynchronously execute a workflow definition from start to finish.

        Args:
            workflow: Immutable specification of the workflow DAG.
            initial_inputs: Optional dictionary of input arguments.
            skip_steps: Optional collection of step names to explicitly skip.
            dry_run: When True, simulates workflow execution without running side-effecting steps.
            allow_unsafe: When True in dry_run mode, executes side-effecting steps without mocks.
            fault_injection: Optional mapping of step names to simulated Exceptions.

        Returns:
            Terminal or suspended WorkflowExecutionState.
        """
        run_id = str(uuid4())
        inputs_copy = copy.deepcopy(initial_inputs) if initial_inputs is not None else {}
        state = WorkflowExecutionState(
            run_id=run_id,
            workflow_name=workflow.name,
            status=WorkflowStatus.RUNNING,
            initial_inputs=inputs_copy,
            is_dry_run=dry_run,
        )
        self._store.save_run(state)
        skipped = set(skip_steps or ())
        return await self._execute_workflow(
            state=state,
            workflow=workflow,
            inputs=copy.deepcopy(inputs_copy),
            skipped_steps=skipped,
            dry_run=dry_run,
            allow_unsafe=allow_unsafe,
            fault_injection=fault_injection or {},
        )

    def resume(
        self,
        run_id: str,
        workflow: WorkflowDefinition,
        patch_inputs: dict[str, Any] | None = None,
        skip_steps: set[str] | list[str] | None = None,
    ) -> WorkflowExecutionState:
        """Synchronously resume a suspended workflow run from its latest checkpoints.

        Args:
            run_id: Execution identifier of the suspended workflow run.
            workflow: WorkflowDefinition specification matching the run.
            patch_inputs: Optional override inputs for the resuming step frontier.
            skip_steps: Optional collection of step names to explicitly skip during resumption.

        Returns:
            Updated WorkflowExecutionState outcome.
        """
        return asyncio.run(self.resume_async(run_id, workflow, patch_inputs, skip_steps=skip_steps))

    async def resume_async(
        self,
        run_id: str,
        workflow: WorkflowDefinition,
        patch_inputs: dict[str, Any] | None = None,
        skip_steps: set[str] | list[str] | None = None,
    ) -> WorkflowExecutionState:
        """Asynchronously resume a suspended workflow run from its latest checkpoints.

        Args:
            run_id: Execution identifier of the suspended workflow run.
            workflow: WorkflowDefinition specification matching the run.
            patch_inputs: Optional override inputs for the resuming step frontier.
            skip_steps: Optional collection of step names to explicitly skip during resumption.

        Returns:
            Updated WorkflowExecutionState outcome.
        """
        state = self._store.get_run(run_id)
        if not state:
            raise WorkflowSuspended(
                run_id, "unknown", f"Workflow run '{run_id}' not found in state store."
            )
        if state.status in (WorkflowStatus.CANCELLED, WorkflowStatus.COMPLETED):
            raise WorkflowError(
                f"Cannot resume workflow run '{run_id}' with terminal status {state.status.value}."
            )

        merged_inputs = {**state.initial_inputs, **(patch_inputs or {})}
        state.status = WorkflowStatus.RUNNING
        state.error_summary = None
        self._store.save_run(state)
        skipped = set(skip_steps or ())
        return await self._execute_workflow(
            state=state,
            workflow=workflow,
            inputs=merged_inputs,
            skipped_steps=skipped,
            dry_run=state.is_dry_run,
        )

    def rewind(
        self,
        run_id: str,
        workflow: WorkflowDefinition,
        to_step: str,
        patch_inputs: dict[str, Any] | None = None,
        skip_steps: set[str] | list[str] | None = None,
    ) -> WorkflowExecutionState:
        """Synchronously rewind execution state to before a step and resume.

        Args:
            run_id: Execution identifier of the workflow run to rewind.
            workflow: WorkflowDefinition specification matching the run.
            to_step: The target step to rewind before.
            patch_inputs: Optional override inputs for the resuming step frontier.
            skip_steps: Optional collection of step names to explicitly skip.

        Returns:
            Updated WorkflowExecutionState outcome following replay.
        """
        return asyncio.run(
            self.rewind_async(
                run_id=run_id,
                workflow=workflow,
                to_step=to_step,
                patch_inputs=patch_inputs,
                skip_steps=skip_steps,
            )
        )

    async def rewind_async(
        self,
        run_id: str,
        workflow: WorkflowDefinition,
        to_step: str,
        patch_inputs: dict[str, Any] | None = None,
        skip_steps: set[str] | list[str] | None = None,
    ) -> WorkflowExecutionState:
        """Asynchronously rewind execution state to before a step and resume.

        Args:
            run_id: Execution identifier of the workflow run to rewind.
            workflow: WorkflowDefinition specification matching the run.
            to_step: The target step to rewind before.
            patch_inputs: Optional override inputs for the resuming step frontier.
            skip_steps: Optional collection of step names to explicitly skip.

        Returns:
            Updated WorkflowExecutionState outcome following replay.
        """
        state = self._store.get_run(run_id)
        if not state:
            raise WorkflowSuspended(
                run_id, "unknown", f"Workflow run '{run_id}' not found in state store."
            )

        graph = WorkflowGraph.from_workflow(workflow)
        downstream = graph.descendants(to_step)
        purged = state.rewind_to(to_step, downstream)

        for s in purged:
            self._store.delete_checkpoint(run_id, s)

        merged_inputs = {**state.initial_inputs, **(patch_inputs or {})}
        state.status = WorkflowStatus.RUNNING
        state.error_summary = None
        self._store.save_run(state)
        skipped = set(skip_steps or ())
        return await self._execute_workflow(
            state=state,
            workflow=workflow,
            inputs=merged_inputs,
            skipped_steps=skipped,
            dry_run=state.is_dry_run,
        )

    def restart(
        self,
        run_id: str,
        workflow: WorkflowDefinition,
    ) -> WorkflowExecutionState:
        """Synchronously restart a workflow execution run from the beginning.

        Args:
            run_id: Execution identifier of the run to restart.
            workflow: WorkflowDefinition specification to re-execute.

        Returns:
            Fresh WorkflowExecutionState outcome.
        """
        return asyncio.run(self.restart_async(run_id, workflow))

    async def restart_async(
        self,
        run_id: str,
        workflow: WorkflowDefinition,
    ) -> WorkflowExecutionState:
        """Asynchronously restart a workflow execution run from the beginning.

        Args:
            run_id: Execution identifier of the run to restart.
            workflow: WorkflowDefinition specification to re-execute.

        Returns:
            Fresh WorkflowExecutionState outcome.
        """
        try:
            existing = self._store.get_run(run_id)
            initial_inputs = existing.initial_inputs if existing else {}
        except Exception:
            initial_inputs = {}

        self._store.clear_checkpoints(run_id)

        state = WorkflowExecutionState(
            run_id=run_id,
            workflow_name=workflow.name,
            status=WorkflowStatus.RUNNING,
            initial_inputs=initial_inputs,
        )
        self._store.save_run(state)
        return await self._execute_workflow(state, workflow, initial_inputs)

    def abort(
        self,
        run_id: str,
        workflow: WorkflowDefinition,
    ) -> WorkflowExecutionState:
        """Synchronously abort a workflow, unwinding compensations in reverse order.

        Args:
            run_id: Execution identifier of the workflow run to terminate.
            workflow: WorkflowDefinition containing any optional step compensations.

        Returns:
            Terminal WorkflowExecutionState marked CANCELLED.
        """
        return asyncio.run(self.abort_async(run_id, workflow))

    async def abort_async(
        self,
        run_id: str,
        workflow: WorkflowDefinition,
    ) -> WorkflowExecutionState:
        """Asynchronously abort a workflow, unwinding compensations in reverse order.

        Args:
            run_id: Execution identifier of the workflow run to terminate.
            workflow: WorkflowDefinition containing any optional step compensations.

        Returns:
            Terminal WorkflowExecutionState marked CANCELLED.
        """
        state = self._store.get_run(run_id)
        if not state:
            raise WorkflowAborted(f"Workflow run '{run_id}' not found.")

        if state.status == WorkflowStatus.CANCELLED:
            return state

        checkpoints = self._store.get_checkpoints(run_id)
        for chk in reversed(checkpoints):
            if chk.status == StepStatus.COMPLETED:
                try:
                    step = workflow.get_step(chk.step_name)
                    if step.compensation:
                        ctx = StepContext(
                            run_id=run_id,
                            stage_name=chk.stage_name,
                            step_name=chk.step_name,
                            inputs=(
                                chk.input_payload if isinstance(chk.input_payload, dict) else {}
                            ),
                            output=chk.output_payload,
                        )
                        await self._invoke_callable(step.compensation, ctx)
                except StepNotFoundError:
                    continue

        state.status = WorkflowStatus.CANCELLED
        state.finished_at = datetime.now(UTC)
        self._store.save_run(state)
        return state


LocalAsyncWorkflowEngine = AsyncioWorkflowEngine

__all__ = [
    "AsyncioWorkflowEngine",
    "LocalAsyncWorkflowEngine",
]
