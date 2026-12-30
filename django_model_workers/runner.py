import asyncio
import logging
from collections.abc import Awaitable, Callable, Coroutine
from contextvars import Context
from typing import Any, Protocol

from .resource_admission import RESOURCE_RECHECK_SECONDS, ProcessTreeMemorySample, ResourceAdmission


class TaskPolicy(Protocol):
    refill: asyncio.Event | None

    def active(self, tracked: int, /) -> int: ...


class TaskRunner[Policy: TaskPolicy = TaskPolicy]:
    """Create one runner for a batch of asynchronous jobs. `start_task()` records each running task by ID.
    `wait_for_tasks()` removes finished tasks and calls your `refill()` method when there is room for more work.
    """

    logger = logging.getLogger(__name__)
    task_label = "Task"
    error_message = "One or more tasks failed"

    def __init__(self, admission: ResourceAdmission | None = None) -> None:
        self.admission = admission or ResourceAdmission()
        self.algorithm: Policy | None = None
        self.requeue_on_pressure = False
        self.signal_abort_requested = False
        self.tasks: dict[str, asyncio.Task[None]] = {}
        self.stopping: set[str] = set()
        self.max_concurrent_tasks = 1
        self._warmup_task_id: str | None = None
        self._memory_baseline: int | None = None
        self._memory_peak_cost = 0
        self._memory_batch_remaining = 0
        self._memory_overlap: set[str] = set()
        self._memory_peak_sample: tuple[ProcessTreeMemorySample, int, int, int | None] | None = None
        self._observed_task_cost: int | None = None
        self.resource_deferred = False
        self._initial_task_admitted = False

    @staticmethod
    def is_external_task_cancelled(error: asyncio.CancelledError) -> bool:
        return True

    def other_slots(self) -> int:
        return 0

    # api: ignore
    async def heartbeat_active_leases(self) -> None:
        """Override this method to extend database reservations for tasks that are still running."""

    async def admission_stopped(self) -> bool:
        return self.signal_abort_requested

    async def wait_for_resource_admission(self) -> bool:
        return not self.resource_deferred

    # api: ignore
    async def refill(self) -> None:
        """Override this method to start more tasks when capacity becomes available."""

    async def start_task(
        self,
        task_id: str,
        run: Callable[[], Coroutine[Any, Any, None]],
        *,
        context: Context | None = None,
    ) -> asyncio.Task[None] | None:
        """Start one coroutine and track it by ID. Return the new task, or `None` if that ID is already running."""
        task = self.tasks.get(task_id)
        if task is not None and not task.done():
            return None
        # Admission already sampled the active tree for the entire batch.
        # Walking every child process's page tables again between starts delays
        # siblings without changing the number of slots granted. Only an
        # idle tree needs a new baseline, and even that walk can block.
        if not any(not task.done() for task in self.tasks.values()):
            self._memory_baseline = await asyncio.to_thread(self.admission.process_tree_memory)
            self._memory_peak_cost = 0
            self._memory_peak_sample = None
            self._memory_batch_remaining = 0
            self._memory_overlap.clear()
            if self._observed_task_cost is None:
                self._warmup_task_id = task_id
        task = asyncio.create_task(run(), context=context)
        self._initial_task_admitted = False
        self.tasks[task_id] = task

        def forget(owner: asyncio.Task[None]) -> None:
            # A late callback must not clear a replacement task's stop request.
            if self.tasks.get(task_id) in (None, owner):
                self.stopping.discard(task_id)

        task.add_done_callback(forget)
        return task

    def stop_task(self, task_id: str) -> bool:
        task = self.tasks.get(task_id)
        if task is None or task.done() or task_id in self.stopping:
            return False
        self.stopping.add(task_id)
        return True

    async def stop_tasks(self) -> None:
        """Allow running tasks up to five seconds to finish, then cancel any still running. An abort skips the wait."""
        if not self.tasks:
            return
        tasks = list(self.tasks.values())
        if self.signal_abort_requested:
            done = {task for task in tasks if task.done()}
            pending = set(tasks) - done
        else:
            done, pending = await asyncio.wait(tasks, timeout=5.0)
        for task in pending:
            task.cancel()
        await asyncio.gather(*done, *pending, return_exceptions=True)
        self.tasks.clear()

    async def wait_for_tasks(self, *, refill: Callable[[], Awaitable[None]] | None = None) -> bool:
        # Report when cancelled work closed admission even if draining raised no error.
        """Wait for work to finish, calling `refill()` as slots open. Return `True` when the queue is drained. Task
        failures are raised after other active tasks finish.
        """
        if refill is None:
            refill = self.refill
        task_errors: list[Exception] = []
        stop_scheduling = False
        while True:
            pending_tasks: list[asyncio.Task[None]] = []
            for task_id, task in list(self.tasks.items()):
                if task.done():
                    if self.tasks.get(task_id) is task:
                        self.tasks.pop(task_id, None)
                    self._finish_warmup_task(task_id)
                    try:
                        task.result()
                    except asyncio.CancelledError as err:
                        if self.is_external_task_cancelled(err):
                            raise
                        stop_scheduling = True
                    except Exception as err:
                        task_errors.append(err)
                        stop_scheduling = True
                    continue
                pending_tasks.append(task)
            if not pending_tasks:
                if task_errors:
                    if len(task_errors) == 1:
                        raise task_errors[0]
                    raise ExceptionGroup(self.error_message, task_errors)
                if stop_scheduling:
                    return False
                if self.resource_deferred and not await self.wait_for_resource_admission():
                    return False
                await refill()
                if self.resource_deferred and not self.requeue_on_pressure:
                    continue
                if not self.tasks:
                    return True
                continue
            await self.heartbeat_active_leases()
            # Waiting on I/O can make room for another task before a single
            # task completes. Coalesce completions without polling faster.
            signal = self.algorithm.refill if self.algorithm else None
            wake = asyncio.create_task(signal.wait()) if signal and not stop_scheduling else None
            try:
                waiting = [*pending_tasks, wake] if wake else pending_tasks
                done, _pending = await asyncio.wait(waiting, timeout=RESOURCE_RECHECK_SECONDS, return_when=asyncio.FIRST_COMPLETED)
            finally:
                if wake:
                    wake.cancel()
            if signal and wake in done:
                done = {task for task in done if task is not wake}
                signal.clear()
            if not done:
                if not stop_scheduling:
                    await refill()
                continue
            await self._observe_task_memory()
            for task in done:
                for task_id, tracked_task in list(self.tasks.items()):
                    if tracked_task is task:
                        self.tasks.pop(task_id, None)
                        self._finish_warmup_task(task_id)
                        break
                try:
                    task.result()
                except asyncio.CancelledError as err:
                    if self.is_external_task_cancelled(err):
                        raise
                    stop_scheduling = True
                except Exception as err:
                    task_errors.append(err)
                    stop_scheduling = True
            if self.tasks and await self.admission_stopped():
                stop_scheduling = True
            if not stop_scheduling:
                await refill()

    async def _observe_task_memory(self) -> int | None:
        if self._memory_baseline is None:
            return None
        # Linux proportional memory accounting walks every child's page tables.
        # Keep that work off the event loop so tasks and heartbeats can progress.
        baseline = self._memory_baseline
        task_ids = set(self.tasks)
        sample = await asyncio.to_thread(self.admission.sample_process_tree_memory)
        # Completion can replace the batch while the sample runs. Its memory
        # must never be attributed to a different set of tasks.
        if self._memory_baseline != baseline or set(self.tasks) != task_ids:
            return None
        if sample is not None:
            # Keep sampling overlapping tasks: their average is a lower
            # bound on the largest task's cost, not a reason to stop learning.
            # Count tracked tasks until their completion is consumed so finishing
            # a task does not attribute its resident bytes to its siblings.
            growth = max(0, sample.total_bytes - baseline)
            tracked = len(task_ids)
            if self.algorithm:
                tracked = max(1, self.algorithm.active(tracked))
            # The process tree also includes children of concurrent groups.
            total = tracked + self.other_slots()
            peak = growth // max(1, total)
            if peak > self._memory_peak_cost:
                if not self._memory_peak_cost:
                    self._memory_batch_remaining = tracked
                self._memory_peak_cost = peak
                self._memory_peak_sample = sample, total, growth, self._observed_task_cost
            if self._observed_task_cost is not None:
                self._observed_task_cost = max(self._observed_task_cost, self._memory_peak_cost)
            return growth
        return None

    def _finish_warmup_task(self, task_id: str) -> None:
        # Count a batch worth of completions, regardless of order. A single
        # slow job can outlive many whole tasks in the other slots.
        # Waiting for its ID would keep an old peak for all those tasks.
        # Overlapping work still contributes to every measured peak.
        if self._memory_batch_remaining:
            self._memory_batch_remaining -= 1
        # Several tasks can drain together after a blocked DB write. Their
        # peaks already contributed to the previous estimate. Do not mistake
        # their shrinking tails for a second, cheaper batch while replacement
        # tasks are starting. Any one fresh completion is enough for learning.
        partial = task_id in self._memory_overlap
        if partial:
            self._memory_overlap.remove(task_id)
        else:
            self._memory_overlap.clear()
        if self.tasks and (partial or self._memory_batch_remaining or not self._memory_peak_cost):
            return
        if self._memory_baseline is not None and self._memory_baseline > 0:
            prior_cost = self.admission.observed_task_cost
            if partial and self._memory_peak_cost < (prior_cost or 0):
                self._memory_peak_cost = 0
                self._memory_peak_sample = None
            # A trailing sibling can finish after the batch peak was consumed,
            # or a subprocess can shrink between samples. Neither measures a new
            # per-task cost. Only use the resident tree for a cold start.
            observed_cost = self._memory_peak_cost or prior_cost or self._memory_baseline
            # Reserve a larger peak immediately. After a smaller batch, halve
            # the gap to its measured cost: a single heavy job otherwise
            # prices ordinary jobs like it for many more complete tasks.
            self.admission.observed_task_cost = max(observed_cost, ((prior_cost or 0) + observed_cost) // 2)
            self._observed_task_cost = self.admission.observed_task_cost

            # Admission can retain a peak long after the winning process tree
            # has changed. Log that sample once, not a later view of the tree.
            sample = tracked = growth = sample_prior_cost = None
            if self._observed_task_cost > observed_cost:
                source = "prior_decay"
            elif self._memory_peak_sample is None:
                source = "prior" if prior_cost else "baseline_fallback"
            else:
                source = "sampled_peak"
                sample, tracked, growth, sample_prior_cost = self._memory_peak_sample
            self.logger.info(
                f"{self.task_label} admission: concurrency limit=%s, observed memory cost=%s bytes"
                " cost_source=%s previous_cost_bytes=%s baseline_bytes=%s"
                " sample_finished_unix_ns=%s sample_tracked_count=%s sample_growth_bytes=%s sample_previous_cost_bytes=%s"
                " sample_pss_bytes=%s sample_swap_bytes=%s sample_rss_fallback_bytes=%s",
                self.max_concurrent_tasks,
                self._observed_task_cost,
                source,
                prior_cost,
                self._memory_baseline,
                sample.finished_unix_ns if sample is not None else None,
                tracked,
                growth,
                sample_prior_cost,
                sample.pss_bytes if sample is not None else None,
                sample.swap_bytes if sample is not None else None,
                sample.rss_fallback_bytes if sample is not None else None,
            )
        # Keep the original idle baseline: taking a new one now would
        # subtract the replacements' resident memory from future samples.
        self._memory_peak_cost = 0
        self._memory_peak_sample = None
        self._memory_batch_remaining = 0
        self._memory_overlap = set(self.tasks)
        self._warmup_task_id = None

    async def drain_tasks(self) -> None:
        # Wait for the current tasks to finish without starting more. Raise any errors after all tasks have settled.
        task_errors: list[Exception] = []
        while self.tasks:
            done, _pending = await asyncio.wait(list(self.tasks.values()), return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                for task_id, tracked_task in list(self.tasks.items()):
                    if tracked_task is task:
                        self.tasks.pop(task_id, None)
                        break
                try:
                    task.result()
                except asyncio.CancelledError as err:
                    if self.is_external_task_cancelled(err):
                        raise
                except Exception as err:
                    task_errors.append(err)
        if task_errors:
            if len(task_errors) == 1:
                raise task_errors[0]
            raise ExceptionGroup(self.error_message, task_errors)
