import asyncio
import logging
from collections.abc import Awaitable, Callable
from typing import Protocol

from abxbus import BaseEvent, EventBus
from abxbus.event_handler import EventHandlerAbortedError, EventHandlerCancelledError

from .events import TaskCompletedEvent, TaskSetAbortEvent, TaskSetAdmissionEvent, TaskSetDeferredEvent, TaskStartEvent, TaskStopEvent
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

    def __init__(self, admission: ResourceAdmission | None = None, *, bus: EventBus | None = None) -> None:
        self.admission = admission or ResourceAdmission()
        self.algorithm: Policy | None = None
        self.requeue_on_pressure = False
        self.bus = bus if bus is not None else EventBus(event_concurrency="parallel")
        self.bus.on(TaskStopEvent, self.on_TaskStopEvent)
        self._batch_event: BaseEvent | None = None
        self._wake = asyncio.Event()
        self._abort: TaskSetAbortEvent | None = None
        self._admission: TaskSetAdmissionEvent | TaskSetDeferredEvent | None = None
        self.tasks: dict[str, asyncio.Task[None]] = {}
        self._stops: dict[str, TaskStopEvent] = {}
        self.max_concurrent_tasks = 1
        self._warmup_task_id: str | None = None
        self._memory_baseline: int | None = None
        self._memory_peak_cost = 0
        self._memory_batch_remaining = 0
        self._memory_overlap: set[str] = set()
        self._memory_peak_sample: tuple[ProcessTreeMemorySample, int, int, int | None] | None = None
        self._observed_task_cost: int | None = None

    @property
    def resource_deferred(self) -> bool:
        return isinstance(self._admission, TaskSetDeferredEvent) and self._admission.reason == "pressure"

    def stopped(self, task_id: str) -> bool:
        return task_id in self._stops

    def wake(self) -> None:
        # Capacity can change before a task finishes. Use one signal for
        # both paths so no per-iteration waiter has to be spawned or cancelled.
        signal = self.algorithm.refill if self.algorithm else None
        (signal or self._wake).set()

    async def on_TaskStopEvent(self, event: TaskStopEvent) -> None:
        task = self.tasks.get(event.task_id)
        if task and not task.done() and not self.stopped(event.task_id):
            self._stops[event.task_id] = event
            if event.reason == "ownership":
                task.cancel()
            self.wake()

    def other_slots(self) -> int:
        return 0

    # api: ignore
    async def heartbeat_active_leases(self) -> None:
        """Override this method to extend database reservations for tasks that are still running."""

    async def admission_stopped(self) -> bool:
        return self._abort is not None

    async def wait_for_resource_admission(self) -> bool:
        return not self.resource_deferred

    # api: ignore
    async def refill(self) -> None:
        """Override this method to start more tasks when capacity becomes available."""

    async def start_task(self, task_id: str) -> asyncio.Task[None] | None:
        # Completed entries still own their result until the scheduler consumes
        # it. Replacing one here could silently lose a failure.
        if task_id in self.tasks:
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
        event = TaskStartEvent(task_id=task_id)
        task = asyncio.create_task(self._execute(event))
        self.tasks[task_id] = task
        self._admission = None
        return task

    async def _execute(self, event: TaskStartEvent) -> None:
        # bus.emit creates a root even inside a handler. The batch must own
        # its tasks so observers can attribute failures to the right task set.
        sender = self._batch_event or self.bus
        failure = None
        try:
            await sender.emit(event).now()
            await event.event_results_list()
        except BaseException as error:
            failure = error
            raise
        finally:
            try:
                completed = await sender.emit(
                    TaskCompletedEvent(
                        task_id=event.task_id,
                        cancelled=isinstance(failure, asyncio.CancelledError) or self.stopped(event.task_id),
                        error=str(failure) if failure else "",
                    )
                ).now()
                await completed.event_results_list()
            except BaseException as error:
                if failure is None:
                    raise
                failure.add_note(f"Task completion also failed: {error}")
            finally:
                self.wake()

    async def stop_tasks(self) -> None:
        if not self.tasks:
            return
        if self._abort is None:
            await asyncio.wait(self.tasks.values(), timeout=5.0)
        for task in self.tasks.values():
            if not task.done():
                task.cancel()
        await self.wait_for_tasks(drain=True)

    async def wait_for_tasks(self, *, refill: Callable[[], Awaitable[None]] | None = None, drain: bool = False) -> bool:
        """Settle each admitted task once, including work that finished before the first wait."""
        errors: list[Exception] = []
        cancelled = None
        stopped = drain
        signal = (self.algorithm.refill if self.algorithm else None) or self._wake
        while True:
            # Clear before any await so a completion during sampling or
            # admission cannot be lost. Completed tasks still count in the peak.
            signal.clear()
            done = [(key, task) for key, task in self.tasks.items() if task.done()]
            if done:
                await self._observe_task_memory()
            for key, task in done:
                del self.tasks[key]
                stop = self._stops.pop(key, None)
                self._finish_warmup_task(key)
                try:
                    task.result()
                except (EventHandlerAbortedError, EventHandlerCancelledError):
                    stopped = True
                except asyncio.CancelledError as error:
                    stopped = True
                    if not drain and stop is None:
                        cancelled = error
                except Exception as error:
                    errors.append(error)
                    stopped = True
            if self.tasks:
                await self.heartbeat_active_leases()
                if await self.admission_stopped():
                    stopped = True
            if not stopped:
                if not self.tasks and self.resource_deferred and not await self.wait_for_resource_admission():
                    break
                await (refill or self.refill)()
                if not self.tasks and self.resource_deferred and not self.requeue_on_pressure:
                    continue
            if not self.tasks:
                break
            # A quiet batch still needs lease renewal and pressure checks.
            try:
                async with asyncio.timeout(RESOURCE_RECHECK_SECONDS):
                    await signal.wait()
            except TimeoutError:
                pass
        if cancelled:
            for error in errors:
                cancelled.add_note(str(error))
            raise cancelled
        if errors:
            if len(errors) == 1:
                raise errors[0]
            raise ExceptionGroup(self.error_message, errors)
        return not stopped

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
            # The process tree also includes children of concurrent task sets.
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
