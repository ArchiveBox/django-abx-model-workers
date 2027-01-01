"""Run a task set of related jobs under a shared resource budget."""

from __future__ import annotations

import asyncio
import contextvars
import signal
import threading
import time
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable, Coroutine, Hashable, Iterable, Sequence
from contextlib import AbstractContextManager, asynccontextmanager
from datetime import datetime, timedelta
from typing import Any, Literal, Protocol, Self, TypedDict, Unpack

from abxbus import BaseEvent, EventBus
from asgiref.sync import sync_to_async
from django.utils import timezone

from . import ACTIVE_STATE_LEASE_SECONDS
from .claims import claim_lost
from .events import (
    TaskSetAdmissionEvent,
    TaskSetCleanupEvent,
    TaskSetDeferredEvent,
    TaskSetReleaseEvent,
    TaskStopEvent,
    WorkerCleanupEvent,
    WorkerFlushEvent,
    WorkerStartEvent,
    WorkerStopEvent,
)
from .resource_admission import RESOURCE_RECHECK_SECONDS, ResourceAdmission
from .runner import AbortEvent, ExecutionEvent, TaskPolicy, TaskRunner


def run_in_thread(run: Callable[[], None], *, name: str) -> None:
    """Run directly on the main thread or use a new thread with the caller’s context. Wait for completion and propagate errors."""
    if threading.current_thread() is threading.main_thread():
        run()
        return
    errors: list[BaseException] = []

    def call():
        try:
            run()
        except BaseException as err:
            errors.append(err)

    # Carry ownership across the thread boundary so deferred work can wait
    # for the caller to release its claim.
    context = contextvars.copy_context()
    worker = threading.Thread(target=lambda: context.run(call), name=name)
    worker.start()
    worker.join()
    if errors:
        raise errors[0]


class AdmissionOptions(TypedDict, total=False):
    """Keyword arguments the runner can pass to `TaskSetRunner.defer()`. `excluded` lists tracked IDs,
    `active` counts occupied slots and `required_memory` is measured in bytes. `claimed` identifies a
    reservation by ID, status and deadline. `requeue` allows a guarded return to the queue.
    `pressure_reason` carries the decision already made during refill.
    """

    excluded: Sequence[str]
    active: int | None
    required_memory: int | None
    claimed: tuple[str, str, datetime] | None
    requeue: bool
    pressure_reason: str | None


class TaskLimits(TaskPolicy, Protocol):
    """Set `runner.algorithm` to a policy with an initial slot count, a refill signal and three operations.
    `update_limits(config)` applies current settings. `capacity(tracked, window)` returns the active
    count and remaining room. `first_batch(ids, slots, pending)` chooses the first IDs asynchronously.
    """

    initial: int

    def update_limits(self, config: Any) -> None: ...
    def capacity(self, tracked: int, window: int) -> tuple[int, int]: ...
    async def first_batch[K](
        self, ids: Sequence[K], slots: int, pending: Callable[[Sequence[K | str], int], Awaitable[list[K]]], /
    ) -> Iterable[K]: ...


class TaskSetRunner[TaskSet, Key, Config, Policy: TaskLimits = TaskLimits](TaskRunner[Policy], ABC):
    """Run one parent and its tasks on a dedicated abxbus. Give the runner the parent row,
    its stable `task_set_id`, your `abort_event` class and a `ResourceAdmission` instance.
    The [inventory worker](tests/test_workers.py) schedules installed packages by name.

    1. Implement `configuration()`, `limits()`, `pending()` and `defer()`. Set `algorithm` to a
       `TaskLimits` policy and set `max_concurrent_tasks` for the initial batch.
    2. Return your own abxbus events from `task_set_event()` and `task_event()`. Register services
       on `runner.bus` before calling `run_task_set()`.
    3. Load state on `WorkerStartEvent`. Call `run_batch()` in the application handler that owns
       the tasks. Each task event is a direct child of that handler’s event.
    4. Use `WorkerFlushEvent` for final writes and `TaskSetReleaseEvent` for work requiring ownership.

    In [ArchiveBox](https://github.com/ArchiveBox/ArchiveBox/blob/dev/archivebox/workers/runner.py),
    the application supplies `CrawlEvent`, `SnapshotEvent` and `CrawlAbortEvent`. Its services see
    this sequence on a successful run.

    ```text
    TaskSetAdmissionEvent
    WorkerStartEvent
    CrawlEvent
    ├── CrawlSetupEvent
    ├── CrawlStartEvent
    │   └── SnapshotEvent (one per admitted capture)
    │       ├── SnapshotCleanupEvent
    │       └── SnapshotCompletedEvent
    ├── CrawlCleanupEvent
    └── CrawlCompletedEvent
    WorkerStopEvent
    WorkerFlushEvent
    WorkerCleanupEvent
    TaskSetCleanupEvent
    TaskSetReleaseEvent
    ```
    """

    def __init__(
        self,
        task_set: TaskSet,
        *,
        task_set_id: str,
        abort_event: type[AbortEvent],
        admission: ResourceAdmission,
        slots: dict[str, int] | None = None,
        bus: EventBus | None = None,
    ):
        super().__init__(admission, bus=bus)
        self.task_set = task_set
        self.task_set_id = task_set_id
        self.slots = slots
        self._next_task_set_check = 0.0
        self.claimed: tuple[str, str, datetime] | None = None
        self._worker: WorkerStartEvent | WorkerStopEvent | None = None
        # One task set owns the bus. A signal and an external abort must
        # reach the same consumers without translating the event twice.
        self._abort_event = abort_event
        assert issubclass(abort_event, BaseEvent)
        self.bus.on(abort_event, self.on_abort)
        self._last_lease_heartbeat_at = 0.0
        self._run_task: asyncio.Task | None = None
        self._cancel_watcher: asyncio.Task | None = None
        self._interrupt_choice: asyncio.Future[Literal["abort", "retry", "skip"]] | None = None

    async def enqueue(self, key: Key, /) -> None:
        """Check admission, convert the selected key to a string ID and schedule its application event."""
        if await self.admit_task():
            await self.start_task(str(key), self.task_event(str(key)))

    @abstractmethod
    def task_set_event(self) -> ExecutionEvent:
        """Return the parent application event after admission and startup. An async context manager
        can keep shared services alive for the whole execution or yield `None` if there is no work.
        """

    @abstractmethod
    def task_event(self, task_id: str) -> ExecutionEvent:
        """Return the event for one task ID, or an async context manager that yields it.
        Load per-task state inside the context when setup and final writes must share a lease.
        See `TaskRunner.start_task()` for duplicate IDs and skipped dispatch.
        """

    @abstractmethod
    def pending(self, active: Sequence[Key | str], slots: int, /) -> list[Key]:
        """Return up to `slots` eligible task IDs in scheduling order. Exclude IDs in `active`.
        Return an empty list when no task is due. This synchronous method can query Django directly.
        """
        ...

    @abstractmethod
    def limits(self, config: Config) -> tuple[int, int, int]:
        """Return the configured concurrency, minimum free memory in bytes and number of blocked slots, in that order."""

    @abstractmethod
    def configuration(self) -> Config:
        """Load the settings used for the next admission decision. The runner reads them again when refilling the queue."""
        ...

    @abstractmethod
    def defer(self, **kwargs: Unpack[AdmissionOptions]) -> bool:
        """Return `True` when work must wait. If `requeue` is set, check the supplied claim before
        changing its retry deadline. Otherwise the foreground worker can wait while keeping its reservation.
        """
        ...

    def higher_priority(self, active: list[str]) -> bool:
        return False

    def other_slots(self) -> int:
        return sum(n for key, n in self.slots.copy().items() if key != self.task_set_id) if self.slots is not None else 0

    @classmethod
    def start(
        cls,
        create: Callable[[], Self],
        *,
        name: str,
        operation: Callable[[], AbstractContextManager],
        check_shutdown: Callable[[], None],
        retry_deferred: bool = False,
    ) -> None:
        """Create and run a task set inside `operation()` with fresh Django connections.
        Check shutdown before constructing the runner. With `retry_deferred=True`, allow a recheck
        interval after a pressure deferral before returning to the caller.
        """
        from django.db import close_old_connections

        def execute() -> None:
            close_old_connections()
            try:
                with operation():
                    check_shutdown()
                    runner = create()
                    runner.run_task_set()
                if runner.resource_deferred and retry_deferred:
                    time.sleep(RESOURCE_RECHECK_SECONDS)
            finally:
                close_old_connections()

        run_in_thread(execute, name=name)

    def run_task_set(self) -> None:
        """Start the runner from synchronous code. When runners share a `slots` dictionary,
        reserve a slot for this task set and remove its entry on exit, including on failure.
        """
        if self.slots is not None:
            self.slots[self.task_set_id] = 1
        try:
            asyncio.run(self.run())
        finally:
            if self.slots is not None:
                self.slots.pop(self.task_set_id, None)

    async def run(self) -> None:
        """Run one task set from an async caller. The runner owns the bus through shutdown.
        On failure it still attempts each cleanup step, raises the primary error and attaches
        later failures as notes. A user abort raises `KeyboardInterrupt` after cleanup.
        """
        failures: list[BaseException] = []
        admitted = False
        self._run_task = asyncio.current_task()

        async def finish(operation: Awaitable[object]) -> None:
            try:
                await operation
            except BaseException as error:
                failures.append(error)

        try:
            if await self.wait_for_resource_admission(claimed=self.claimed):
                admitted = True
                self._admission = TaskSetAdmissionEvent(task_set_id=self.task_set_id)
                await self.deliver(self._admission)
                if not await self.cancelled():
                    self._worker = WorkerStartEvent(task_set_id=self.task_set_id)
                    await self.deliver(self._worker)
                    self._observed_task_cost = self.admission.observed_task_cost
                    if not await self.cancelled():
                        await self.deliver(self.task_set_event())
        except BaseException as error:
            failures.append(error)
        finally:
            # A signal during admission can be pending until the next suspension.
            # Receive it before attempting any of the independent cleanup writes.
            task, self._run_task = self._run_task, None
            self._worker = WorkerStopEvent(task_set_id=self.task_set_id)
            if task and task.cancelling():
                await finish(asyncio.sleep(0))
            await finish(self.deliver(self._worker))
            await finish(self.stop_tasks())
            if admitted:
                await finish(self.bus.wait_until_idle(timeout=1 if self.execution_interrupted() else 30))
                await finish(self.deliver(WorkerFlushEvent(task_set_id=self.task_set_id)))
            await finish(self.deliver(WorkerCleanupEvent(task_set_id=self.task_set_id)))
            await finish(self.deliver(TaskSetCleanupEvent(task_set_id=self.task_set_id)))
            if admitted and not claim_lost():
                await finish(self.deliver(TaskSetReleaseEvent(task_set_id=self.task_set_id)))
            await finish(self.bus.destroy(clear=False))
        if self.user_aborted:
            failures.insert(0, KeyboardInterrupt())
        if failures:
            primary, *secondary = failures
            for error in secondary:
                primary.add_note(f"Worker cleanup also failed: {type(error).__name__}: {error}")
            raise primary

    async def measure_initial_cost(self) -> None:
        # Include the worker's footprint before admitting parallel jobs.
        if self._observed_task_cost is None:
            self._observed_task_cost = await asyncio.to_thread(self.admission.process_tree_memory)

    def interrupt_handlers(self, interrupt: Callable[[], None], *, interactive: bool) -> dict[signal.Signals, Callable[[], None]]:
        handlers = {signal.SIGINT: interrupt}
        if interactive:
            handlers[signal.SIGUSR1] = lambda: self.choose_interrupt_action("skip")
            handlers[signal.SIGUSR2] = lambda: self.choose_interrupt_action("retry")
        return handlers

    @property
    def user_aborted(self) -> bool:
        """True when the recorded abort came from the user. A displaced worker can also stop without user action."""
        return self._abort is not None and self._abort.user_initiated

    def request_abort(self, *, user: bool = False, error: str = "") -> None:
        # A second signal may arrive before the event loop gets another turn.
        # Record that exact event synchronously so a forced exit sees the choice.
        """Record and emit the application’s `AbortEvent` immediately. Use `user=True` for
        an operator’s choice or `error` to report a resource failure. With neither, an interrupted
        worker leaves publication to the next owner.
        """
        event = self._abort_event(user_initiated=user, error=error)
        assert isinstance(event, BaseEvent)
        self._abort = event
        self.bus.emit(event)

    async def on_abort(self, event: AbortEvent) -> None:
        if self._abort is None or event.user_initiated or (event.error and not self.user_aborted):
            self._abort = event
        self.wake()
        if self._interrupt_choice is not None and not self._interrupt_choice.done():
            self._interrupt_choice.set_result("abort")

    @property
    def draining(self) -> bool:
        return self._run_task is None

    @property
    def prompting(self) -> bool:
        return self._interrupt_choice is not None

    async def interrupt_choice(self) -> Literal["abort", "retry", "skip"]:
        """Wait for the terminal owner to supply `"abort"`, `"retry"` or `"skip"`. An external abort also ends the wait."""
        self._interrupt_choice = asyncio.get_running_loop().create_future()
        try:
            return await self._interrupt_choice
        finally:
            self._interrupt_choice = None

    def choose_interrupt_action(self, choice: Literal["abort", "retry", "skip"]) -> None:
        """Resolve the pending prompt. Choosing `"abort"` also requests a user abort.
        The application decides how to run a retry or skip the interrupted work.
        """
        if self._interrupt_choice is not None and not self._interrupt_choice.done():
            if choice == "abort":
                self.request_abort(user=True)
            self._interrupt_choice.set_result(choice)

    def shutdown(self, sig: signal.Signals, *, daemon: bool) -> None:
        # A displaced owner must not turn a shutdown signal into a user's
        # terminal cancellation. Cleanup stays on the running task.
        """Request an abort and cancel the running task so its cleanup can finish.
        A daemon signalled before startup exits with status `128 + signal number`.
        """
        if self._worker is None and self._run_task is None and daemon:
            raise SystemExit(128 + sig.value)
        self.request_abort()
        if self._run_task is not None and not self._run_task.done():
            self._run_task.cancel()

    async def cancelled(self) -> bool:
        return self._abort is not None or claim_lost()

    async def abort_requested(self) -> bool:
        # Share one poll across all tasks. Outside that scope the database
        # is authoritative, including during installation and teardown.
        if self._cancel_watcher is None or self._cancel_watcher.done():
            return await self.cancelled()
        return self._abort is not None

    async def watch(
        self,
        *,
        poll_interval: float = 1.0,
        check: Callable[[list[str]], Awaitable[None]] | None = None,
        interval: float = 60,
        error_message: str = "Could not check active tasks",
    ) -> bool:
        """Poll for cancellation and individual task stops. Return `True` when the caller needs to
        announce cancellation or `False` when an abort already reached the runner. An optional
        `check` receives the active IDs at the slower `interval`.
        """
        next_check = time.monotonic() + interval
        while True:
            await asyncio.sleep(poll_interval)
            if self._abort is not None:
                return False
            # Check the parent first. A deletion committed between reads
            # must stop child writers before shutting down the whole task set.
            cancelled = await self.cancelled()
            await self.stop_requested_tasks()
            if self._abort is not None:
                return False
            if cancelled:
                return True
            if check and self.tasks and time.monotonic() >= next_check:
                next_check = time.monotonic() + interval
                if keys := self.active_ids():
                    try:
                        await check(keys)
                    except Exception:
                        # Optional checks cannot disable cancellation.
                        self.logger.exception(error_message)

    async def _deferred(self, reason: Literal["pressure", "priority"]) -> None:
        self._admission = TaskSetDeferredEvent(task_set_id=self.task_set_id, reason=reason)
        await self.deliver(self._admission)

    async def admit_task(self) -> bool:
        """Return whether another task can start. Reuse the startup reservation once,
        then check pressure and stop requests before scheduling each additional task.
        """
        if isinstance(self._admission, TaskSetDeferredEvent):
            return False
        # Some tasks still hold a lease after releasing their execution slot.
        if not isinstance(self._admission, TaskSetAdmissionEvent) and await sync_to_async(self.defer)(
            excluded=list(self.tasks),
            active=self.algorithm.capacity(len(self.tasks), self.max_concurrent_tasks)[0] if self.algorithm else None,
            requeue=self.requeue_on_pressure,
        ):
            await self._deferred("pressure")
            return False
        return not await self.admission_stopped()

    @asynccontextmanager
    async def services(self, *services: Coroutine[Any, Any, None], watcher: Coroutine[Any, Any, None] | None = None):
        # Cancel all services before awaiting any of them. A service may
        # be waiting for another service to relinquish its resources.
        """Run background coroutines inside `async with runner.services(...)`. The context yields
        their tasks, cancels all of them on exit and waits for shutdown. Supply a cancellation
        `watcher` to share one database poll across the running tasks.
        """
        tasks = [asyncio.create_task(service) for service in services]
        if watcher is not None:
            self._cancel_watcher = asyncio.create_task(watcher)
            tasks.append(self._cancel_watcher)
        try:
            yield tasks
        finally:
            self._cancel_watcher = None
            for task in reversed(tasks):
                task.cancel()
            # Optional observers cannot suppress cleanup, but a failed
            # cancellation watcher must be visible to the owning task set.
            results = await asyncio.gather(*tasks, return_exceptions=True)
            for result in results:
                if isinstance(result, Exception):
                    self.logger.error("Worker service failed", exc_info=result)

    def active_ids(self) -> list[str]:
        """Return the tracked IDs that are still running and have no recorded stop request."""
        return [key for key, task in self.tasks.items() if not task.done() and not self.stopped(key)]

    async def renew_task_set(self, until: datetime) -> None:
        """Override to extend the parent’s lease to `until`. Check the stored owner before writing."""
        pass

    async def renew_task(self, key: str, until: datetime) -> bool | None:
        """Extend one task’s lease to `until`. Return `False` on lost ownership. The runner checks
        for explicit stop requests before issuing `TaskStopEvent` with `reason="ownership"`.
        """
        return True

    async def stop_requested_tasks(self) -> None:
        """Override to read external stop requests and emit `TaskStopEvent` for affected IDs."""
        pass

    @staticmethod
    def spare_task_set() -> Hashable | None:
        return None

    @staticmethod
    def run_spare(key: Hashable, /) -> None:
        pass

    def execution_interrupted(self) -> bool:
        """Check whether the process lost ownership or stopped without a user decision or reported error.
        An interrupted execution must leave durable results to its successor.
        """
        return claim_lost() or bool(self._abort and not self._abort.user_initiated and not self._abort.error)

    async def admission_stopped(self, *, refresh_config: bool = False) -> bool:
        return self._abort is not None or self.execution_interrupted()

    async def wait_for_resource_admission(self, *, claimed: tuple[str, str, datetime] | None = None) -> bool:
        # Foreground callers retain ownership
        # while waiting. A single-node scheduler can reconsider other work.
        """Wait for capacity while keeping the foreground claim. With `requeue_on_pressure`,
        pass the claim to `defer()` and return `False` on deferral so another job can run.
        """
        while True:
            if await self.admission_stopped():
                return False
            deferred = await sync_to_async(self.defer, thread_sensitive=True)(
                claimed=claimed if self.requeue_on_pressure else None,
                requeue=self.requeue_on_pressure,
            )
            if not deferred:
                self._admission = None
                return True
            await self._deferred("pressure")
            if self.requeue_on_pressure:
                return False
            await asyncio.sleep(RESOURCE_RECHECK_SECONDS)

    thread_name = "worker"

    async def heartbeat_active_leases(self) -> None:
        # These deadlines let interrupted work resume. The separate Process
        # heartbeat protects the whole task set even while no task is active.
        """Renew the parent and unfinished tasks at most once every ten seconds.
        The process claim has a separate heartbeat through `renew_process_claim()`.
        """
        if self._run_task is None or claim_lost():
            return
        now_monotonic = time.monotonic()
        if now_monotonic - self._last_lease_heartbeat_at < 10.0:
            return
        self._last_lease_heartbeat_at = now_monotonic
        lease_until = timezone.now() + timedelta(seconds=ACTIVE_STATE_LEASE_SECONDS)
        active_task_ids = [task_id for task_id, task in self.tasks.items() if not task.done()]

        await self.renew_task_set(lease_until)
        for task_id in active_task_ids:
            renewed = await self.renew_task(task_id, lease_until)
            if renewed is False:
                await self.stop_requested_tasks()
                if self.stopped(task_id):
                    continue
                task = self.tasks.get(task_id)
                if task is not None and not task.done():
                    await self.deliver(TaskStopEvent(task_id=task_id, reason="ownership"))

    async def admission_capacity(self, config: Config) -> tuple[list[str], int, str | None] | None:
        # Let the owning wait loop settle finished work and record its cost
        # before admission can replace the memory baseline.
        """Return tracked IDs, the number of available slots and a pressure reason if present.
        A result of `None` means a task finished during sampling and its result needs collecting first.
        """
        if any(task.done() for task in self.tasks.values()):
            return None
        active_task_ids = list(self.tasks)
        active_memory = await self._observe_task_memory() if active_task_ids else None
        if any(task.done() for task in self.tasks.values()):
            return None
        # The CPU quota caps running tasks. Waiting for I/O can
        # still leave room in a larger, explicitly configured window.
        configured, minimum_free, waiting = self.limits(config)
        window = configured or self.max_concurrent_tasks
        assert self.algorithm is not None
        self.algorithm.update_limits(config)
        active, room = self.algorithm.capacity(len(active_task_ids), window)
        if active_memory is not None and active < len(active_task_ids):
            # Credit only the share still contributing to the active task count.
            active_memory = active_memory * active // len(active_task_ids)
        blocked = 0
        other = 0
        if self.slots is not None:
            blocked = min(waiting, max(0, active - 1))
            self.slots[self.task_set_id] = max(1, active - blocked)
            other = self.other_slots()
        available_slots, pressure = self.admission.task_slot_decision(
            self.max_concurrent_tasks,
            active - blocked + other,
            self._observed_task_cost,
            task_set_id=self.task_set_id,
            minimum_free=minimum_free,
            active_memory=active_memory,
            initial=self.algorithm.initial,
        )
        # Never use host waiters as credit for queuing more of the same
        # work. Only a different task set can spend those freed slots.
        if blocked and available_slots:
            await self._fill_spare_slot()
        return active_task_ids, min(max(0, available_slots - blocked), max(0, room)), pressure

    async def _fill_spare_slot(self) -> None:
        if self.slots is None or time.monotonic() < self._next_task_set_check or self.execution_interrupted():
            return
        self._next_task_set_check = time.monotonic() + RESOURCE_RECHECK_SECONDS
        pk = await sync_to_async(self.spare_task_set)()
        if pk and not self.execution_interrupted():
            threading.Thread(target=self.run_spare, args=(pk,), daemon=True, name=self.thread_name).start()

    async def refill(self) -> None:
        """Refresh limits, check for higher priority work, and request only as many IDs as fit.
        Already admitted tasks can finish when another task set takes priority.
        """
        if isinstance(self._admission, TaskSetDeferredEvent):
            return
        if self.algorithm is None:
            return
        if await self.admission_stopped(refresh_config=True):
            return

        config = await sync_to_async(self.configuration)()
        self.max_concurrent_tasks = self.admission.task_limit(self.limits(config)[0])
        admission = await self.admission_capacity(config)
        if admission is None:
            return
        active_task_ids, available_slots, pressure = admission
        if available_slots <= 0:
            if not active_task_ids and pressure:
                # Refill's measured decision owns this scheduling turn. A
                # second sample can recover without admitting anything, making
                # the foreground runner mistake pending work for an empty queue.
                deferred = await sync_to_async(self.defer, thread_sensitive=True)(
                    pressure_reason=pressure,
                    requeue=self.requeue_on_pressure,
                )
                if deferred:
                    await self._deferred("pressure")
            return
        if await sync_to_async(self.higher_priority)(active_task_ids):
            # Let admitted tasks finish before yielding to a higher priority task set.
            await self._deferred("priority")
            return
        pending_task_ids = await sync_to_async(self.pending, thread_sensitive=True)(active_task_ids, available_slots)
        for task_id in pending_task_ids:
            if task_id not in self.tasks:
                await self.enqueue(task_id)
        # A short task set can run out of work before its last tasks finish.
        if active_task_ids and len(pending_task_ids) < available_slots:
            await self._fill_spare_slot()

    async def run_batch(self, event: BaseEvent, ids: Sequence[Key], config: Config, *, explicit: bool, first: list[Key]) -> None:
        """Admit tasks under `event` and refill slots as work finishes. Pass `explicit=True`
        to process only the supplied IDs. With `explicit=False` the policy chooses the first
        batch and `pending()` can supply newly discovered tasks.

        Pass an already reserved first task in `first`, or an empty list. A reserved task uses
        the startup slot. Stopping admission still lets the runner collect outstanding work.
        """
        algorithm = self.algorithm
        assert algorithm is not None
        # The first reservation may admit multiple tasks before any refill.
        # The second one already needs the configured capacity.
        algorithm.update_limits(config)
        self._batch_event = event
        scheduling_error: BaseException | None = None
        try:
            if explicit:
                next_task = 0
                minimum_free = self.limits(config)[1]

                async def enqueue_explicit_batch(slots: int) -> bool:
                    nonlocal next_task
                    for task_id in ids[next_task : next_task + slots]:
                        if await self.admission_stopped():
                            return False
                        await self.enqueue(task_id)
                        if self.resource_deferred:
                            break
                        next_task += 1
                    return True

                async def refill_explicit() -> None:
                    # While a task is active, admit only the remaining
                    # explicit IDs; never switch to the general queue.
                    if next_task >= len(ids) or not self.tasks or isinstance(self._admission, TaskSetDeferredEvent):
                        return
                    admission = await self.admission_capacity(config)
                    # Lease renewal can cancel an active task before its
                    # cleanup has finished or the wait loop has observed it.
                    if admission is None or any(task.cancelling() for task in self.tasks.values()):
                        return
                    _, slots, _ = admission
                    await enqueue_explicit_batch(slots)

                while next_task < len(ids):
                    slots = self.admission.additional_task_slots(
                        self.max_concurrent_tasks,
                        0,
                        self._observed_task_cost,
                        task_set_id=self.task_set_id,
                        initial=algorithm.initial,
                        minimum_free=minimum_free,
                    )
                    if isinstance(self._admission, TaskSetAdmissionEvent):
                        # Startup and its first task already passed the same
                        # admission before allocating resources.
                        slots = max(1, slots)
                    if not slots:
                        if not await self.wait_for_resource_admission():
                            return
                        continue
                    if not await enqueue_explicit_batch(slots):
                        return
                    if not await self.wait_for_tasks(refill=refill_explicit) or self.resource_deferred:
                        return
            else:
                other = self.other_slots()
                slots = self.admission.additional_task_slots(
                    self.max_concurrent_tasks,
                    other,
                    self._observed_task_cost,
                    task_set_id=self.task_set_id,
                    initial=algorithm.initial,
                    minimum_free=self.limits(config)[1],
                )
                if isinstance(self._admission, TaskSetAdmissionEvent):
                    slots = max(1, slots)
                if first:
                    # Admission consumes quota. Count the reserved ID once,
                    # then fill the remaining slots using post-setup capacity.
                    batch = first
                    if slots > 1:
                        batch = first + await sync_to_async(self.pending)(first, slots - 1)
                else:
                    batch = await algorithm.first_batch(ids, slots, sync_to_async(self.pending))
                for task_id in batch:
                    if await self.admission_stopped():
                        break
                    await self.enqueue(task_id)
                await self.wait_for_tasks()

        except BaseException as error:
            scheduling_error = error
            raise
        finally:
            # Pausing admission must still settle already admitted tasks;
            # this is a scheduler barrier, not a terminal-state decision.
            try:
                if self.tasks:
                    await self.wait_for_tasks(drain=True)
            except BaseException as drain_error:
                if scheduling_error is None:
                    raise
                scheduling_error.add_note(f"{self.task_label} tasks also failed: {drain_error}")
            finally:
                self._batch_event = None
