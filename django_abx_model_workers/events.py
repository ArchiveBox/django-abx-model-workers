"""Events for one worker's task set and the tasks it admits."""

from typing import Literal

from abxbus import BaseEvent, EventConcurrencyMode, EventHandlerConcurrencyMode


class TaskSetAdmissionEvent(BaseEvent):
    """The runner reserved capacity for `task_set_id`. Startup and the first task share this reservation.
    Use this event to report admission. The runner checks for cancellation again before `WorkerStartEvent`.
    """

    task_set_id: str


class TaskSetDeferredEvent(BaseEvent):
    """The runner postponed admission for `task_set_id`. A `reason` of `"pressure"` means the worker
    needs more resources. With `"priority"`, another task set has precedence. Check the queue for the
    next retry time. A worker that keeps its claim can wait and check capacity again.
    """

    task_set_id: str
    reason: Literal["pressure", "priority"]


class WorkerStartEvent(BaseEvent):
    """Load the rows, configuration and services for `task_set_id`. The runner waits for these handlers
    before requesting the application’s task set event. If startup fails, the runner still runs cleanup.
    """

    task_set_id: str


class TaskStopEvent(BaseEvent):
    """Ask the services handling `task_id` to stop just that task. The runner records the first request
    for a running ID and wakes the scheduler.

    - `reason="pause"` lets a service stop work and preserve progress for a later attempt.
    - `reason="cancel"` tells the service to stop its writers and release resources.
    - `reason="ownership"` also cancels the asyncio task because its lease could not be renewed.

    For pause and cancel, subscribe on the same bus to stop subprocesses or other external work.
    Use `TaskRunner.stopped()` to check the request while the task is tracked.
    """

    task_id: str
    reason: Literal["pause", "cancel", "ownership"]
    event_concurrency: EventConcurrencyMode | None = EventConcurrencyMode.PARALLEL


class WorkerStopEvent(BaseEvent):
    """Stop producers for `task_set_id` while consumers can still persist the final writes.
    This is the first shutdown event, even when admission or startup failed. Handlers must tolerate
    partially initialized services.
    """

    task_set_id: str


class WorkerFlushEvent(BaseEvent):
    """Persist outstanding reports for an admitted `task_set_id`. The runner attempts to drain tasks
    and wait for the bus to go idle before this event. Complete pending writes before `WorkerCleanupEvent`.
    """

    task_set_id: str


class WorkerCleanupEvent(BaseEvent):
    """Close worker resources such as log streams for `task_set_id`.
    This runs even if startup, stop or flush raised an exception.
    """

    task_set_id: str


class TaskSetCleanupEvent(BaseEvent):
    """Finish cleanup shared by all tasks in `task_set_id`. Wait for outstanding work such as a
    background copy here. Cleanup also runs after ownership loss, so keep changes requiring an
    active claim in `TaskSetReleaseEvent`.
    """

    task_set_id: str


class TaskSetReleaseEvent(BaseEvent):
    """Publish the final state or release resources owned by `task_set_id`. The runner emits this
    after cleanup only for an admitted task set whose claim has not been lost.

    Handlers run serially. Check ownership again before each write because it can change while
    an earlier handler waits. Keep independent releases in separate handlers so both get a chance to run.
    """

    task_set_id: str
    event_handler_concurrency: EventHandlerConcurrencyMode | None = EventHandlerConcurrencyMode.SERIAL
