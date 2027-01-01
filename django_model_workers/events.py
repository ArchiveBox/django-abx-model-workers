"""Events for one worker's group and the tasks it admits."""

from typing import Literal

from abxbus import BaseEvent, EventConcurrencyMode, EventHandlerConcurrencyMode


class GroupAdmissionEvent(BaseEvent):
    """Startup and the first task share this reservation."""

    group_id: str


class GroupDeferredEvent(BaseEvent):
    group_id: str
    reason: Literal["pressure", "priority"]


class WorkerStartEvent(BaseEvent):
    group_id: str


class GroupStartEvent(BaseEvent):
    # The queue can grow through discovery. Each admitted job has its
    # own deadline and the outer worker remains cancellable throughout.
    group_id: str
    event_timeout: float | None = 0


class GroupAbortEvent(BaseEvent):
    group_id: str
    user_initiated: bool = False
    error: str = ""
    event_concurrency: EventConcurrencyMode | None = EventConcurrencyMode.PARALLEL


class TaskStartEvent(BaseEvent):
    task_id: str
    event_concurrency: EventConcurrencyMode | None = EventConcurrencyMode.PARALLEL


class TaskStopEvent(BaseEvent):
    task_id: str
    reason: Literal["pause", "cancel", "ownership"]
    event_concurrency: EventConcurrencyMode | None = EventConcurrencyMode.PARALLEL


class TaskCompletedEvent(BaseEvent):
    task_id: str
    error: str = ""
    cancelled: bool = False


class WorkerStopEvent(BaseEvent):
    """Stop producers while consumers can still persist their final writes."""

    group_id: str


class WorkerFlushEvent(BaseEvent):
    group_id: str


class WorkerCleanupEvent(BaseEvent):
    group_id: str


class GroupCleanupEvent(BaseEvent):
    group_id: str


class GroupReleaseEvent(BaseEvent):
    group_id: str
    event_handler_concurrency: EventHandlerConcurrencyMode | None = EventHandlerConcurrencyMode.SERIAL
