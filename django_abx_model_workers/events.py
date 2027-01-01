"""Events for one worker's task set and the tasks it admits."""

from typing import Literal

from abxbus import BaseEvent, EventConcurrencyMode, EventHandlerConcurrencyMode


class TaskSetAdmissionEvent(BaseEvent):
    """Startup and the first task share this reservation."""

    task_set_id: str


class TaskSetDeferredEvent(BaseEvent):
    task_set_id: str
    reason: Literal["pressure", "priority"]


class WorkerStartEvent(BaseEvent):
    task_set_id: str


class TaskSetAbortEvent(BaseEvent):
    task_set_id: str
    user_initiated: bool = False
    error: str = ""
    event_concurrency: EventConcurrencyMode | None = EventConcurrencyMode.PARALLEL


class TaskStopEvent(BaseEvent):
    task_id: str
    reason: Literal["pause", "cancel", "ownership"]
    event_concurrency: EventConcurrencyMode | None = EventConcurrencyMode.PARALLEL


class WorkerStopEvent(BaseEvent):
    """Stop producers while consumers can still persist their final writes."""

    task_set_id: str


class WorkerFlushEvent(BaseEvent):
    task_set_id: str


class WorkerCleanupEvent(BaseEvent):
    task_set_id: str


class TaskSetCleanupEvent(BaseEvent):
    task_set_id: str


class TaskSetReleaseEvent(BaseEvent):
    task_set_id: str
    event_handler_concurrency: EventHandlerConcurrencyMode | None = EventHandlerConcurrencyMode.SERIAL
