"""Optional worker telemetry for django-live-progress."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Iterable, Mapping, MutableMapping
from dataclasses import dataclass, field
from datetime import datetime
from threading import Event
from typing import Any, Literal, NamedTuple, Protocol, TypedDict, cast
from uuid import UUID

from django.core.cache import caches
from django.db.models import Model, QuerySet
from django_live_progress.metrics import sample_usage
from django_live_progress.views import cached_counts


class RunnerStatus(NamedTuple):
    """Report the local machine and PID when available. `running` also covers a live worker on another machine."""

    machine_id: UUID | str | int | None
    pid: int | None
    running: bool


def runner_status(
    *,
    current_machine: Callable[[], Model | None],
    processes: QuerySet,
    machines: Callable[[], QuerySet],
    cache_key: str | None = None,
) -> RunnerStatus:
    """Check for a live local PID and for other machines serving the queue. Only the local PID can
    be inspected on this host. Pass `cache_key` to share the sample for 15 seconds across authorized views.
    """

    def read() -> RunnerStatus:
        machine = current_machine()
        machine_id = machine.pk if machine is not None else None
        # Validate just the newest candidate with the process model's PID,
        # start time and namespace checks. A stale row cannot prove liveness.
        process = (
            processes.filter(machine_id=machine_id)
            .only("pid", "started_at", "machine_id", "env", "cmd", "status")
            .order_by("-started_at")
            .first()
            if machine_id is not None
            else None
        )
        pid = process.pid if process and process.is_running else None
        # A peer can drain the same queue, but its PID belongs to another namespace.
        running = pid is not None or machines().exclude(pk=machine_id).exists()
        return RunnerStatus(machine_id, pid, running)

    if cache_key is None:
        return read()
    # Runner identity is machine-wide. Share a single cold sample across
    # authorized scopes rather than performing a PID check per open tab.
    return cached_counts(cache_key, read, timeout=15) or read()


class QueueStatus(NamedTuple):
    """Read the waiting and active counts returned by `queue_status()` for the selected tasks."""

    queued: int
    active: int


def queue_status(tasks: QuerySet, *, queued: str, started: str, active_ids: Callable[[], Iterable[UUID | str | int]]) -> QueueStatus:
    """Count only jobs in the caller's authorized queryset."""
    # Several workers can be processing one task. A started row can also
    # outlive its worker, so only count started rows with live processes.
    return QueueStatus(
        tasks.filter(status=queued).count(),
        tasks.filter(pk__in=active_ids(), status=started).count(),
    )


@dataclass
class WorkerStatus:
    """Accumulate task and worker status from a single pass over running processes."""

    worker_ids: set[str] = field(default_factory=set)
    task_set_hosts: dict[str, str] = field(default_factory=dict)
    task_ids: set[str] = field(default_factory=set)
    started_at: dict[str, datetime] = field(default_factory=dict)

    def record(self, *, worker_id: str, task_set_id: str, hostname: str, task_id: str | None, started_at: datetime | None) -> None:
        """Record one live process. For each task retain the earliest start time among its current processes."""
        self.worker_ids.add(worker_id)
        self.task_set_hosts[task_set_id] = hostname
        if task_id:
            self.task_ids.add(task_id)
            if started_at:
                # Each attempt starts at the earliest live subprocess, not
                # when the task was enqueued or a previous attempt finished.
                self.started_at[task_id] = min(started_at, self.started_at.get(task_id, started_at))

    def task_state(
        self, task_id: str, *, started: bool, retry_at: datetime | None, now: datetime
    ) -> Literal["running", "interrupted", "waiting"]:
        """Return `running` for a live task or `interrupted` for a started task whose deadline is absent
        or expired. An unexpired lease can belong to a peer between processes, so the display shows `waiting`.
        """
        if task_id in self.task_ids:
            return "running"
        # A peer may still be renewing its lease between processes.
        if started and not (retry_at and retry_at > now):
            return "interrupted"
        return "waiting"

    def task_set_state(self, task_set_id: str, *, paused: bool) -> Literal["running", "paused", "waiting"]:
        """Return `paused` for a paused parent, otherwise `running` for a known host or `waiting`."""
        if paused:
            return "paused"
        return "running" if task_set_id in self.task_set_hosts else "waiting"


class ResourceSample(TypedDict):
    """A resource reading with memory in bytes, CPU usage as a percentage and the limits in effect at sampling time."""

    sampled_at: float
    ram_bytes: int
    cpu_percent: float
    limits: dict[str, Any]


class Config(Protocol):
    """Supply the named resource settings read by `ResourceUsage` through item lookup."""

    # Validated settings objects can provide named values without supporting
    # iteration or the rest of the Mapping interface.
    def __getitem__(self, key: str, /) -> object: ...


class Subprocess(Protocol):
    """Expose the process ID and exit code to `ResourceUsage`. A running process has a `None` return code."""

    @property
    def pid(self) -> int: ...
    @property
    def returncode(self) -> int | None: ...


@dataclass(kw_only=True)
class ResourceUsage:
    """Publish local and remote samples independently of polling or open viewers."""

    cpu_capacity: Callable[[], float]
    cache: str
    prefix: str
    samples: MutableMapping[str, ResourceSample]
    limits: tuple[str, ...] = ()
    ready: Event | None = None
    shared: Callable[[], bool] | None = None
    logger: logging.Logger = logging.getLogger(__name__)
    error_message: str = "Could not sample resource usage"

    async def __call__(self, task_set_id: str, processes: Mapping[Any, Subprocess], config: Config) -> None:
        key = f"{self.prefix}:{task_set_id}"
        first_sample = True
        try:
            # Limits are resolved on the executing machine. The web server
            # can have different environment overrides and resource quotas.
            limits = {name: config[name] for name in self.limits}
            async for sample in sample_usage(processes, self.cpu_capacity):
                if sample is not None:
                    sample["limits"] = limits
                    self.samples[task_set_id] = cast(ResourceSample, sample)
                    if first_sample:
                        # A short job can finish before its first periodic heartbeat.
                        if self.ready is not None and (self.shared is None or self.shared()):
                            self.ready.set()
                        first_sample = False
                    await asyncio.to_thread(caches[self.cache].set, key, sample, timeout=10)
                else:
                    self.samples.pop(task_set_id, None)
        except Exception:
            self.logger.exception(self.error_message)
        finally:
            self.samples.pop(task_set_id, None)

    def read(self, task_set_id: str, *, now: datetime, remote: Mapping[str, ResourceSample] | None = None) -> ResourceSample | None:
        sample = caches[self.cache].get(f"{self.prefix}:{task_set_id}") or (remote or {}).get(task_set_id)
        return sample if sample and abs(now.timestamp() - sample["sampled_at"]) < 20 else None
