"""Dispatch due rows, recover interrupted jobs and wake on newly submitted work."""

import logging
import threading
import time
from collections.abc import Callable, Hashable, Iterable, Sequence
from contextlib import AbstractContextManager, closing, nullcontext
from dataclasses import dataclass, field
from datetime import datetime
from itertools import batched
from typing import Protocol

from django.db.models import Model, QuerySet
from django.utils import timezone

from .scanner import Scanner


def notify_db_change(channel: str) -> None:
    """Notify PostgreSQL listeners on `channel`. Inside a transaction the notification arrives on commit.
    SQLite workers detect changes to the database file automatically.
    """
    from django.db import connection

    if connection.vendor == "postgresql":
        with connection.cursor() as cursor:
            cursor.execute("SELECT pg_notify(%s, '')", [channel])


def wait_for_db_change(channel: str, active: Callable[[], bool], *, recent: bool = False, timeout: float = 2) -> None:
    """Wait up to `timeout` seconds while `active()` remains true. PostgreSQL listens on `channel`
    before rechecking the condition. On SQLite a change in `PRAGMA data_version` prompts a recheck.
    """
    from django.db import connection

    if connection.vendor == "postgresql":
        # Subscribe before rechecking the condition so a commit racing
        # with LISTEN cannot leave the consumer asleep.
        channel = connection.ops.quote_name(channel)
        with connection.cursor() as cursor:
            cursor.execute(f"LISTEN {channel}")
            try:
                if recent or active():
                    with (
                        connection.wrap_database_errors,
                        closing(connection.connection.notifies(timeout=timeout, stop_after=1)) as notifications,
                    ):
                        next(notifications, None)
            finally:
                if not connection.connection.closed:
                    cursor.execute(f"UNLISTEN {channel}")
        return

    # SQLite's data_version changes when another connection commits. Only
    # recheck after a change, and close the cursor before sleeping.
    def version():
        with connection.cursor() as cursor:
            cursor.execute("PRAGMA data_version")
            return cursor.fetchone()[0]

    previous = version()
    if not recent and not active():
        return
    deadline = time.monotonic() + timeout
    while (remaining := deadline - time.monotonic()) > 0:
        time.sleep(min(0.1, remaining))
        current = version()
        if current != previous:
            if not active():
                return
            previous = current


def first_due_id(
    queryset: QuerySet,
    *,
    due: QuerySet | None = None,
    ordering: tuple[str, ...] = ("retry_at", "pk"),
    affinity=None,
    matches: Callable[[str | None], bool] | None = None,
    newest_first: bool = False,
) -> Hashable | None:
    # Filter on the indexed deadline before applying wider predicates.
    """Select the first eligible primary key, or `None`. The default order is earliest deadline first,
    then primary key. Use `newest_first=True` to reverse the ordering. With `affinity`, supply `matches`
    to skip jobs assigned to other machines. Claim the selected row before starting work.
    """
    if due is None:
        due = queryset.model._default_manager.filter(retry_at__lte=timezone.now())
    assert due is not None
    # Apply status and parent predicates to bounded sets of due IDs. Combining
    # the predicates lets SQLite choose a broad status index, sorting the
    # entire history when only a handful of rows are currently due.
    if newest_first:
        ordering = tuple(field.removeprefix("-") if field.startswith("-") else "-" + field for field in ordering)
    ids = due.order_by(*ordering).values_list("pk", flat=True)
    # Use bounded pages when available to release SQLite read cursors
    # before a claim. Ordinary QuerySets expose streaming iteration.
    due_ids = getattr(ids, "paged_iterator", ids.iterator)(chunk_size=100)
    # Thousands of due siblings may share a pin. Recheck on the next scan and at claim time.
    excluded_pins = set()
    for candidate_ids in batched(due_ids, 100):
        candidates = queryset.filter(pk__in=candidate_ids).order_by(*ordering)
        if affinity is None:
            if (match := candidates.values_list("pk", flat=True).first()) is not None:
                return match
            continue
        # A pinned head must not hide later work or change retry_at for eligible peers.
        assert matches is not None
        for pk, query in candidates.values_list("pk", affinity):
            if query in excluded_pins:
                continue
            if matches(query):
                return pk
            excluded_pins.add(query)
    return None


def run_pending[Config](
    run_next: Callable[[], bool],
    *,
    daemon: bool = False,
    idle_seconds: float = 2.0,
    check_shutdown: Callable[[], None] | None = None,
    read_only: Callable[[], bool] | None = None,
    recover: Callable[[], object] | None = None,
    scanner: Scanner[Config] | None = None,
    config: Config | None = None,
    optimize: Callable[[], object] | None = None,
    next_delay: Callable[[], float] | None = None,
    wait: Callable[[datetime, float], None] | None = None,
    operation: Callable[[], AbstractContextManager] = nullcontext,
    logger: logging.Logger = logging.getLogger(__name__),
) -> int:
    """Call `run_next()` until the queue is idle. Return `0` when drained or `1` if the database is
    read-only. Return a positive number of seconds from `next_delay()` to wait for deferred work before exiting.

    Use `daemon=True` to keep checking for new work. In this mode `recover` runs every 30 seconds even on a
    busy queue. The scanner and database optimization run on idle passes. Pass a `Scheduler` to combine queues.
    """
    last_recovery_at = time.monotonic()
    last_optimize_at = 0.0
    orchestrator_started_at = time.monotonic()
    scan_state = {}
    next_rescan = orchestrator_started_at + 5.0

    while True:
        pass_started = timezone.now()
        # Trace one complete pass at a time so idle waits do not inflate
        # the duration attributed to the previous job.
        with operation():
            if check_shutdown:
                check_shutdown()
            if read_only and read_only():
                if not daemon:
                    return 1
                time.sleep(idle_seconds)
                continue
            now_monotonic = time.monotonic()
            # A busy queue may never reach its idle pass.
            if daemon and recover and now_monotonic - last_recovery_at >= 30.0:
                recover()
                last_recovery_at = now_monotonic
            if run_next():
                continue
            if not daemon:
                delay = next_delay() if next_delay else 0
                if delay <= 0:
                    return 0
                time.sleep(min(idle_seconds, delay))
                continue

            now_monotonic = time.monotonic()
            # Schedule from now. Slow filesystems must not earn catch-up pages.
            if scanner and now_monotonic >= next_rescan:
                try:
                    history = not scanner.recent or now_monotonic - orchestrator_started_at >= 600
                    interval = 5 if scanner.recent and scan_state.get("jobs", True) else scanner.interval
                    next_rescan = now_monotonic + interval
                    if not history:
                        next_rescan = min(next_rescan, orchestrator_started_at + 600)
                    scanner.start(config, scan_state, history=history)
                except Exception:
                    next_rescan = now_monotonic + scanner.interval
                    logger.exception("Could not start background %s", scanner.name.replace("-", " "))
            # Refresh database statistics only during a quiet period.
            if optimize and now_monotonic - orchestrator_started_at >= 3600.0 and now_monotonic - last_optimize_at >= 86400.0:
                optimize()
                last_optimize_at = now_monotonic
        if wait:
            wait(pass_started, idle_seconds)
        else:
            time.sleep(idle_seconds)


class Selector(Protocol):
    """Select a primary key for `ModelQueue`, or return `None` when the queryset has no eligible job."""

    def __call__(self, queryset: QuerySet, *, newest_first: bool = False) -> Hashable | None: ...


@dataclass
class ModelQueue[Row: Model]:
    """Create one queue per model and handler. On each `run_due()` call, the queue selects a due row and reloads it.
    Your handler must claim the row before doing work, save the outcome and return whether it handled the job.
    """

    model: type[Row]
    process: Callable[[Row], bool]
    select: Selector = first_due_id
    owned: Callable[[Row], bool] | None = None

    def run_id(self, pk, *, allowed: Callable[[], bool] | None = None) -> bool:
        """Reload the selected row and check `allowed()` before calling `process`. A deleted row, a handled
        job or a row recognized by `owned` returns `True` so the scheduler can select again.
        """
        if pk is None:
            return False
        row = self.model._default_manager.filter(pk=pk).first()
        # A deleted row or another runner's successful claim changes the
        # next selection. A busy row still visible to us must not spin.
        if row is None:
            return True
        if allowed is not None and not allowed():
            return False
        return self.process(row) or bool(self.owned and self.owned(row))

    def run_due(self, queryset: QuerySet[Row], *, allowed: Callable[[], bool] | None = None, newest_first: bool = False) -> bool:
        """Select one due job, reload it from the database and pass it to the handler if allowed."""
        return self.run_id(self.select(queryset, newest_first=newest_first), allowed=allowed)

    def due(self, **scope) -> QuerySet[Row]:
        """Return rows whose retry time has arrived. Additional keyword arguments filter the queryset."""
        return self.model._default_manager.filter(retry_at__lte=timezone.now(), **scope)


@dataclass
class Scheduler:
    """Give `run_pending()` a list of queues in priority order. Each pass calls every `before` service,
    then stops at the first queue that reports work. The `idle` services run only when all queues return false.

    To report the package counts from the README once a minute while the worker runs continuously, use `Periodic`.

    ```python
    import logging
    from django_abx_model_workers.scheduler import Periodic, Scheduler


    def report_counts():
        logging.getLogger("inventory").info("Package queue %s", Package.status_counts())


    worker = Scheduler(queues=[run_next], before=[Periodic(60, [report_counts])])
    run_pending(worker, daemon=True)
    ```
    """

    queues: Sequence[Callable[[], bool]]
    before: Sequence[Callable[[], None]] = ()
    idle: Sequence[Callable[[], object]] = ()

    def __call__(self) -> bool:
        for service in self.before:
            service()
        for queue in self.queues:
            if queue():
                return True
        for service in self.idle:
            service()
        return False


class BackgroundJob:
    """Keep one instance per recurring job. Call `start()` on each pass. It checks for pending work since the previous
    start time, remembers the new start time and runs one batch in a thread. Calls during an active batch leave it
    running.
    """

    def __init__(self, name: str):
        self.name = name
        self.thread: threading.Thread | None = None
        self.active = threading.Event()
        self.started: datetime | None = None

    def start(
        self, pending: Callable[[datetime | None], bool], run: Callable[[datetime | None], None], after: Callable[[], None], *, full: bool
    ):
        """Start a thread if work is pending and the previous batch has finished. A full check passes `None` instead of the
        last start time.
        """
        if self.thread and self.thread.is_alive():
            return
        since = None if full else self.started
        if not pending(since):
            return
        self.started = timezone.now()

        def execute():
            from django.db import connections

            try:
                try:
                    run(since)
                finally:
                    self.active.clear()
                after()
            finally:
                connections.close_all()

        self.thread = threading.Thread(target=execute, name=self.name, daemon=True)
        self.active.set()
        self.thread.start()


class Schedule(Protocol):
    """Check and dispatch a schedule against the same timestamp. Recheck eligibility at dispatch if several workers can run it."""

    def is_due(self, now: datetime, /) -> bool: ...
    def dispatch_if_due(self, now: datetime, /) -> None: ...


def dispatch_schedules(schedules: Callable[[], Iterable[Schedule]]) -> bool:
    """Check all schedules against one timestamp. Call `dispatch_if_due(now)` for each due entry.
    The result is always `False` so a scheduler can continue checking queues.
    """
    now = timezone.now()
    for schedule in schedules():
        if schedule.is_due(now):
            schedule.dispatch_if_due(now)
    return False


@dataclass
class Periodic:
    """Run the services immediately on the first call and then at most once per `interval` seconds.
    The scheduler drives the clock. Returning `False` lets other queues run on the same pass.
    """

    interval: float
    services: Sequence[Callable[[], object]]
    last: float = float("-inf")

    def __call__(self) -> bool:
        now = time.monotonic()
        if now - self.last >= self.interval:
            for service in self.services:
                service()
            self.last = now
        return False


class Retained(Protocol):
    """Implement batch deletion for `Retention`. During repair, use the supplied cursors to resume checking missing deadlines."""

    @classmethod
    def delete_expired(cls, *, batch_size: int, backfill_missing: bool, backfill_cursors: dict = ...) -> object: ...


@dataclass
class Retention:
    """Run bounded cleanup for models implementing `delete_expired()`. Schedule `expire()` during
    normal operation and `repair()` on idle passes to fill in missing deadlines.
    """

    models: Sequence[type[Retained]]
    batch_size: int = 100
    cursors: dict = field(default_factory=dict)

    def expire(self) -> None:
        # Only indexed deadlines belong in a busy worker's dispatch loop.
        """Delete up to `batch_size` expired rows per model using existing deadlines."""
        for model in self.models:
            model.delete_expired(batch_size=self.batch_size, backfill_missing=False)

    def repair(self) -> None:
        # Resolving missing deadlines may require each row's full config.
        # Carry cursors across idle passes to bound that work.
        """Include rows with missing deadlines and continue from the previous pass’s cursor for each model."""
        for model in self.models:
            model.delete_expired(batch_size=self.batch_size, backfill_missing=True, backfill_cursors=self.cursors)


@dataclass
class BackgroundService:
    """Check a `BackgroundJob` at most once per `interval` seconds. Call with `full=True` to ignore
    the interval and include a sweep when the regular check finds no pending work.
    """

    job: BackgroundJob
    interval: float
    pending: Callable[[datetime | None], bool]
    run: Callable[[datetime | None], None]
    after: Callable[[], None]
    before: Callable[[], None]
    sweep: Callable[[], bool]
    next_check: float = 0.0

    def __call__(self, full: bool = False) -> bool:
        now = time.monotonic()
        if full or now >= self.next_check:
            self.next_check = now + self.interval
            self.before()
            self.job.start(lambda since: self.pending(since) or (full and self.sweep()), self.run, self.after, full=full)
        return False


def dispatch[Row: Model](
    row: Row,
    *,
    lock: AbstractContextManager[bool | None],
    process: Callable[[Row], bool],
    fields: Sequence[str] | None = None,
    reload: bool = False,
) -> bool:
    # Selection is advisory. Refresh inside the lock before applying any
    # transition. A blocking lock may yield None on success.
    """Enter the supplied lock, reload the row and return the result of `process(row)`. A lock yielding
    `False` or a row deleted before the refresh returns `False`. Pass `fields` to limit the refresh or
    `reload=True` to give the handler a new instance.
    """
    with lock as claimed:
        if claimed is False:
            return False
        try:
            if reload:
                row = type(row)._default_manager.get(pk=row.pk)
            else:
                row.refresh_from_db(fields=fields)
        except type(row).DoesNotExist:
            return False
        return process(row)
