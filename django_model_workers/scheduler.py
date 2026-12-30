"""Dispatch due rows, recover interrupted jobs and wake on newly submitted work."""

import logging
import threading
import time
from collections.abc import Callable, Sequence
from contextlib import closing, nullcontext
from dataclasses import dataclass
from datetime import datetime
from itertools import batched

from django.db.models import Model, QuerySet
from django.utils import timezone

from .scanner import Scanner


def notify_db_change(channel: str) -> None:
    from django.db import connection

    if connection.vendor == "postgresql":
        with connection.cursor() as cursor:
            cursor.execute("SELECT pg_notify(%s, '')", [channel])


def wait_for_db_change(channel: str, active: Callable[[], bool], *, recent: bool = False, timeout: float = 2) -> None:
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


def first_due_id(queryset, *, due=None, ordering=("retry_at", "pk"), affinity=None, matches=None):
    # Filter on the indexed deadline before applying wider predicates.
    if due is None:
        due = queryset.model._default_manager.filter(retry_at__lte=timezone.now())
    # Apply status and parent predicates to bounded sets of due IDs. Combining
    # the predicates lets SQLite choose a broad status index, sorting the
    # entire history when only a handful of rows are currently due.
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


def run_pending(
    run_next: Callable[[], bool],
    *,
    daemon: bool = False,
    idle_seconds: float = 2.0,
    check_shutdown: Callable | None = None,
    read_only: Callable | None = None,
    recover: Callable | None = None,
    scanner: Scanner | None = None,
    config=None,
    optimize: Callable | None = None,
    next_delay: Callable[[], float] | None = None,
    wait: Callable[[datetime, float], None] | None = None,
    operation: Callable = nullcontext,
    logger: logging.Logger = logging.getLogger(__name__),
) -> int:
    """Call this to start a worker. Each pass calls `run_next` to claim and process one job. By default the worker
    exits when no job is available. Set `daemon=True` to keep waiting for new jobs. Pass a `Scheduler` to check
    several queues in order.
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


@dataclass
class ModelQueue[Row: Model]:
    """Create one queue per model and handler. On each `run_due()` call, the queue selects a due row and reloads it.
    Your handler must claim the row before doing work, save the outcome and return whether it handled the job.
    """

    model: type[Row]
    process: Callable[[Row], bool]
    select: Callable = first_due_id
    owned: Callable[[Row], bool] | None = None

    def run_id(self, pk, *, allowed: Callable[[], bool] | None = None) -> bool:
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

    def run_due(self, queryset: QuerySet[Row], *, allowed: Callable[[], bool] | None = None, **selection) -> bool:
        """Select one due job, reload it from the database and pass it to the handler if allowed."""
        return self.run_id(self.select(queryset, **selection), allowed=allowed)

    def due(self, **scope) -> QuerySet[Row]:
        # Return rows whose retry time has arrived. Additional keyword arguments filter the queryset.
        return self.model._default_manager.filter(retry_at__lte=timezone.now(), **scope)


@dataclass
class Scheduler:
    """Check queues in the supplied order. Run `before` callbacks each pass and `idle` callbacks when no queue does
    work. Pass the scheduler to `run_pending()`.
    """

    queues: Sequence[Callable[[], bool]]
    before: Sequence[Callable[[], None]] = ()
    idle: Sequence[Callable[[], None]] = ()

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

    def start(self, pending: Callable, run: Callable, after: Callable, *, full: bool):
        # Start a thread if work is pending and the previous batch has finished. A full check passes `None` instead of the
        # last start time.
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
