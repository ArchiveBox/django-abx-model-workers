"""Process queue order and progress shared by the scheduler and admin."""

import json
import time
from collections.abc import Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol

from django.core.cache import caches
from django.db.models import Case, Count, IntegerField, Q, QuerySet, Value, When
from django.utils import timezone


class JobQuery(Protocol):
    """Supply a queryset of jobs matching the requested types, states and ownership scope for `JobQueue`."""

    def __call__(
        self,
        kinds: tuple[str, ...],
        /,
        *,
        statuses: tuple[str, ...],
        claimed_at: datetime | None = None,
        include_shared: bool,
    ) -> QuerySet: ...


class Process(Protocol):
    """Expose the process output field used by `JobQueue.report()` to publish a progress sample on claim renewal."""

    stdout: str


@dataclass
class JobQueue:
    """Create one queue for the job types shown together. Workers call `report()` as counts change. Each report
    replaces the last sample in the cache or on the process record. The display calls `rows()` to group those
    samples by operation.
    """

    registry: Callable[[], Mapping[str, Mapping[str, Any]]]
    process: type[Process]
    query: JobQuery
    count: Callable[[Mapping[str, Any], Sequence[str], bool], int]
    resuming: Q
    queued_status: str = "queued"
    running_status: str = "running"
    cache: str = "default"
    prefix: str = "job"

    def worker_types(self, *, scanned: bool = False) -> tuple[str, ...]:
        """List registered job types with commands. Pass `scanned=True` to select only types with a scan step."""
        return tuple(name for name, job in self.registry().items() if job.get("command") and (not scanned or job.get("scan")))

    def report(self, key, counts, *, detail="", queued=False):
        # Record the latest counts for a job. Mark it as queued until work has actually started.
        """Report the latest counts for one operation. Set `queued=True` until work begins. A process key
        stores the JSON sample in `stdout` for the next claim renewal. Other keys use the cache for two minutes.
        """
        if key is None:
            return
        now = time.time()
        # A scanner can find work long before a worker is able to do it. Keep
        # elapsed time with the actual counts, across pages and lease renewals.
        if not queued:
            counts.setdefault("start", now)
        sample = dict(counts, at=now, detail=detail, queued=queued)
        if isinstance(key, self.process):
            # The storage worker owns this batch until the claim ends. Publish
            # just its latest sample on renewal, without a write per item.
            # Web-only machines cannot read the worker's local progress cache.
            key.stdout = json.dumps(sample)
            return
        with suppress(OSError):
            caches[self.cache].set(f"{self.prefix}:{key}", sample, timeout=120)

    def advance(self, key, count, *, queued=False):
        # Workers hand off the same job between passes. Keep these counters
        # disposable so an evicted sample can never interfere with a deletion.
        """Increment a cached sample, leaving the final item pending until cleanup completes.
        If the sample expired, the next `report()` supplies fresh counts.
        """
        with suppress(OSError):
            sample = caches[self.cache].get(f"{self.prefix}:{key}")
            if sample:
                # The final row itself remains until the final cascade.
                sample["done"] = min(sample["total"] - 1, sample["done"] + count)
                self.report(key, sample, detail=sample["detail"], queued=queued)

    def clear(self, key):
        """Remove the cached sample for this key when work finishes."""
        with suppress(OSError):
            caches[self.cache].delete(f"{self.prefix}:{key}")

    def rows(self, *, live=False):
        """Return progress grouped by operation. With `live=True`, show only active work that has run for at least three
        seconds.
        """
        now = time.time()
        cache = caches[self.cache]
        jobs = self.registry()
        rows = {}

        def add(kind, sample):
            if not sample or sample["at"] < now - 120 or sample["done"] >= sample["total"]:
                return
            # The admin header is for sustained work. Only a worker knows
            # when it actually began I/O. Queue age, process startup and
            # scanner page size tell us nothing about that.
            if live and (sample.get("queued") or not sample.get("start") or now - sample["start"] < 3):
                return
            if kind not in rows:
                job = jobs[kind]
                rows[kind] = dict(sample, label=job["label"], unit=job["unit"], detail=sample.get("detail") or job.get("detail", ""))
            else:
                row = rows[kind]
                row["total"] += sample["total"]
                row["done"] += sample["done"]
                if not sample.get("queued"):
                    row.update(queued=False, detail=sample.get("detail", ""))

        # Read all active jobs through the same queryset. The delivery
        # mechanism differs: local workers use the progress cache, workers with
        # a renewable claim include the same sample in their existing heartbeat.
        # Never select arbitrary stdout or a list of item IDs on a live poll.
        leased = tuple(kind for kind, job in jobs.items() if job.get("leased") and "label" in job)
        pending, running = self.queued_status, self.running_status
        active = self.query(
            (*self.worker_types(), *leased),
            statuses=(pending, running),
            claimed_at=timezone.now(),
            include_shared=True,
        )
        fields = ("pk", "worker_type", "status", "progress", "machine__hostname")
        if live:
            active = active.exclude(status=pending, worker_type__in=self.worker_types())
        else:
            # One request per task set can mean thousands of pending rows.
            # Only launched, resumed or batched jobs need an individual lookup.
            untouched = Q(status=pending) & ~Q(worker_type__in=(*self.worker_types(scanned=True), *leased)) & ~self.resuming
            for item in active.filter(untouched).values("worker_type").annotate(total=Count("pk")):
                add(item["worker_type"], dict(done=0, total=item["total"], at=now, queued=True))
            active = active.exclude(untouched)
            fields += ("cmd",)
        active = active.annotate(progress=Case(When(worker_type__in=leased, then="stdout")))
        for item in active.values(*fields):
            kind = item["worker_type"]
            if item["progress"] is not None:
                # A valid lease can cover one large file for much longer than
                # the cache TTL. No sample means no I/O has started yet.
                if not item["progress"]:
                    continue
                sample = json.loads(item["progress"])
                sample["at"] = now
                sample["detail"] = " · ".join(filter(None, (item["machine__hostname"], sample.get("detail"))))
            else:
                sample = cache.get(f"{self.prefix}:{item['pk']}")
            if not live and not sample:
                queued = item["status"] == pending
                total = self.count(jobs[kind], item["cmd"], queued)
                sample = dict(done=0, total=total, at=now, queued=queued)
            add(kind, sample)

        # Existing lifecycle queues can report a measured batch without
        # inserting a second Process for every record. Prefer a worker's
        # live batch over a slower aggregate for the same task.
        for kind, job in jobs.items():
            if job.get("sampled") and kind not in rows:
                sample = cache.get(f"{self.prefix}:{kind}")
                # A queued batch can outlive the disposable progress cache.
                # Count the indexed status until a worker reports its own totals.
                if not live and job.get("scan") and not job.get("command") and (not sample or sample.get("queued")):
                    sample = dict(done=0, total=job["scan"]().count(), at=now, queued=True)
                add(kind, sample)
        for kind, row in rows.items():
            if row["queued"] and not row["done"] and not row.get("start"):
                row["unit"] = jobs[kind].get("queued_unit", row["unit"])
        return [rows[kind] for kind in jobs if kind in rows]

    def pending(self) -> QuerySet:
        """Return queued jobs due now, including jobs shared across workers."""
        return (
            self.query(self.worker_types(), statuses=(self.queued_status,), include_shared=True)
            .filter(retry_at__lte=timezone.now())
            .order_by(
                Case(
                    *(When(worker_type=kind, then=Value(job["priority"])) for kind, job in self.registry().items() if "priority" in job),
                    When(worker_type__in=self.worker_types(scanned=True), then=Value(2)),
                    default=Value(1),
                    output_field=IntegerField(),
                ),
                "retry_at",
                "pk",
            )
        )
