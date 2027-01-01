"""Schedule parent and child rows that share an execution owner."""

import time
from collections.abc import Callable, Hashable, Iterable, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from django.db.models import Exists, Expression, OuterRef, Q, QuerySet, Subquery, Value
from django.db.models.fields.json import KT, KeyTextTransform
from django.db.models.functions import Coalesce, Now
from django.utils import timezone

from . import ACTIVE_STATE_LEASE_SECONDS
from .scheduler import ModelQueue, first_due_id

if TYPE_CHECKING:
    from .models import ModelWithQueue


@dataclass
class QueuePolicy[Parent: "ModelWithQueue", Child: "ModelWithQueue"]:
    """Choose work across related Django models. Set `relation` to the child’s foreign key and `children`
    to the reverse relation. Supply the runnable states for each model and the ordering within one task set.
    Selection chooses candidates. The worker still needs to reserve each row.
    """

    task_sets: type[Parent]
    tasks: type[Child]
    relation: str
    children: str
    task_order: tuple[str, ...]
    task_set_states: Sequence[str]
    task_states: Sequence[str]
    oldest: tuple[str, ...] = ("retry_at", "pk")
    newest: tuple[str, ...] = ("-retry_at", "-pk")
    shared: Callable[[], bool] = lambda: False
    owned: Callable[[], QuerySet] | None = None
    live: Callable[[], QuerySet] | None = None
    affinity: str | None = None
    matches: Callable[[str | None], bool] | None = None
    deferred: dict[Hashable, float] = field(default_factory=dict)

    def active(self) -> QuerySet[Child]:
        """Return due children whose own status and parent’s status both allow execution."""
        return self.tasks._default_manager.filter(
            retry_at__lte=timezone.now(), status__in=self.task_states, **{f"{self.relation}__status__in": self.task_set_states}
        )

    def select(self, queryset: QuerySet, *, newest_first: bool = False):
        due = queryset.model._default_manager.filter(retry_at__lte=timezone.now())
        affinity = None
        if queryset.model in (self.tasks, self.task_sets):
            child = queryset.model is self.tasks
            key = f"{self.relation}_id__in" if child else "pk__in"
            now = time.time()
            for pk, until in list(self.deferred.items()):
                if until <= now:
                    self.deferred.pop(pk, None)
            if self.deferred:
                due = due.exclude(**{key: self.deferred})
            # Exclude owners before LIMIT even for thousands of siblings.
            # Claiming rechecks ownership inside the transaction.
            if self.owned:
                due = due.exclude(**{key: self.owned()})
            if self.affinity:
                # Resolve the relation as an ORM join. Treating its name as
                # a JSON key makes SQLite try to decode the foreign key.
                column, field_name = self.affinity.rsplit("__", 1)
                affinity = KeyTextTransform(field_name, f"{self.relation}__{column}" if child else column)
        return first_due_id(
            queryset, due=due, ordering=self.newest if newest_first else self.oldest, affinity=affinity, matches=self.matches
        )

    def next_task_set(self, active: QuerySet[Child], *, scoped: bool = False):
        """Choose a parent for the supplied children. An unscoped pass also considers queued parents that
        have no children yet, so a newly submitted task set can start before an older backlog.
        """
        queued = self.task_sets._default_manager.filter(status=self.task_sets.INITIAL_STATE)
        admissions = active
        if not self.shared():
            if not queued.exists():
                return None
            admissions = active.filter(**{f"{self.relation}__status": self.task_sets.INITIAL_STATE})
        newest_id = self.select(admissions, newest_first=True)
        if newest_id is None:
            return None
        key = f"{self.relation}_id"
        newest = active.filter(pk=newest_id).values(key, "retry_at").first()
        if newest is None:
            return None
        # A task set with no children has only a parent deadline. Compare
        # that deadline before claiming an older child from the backlog.
        if not scoped:
            empty = queued.filter(retry_at__gt=newest["retry_at"], retry_at__lte=timezone.now(), **{f"{self.children}__isnull": True})
            if self.owned:
                empty = empty.exclude(pk__in=self.owned())
            if self.matches and self.affinity:
                if any(self.matches(q) for q in empty.values_list(KT(self.affinity), flat=True)):
                    return None
            elif empty.exists():
                return None
        return newest[key]

    def next_task(self, active: QuerySet[Child], *, scoped: bool = False, preferred: object | None = None):
        """Select a task within the preferred or next task set, preserving `task_order` inside the set."""
        task_set_id = preferred or self.next_task_set(active, scoped=scoped)
        if task_set_id is None:
            return None
        # Task set priority must never reverse the order of its own jobs.
        return active.filter(**{self.relation: task_set_id}).order_by(*self.task_order).values_list("pk", flat=True).first()

    def higher_priority(self, task_set_id: str, active: Sequence[str]) -> bool:
        queued = self.task_sets._default_manager.filter(status=self.task_sets.INITIAL_STATE)
        # Peers can take new work without displacing the current owner.
        if self.shared() or not queued.exists():
            return False
        candidate = self.next_task_set(self.active().exclude(pk__in=active))
        if candidate is None:
            candidate = self.select(queued.filter(retry_at__lte=timezone.now()), newest_first=True)
        return candidate is not None and str(candidate) != task_set_id

    def preferred(
        self,
        active: QuerySet[Child],
        *,
        machines: QuerySet,
        machine_id: object,
        orders: Sequence[str],
        resource: str,
        fallback: Expression,
        resolve: Callable[[str], str],
        spare: bool = False,
    ):
        # Fresh heartbeats affect ordering only. The claim decides ownership.
        """Use fresh machine heartbeats to distribute work across peers. Treat the result as a preference
        and recheck ownership when claiming the task set.
        """
        rank = machines.filter(pk__lt=machine_id).count() % len(orders)
        assert self.live and self.owned and self.affinity and self.matches
        busy = set(
            self.tasks._default_manager.filter(status=self.tasks.ACTIVE_STATE, **{f"{self.relation}_id__in": self.live()})
            .order_by()
            .values_list(resource, flat=True)
        )
        if not busy and not rank and not spare:
            return None
        now = timezone.now()
        task_sets = self.task_sets._default_manager
        empty = task_sets.filter(status=self.task_sets.INITIAL_STATE, retry_at__lte=now, **{f"{self.children}__isnull": True})
        eligible = task_sets.filter(Q(pk__in=active.values(self.relation)) | Q(pk__in=empty), status__in=self.task_set_states)
        delayed = [pk for pk, until in self.deferred.items() if until > now.timestamp()]
        eligible = eligible.exclude(pk__in=self.owned()).exclude(pk__in=delayed)
        if spare:
            eligible = eligible.exclude(pk__in=self.live())
        ordered = eligible.order_by(orders[rank], "pk")
        if not busy and not spare:
            rows = ordered.values_list("pk", KT(self.affinity))
            return next((pk for pk, query in rows.iterator(chunk_size=64) if self.matches(query)), None)
        head = active.filter(**{self.relation: OuterRef("pk")}).order_by(*self.task_order)
        candidates = ordered.values_list("pk", Subquery(head.values(resource)[:1]), fallback, KT(self.affinity))
        first = None
        for pk, key, seed, query in candidates.iterator(chunk_size=64):
            if not self.matches(query):
                continue
            first = first or pk
            if (key or resolve(seed)) not in busy:
                return pk
        return None if spare else first

    def ready(
        self,
        pending: QuerySet[Child],
        busy: QuerySet[Child],
        slots: int,
        *,
        task_set_id: Hashable,
        resource: str,
        select: Callable[[QuerySet[Child], QuerySet[Child], int], Iterable[tuple[Hashable, str]]],
        admit: Callable[[str, float], float | None],
        defer: Callable[[Hashable, float], object],
        report: Callable[[Hashable, dict[Hashable, float], datetime | None], None],
    ) -> list:
        # Skip blocked resources across pages, so one large backlog cannot
        # conceal unrelated jobs. Preserve the base queryset for the write.
        """Find up to `slots` runnable IDs, scanning past blocked resources. If every candidate is blocked,
        a shared worker defers locally so a peer with different limits can still take the job.
        """
        now = timezone.now().timestamp()
        ready, blocked, excluded = [], {}, set()
        limit = max(64, slots)
        while not ready:
            remaining = pending.exclude(**{f"{resource}__in": excluded}) if excluded else pending
            candidates = list(select(remaining, busy, limit))
            for pk, key in candidates:
                due = admit(key, now) if key else None
                if due:
                    blocked[pk] = due
                    excluded.add(key)
                else:
                    ready.append(pk)
                    if len(ready) == slots:
                        return ready
            if len(candidates) < limit:
                break
        if blocked and not ready:
            earliest = min(blocked.values())
            retry_at = None
            if self.shared():
                # Peers may have different limits. Defer only on this node
                # and bound the exclusion list passed to SQL.
                if len(self.deferred) >= 512:
                    self.deferred.pop(next(iter(self.deferred)), None)
                self.deferred[task_set_id] = earliest
                defer(task_set_id, earliest)
            else:
                retry_at = datetime.fromtimestamp(earliest, UTC)
                pending.filter(pk__in=blocked).update(retry_at=retry_at)
            report(task_set_id, blocked, retry_at)
        return ready

    def run_spare(
        self,
        key: object,
        *,
        lock: AbstractContextManager[bool],
        read_only: Callable[[], bool],
        task: Callable[[Child], bool],
        task_set: Callable[[Parent], bool],
    ) -> None:
        from django.db import connections

        try:
            with lock as claimed:
                if not claimed or read_only():
                    return
                row = self.active().filter(**{self.relation: key}).order_by(*self.task_order).first()
                if row:
                    task(row)
                elif parent := self.task_sets._default_manager.filter(
                    pk=key, status=self.task_sets.INITIAL_STATE, retry_at__lte=timezone.now()
                ).first():
                    task_set(parent)
        finally:
            connections.close_all()

    def next_delay(self, task_set_id: Hashable) -> float:
        due = self.tasks._default_manager.filter(status=self.tasks.INITIAL_STATE, **{self.relation: task_set_id})
        deadline = due.order_by("retry_at").values_list("retry_at", flat=True).first()
        return max(deadline.timestamp(), self.deferred.get(task_set_id, 0)) - time.time() if deadline else 0


def live_machines(
    machines: QuerySet, workers: QuerySet, *, relation: str = "machine_id", seconds: int = ACTIVE_STATE_LEASE_SECONDS
) -> QuerySet:
    # Remote PIDs are meaningful only to their own host. A recent database
    # heartbeat distinguishes active workers from stale process rows.
    """Return machines with a related worker whose database heartbeat is newer than the supplied interval in seconds."""
    runners = workers.filter(modified_at__gt=Now() - timedelta(seconds=seconds), **{relation: OuterRef("pk")})
    return machines.filter(Exists(runners))


@dataclass
class TaskSetQueue[Parent: "ModelWithQueue", Child: "ModelWithQueue"]:
    """Combine queues for parents, tasks and maintenance with a `QueuePolicy`. Pass `run_due` to a
    `Scheduler` to handle one unit of work per pass.
    """

    task_sets: ModelQueue[Parent]
    tasks: ModelQueue[Child]
    policy: QueuePolicy[Parent, Child]
    maintenance: ModelQueue[Child]
    cleanup: Sequence[Q]
    preferred: Callable[[QuerySet[Child]], Hashable | None] | None = None
    allowed: Callable[[], bool] | None = None

    def run_due(self, task_set_id=None, *, busy: Callable[[], bool] | None = None, maintain: bool = True) -> bool:
        # Probe each index just once on idle passes, regardless of the
        # number of priority levels. A job may have arrived during maintenance.
        """Try due children, queued parents and started work before maintenance. Supply `task_set_id`
        to restrict this pass to one parent, or `maintain=False` to leave cleanup to another worker.
        """
        scope = {self.policy.relation: task_set_id} if task_set_id else {}
        parent = {"pk": task_set_id} if task_set_id else {}
        children = self.tasks.due(**scope).exists()
        parents = self.task_sets.due(**parent).exists()
        active = self.policy.active().filter(**scope)
        preferred = self.preferred(active) if self.preferred and (children or parents) else None
        if children and self.tasks.run_id(self.policy.next_task(active, scoped=task_set_id is not None, preferred=preferred)):
            return True
        if parents:
            queued = self.task_sets.due(status=self.task_sets.model.INITIAL_STATE)
            if task_set_id or preferred:
                queued = queued.filter(pk=task_set_id or preferred)
            if self.task_sets.run_due(queued, newest_first=True, allowed=self.allowed):
                return True
        # Resume started work before maintenance so a bulk cancellation
        # cannot starve jobs that are still running.
        if children and (self.tasks.run_due(active.filter(status=self.tasks.model.ACTIVE_STATE)) or self.tasks.run_due(active)):
            return True
        if parents and self.task_sets.run_due(self.task_sets.due(status=self.task_sets.model.ACTIVE_STATE, **parent)):
            return True
        if children:
            for criteria in self.cleanup:
                if self.maintenance.run_due(self.maintenance.due(**scope).filter(criteria)):
                    return True
        if not busy or not busy():
            if maintain and children and self.maintenance.run_due(self.maintenance.due(status__in=self.tasks.model.FINAL_STATES, **scope)):
                return True
            if parents and self.task_sets.run_due(self.task_sets.due(status__in=self.task_sets.model.FINAL_STATES, **parent)):
                return True
        return False


def reconcile_task_set(
    task_set: "ModelWithQueue",
    tasks: QuerySet["ModelWithQueue"],
    *,
    runnable: Iterable[str],
    open_states: Iterable[str],
    lock_seconds: int,
    finished: Callable[[], bool],
    finish: Callable[[], object],
) -> bool | None:
    """Check child deadlines and the parent reservation before starting a task set. Start work only
    when this returns `None`. A result of `True` means the pass handled the transition. `False` leaves
    the task set for another pass.
    """
    now = timezone.now()
    count = tasks.count()
    due = tasks.filter(status__in=runnable, retry_at__lte=now).exists()
    if count and due:
        # The child queue owns this work. Updating a parent that has since
        # been cancelled would bring it back to life.
        if task_set.status != task_set.ACTIVE_STATE:
            return False
        return task_set.safe_update(
            {"status": task_set.ACTIVE_STATE, "retry_at": now + timedelta(seconds=ACTIVE_STATE_LEASE_SECONDS), "modified_at": now},
            refresh=False,
            extra_filter={"status": task_set.ACTIVE_STATE},
        )
    if count:
        if finished():
            if not task_set.claim_processing_lock(lock_seconds=lock_seconds):
                return False
            task_set.refresh_from_db()
            finish()
            return True
        # A missing deadline makes an unfinished row invisible to the queue.
        repaired = tasks.filter(status=tasks.model.INITIAL_STATE, retry_at__isnull=True).update(retry_at=now, modified_at=now)
        if repaired:
            task_set.update_and_requeue(status=task_set.ACTIVE_STATE, retry_at=now)
            return True
        deadline = tasks.filter(status__in=open_states, retry_at__gt=now).order_by("retry_at").values_list("retry_at", flat=True).first()
        task_set.update_and_requeue(status=task_set.ACTIVE_STATE, retry_at=deadline or now + timedelta(seconds=10))
        return True
    if not task_set.claim_processing_lock(lock_seconds=lock_seconds):
        return False
    task_set.refresh_from_db()
    if task_set.status == task_set.ACTIVE_STATE and finished():
        finish()
        return True
    return None


def recover_tasks(
    task_sets: QuerySet["ModelWithQueue"],
    tasks: QuerySet["ModelWithQueue"],
    interrupted: QuerySet,
    *,
    relation: str,
    eligible: Q,
    now: datetime,
) -> int:
    # Finish the read before issuing writes. Compare the lease again on
    # each write in case a new owner took over during recovery.
    """Requeue interrupted tasks that still match the loaded deadline and active status. Bring queued
    parents forward with them and mark other interrupted tasks due for review. Return the number of tasks updated.
    """
    restartable = list(interrupted.filter(eligible))
    restarted = set()
    count = 0
    for task in restartable:
        if tasks.filter(pk=task.pk, status=tasks.model.ACTIVE_STATE, retry_at=task.retry_at).update(
            status=tasks.model.INITIAL_STATE,
            retry_at=now,
            modified_at=now,
        ):
            count += 1
            restarted.add(getattr(task, relation))
    # Parent and child need to become due together after an interrupted run.
    task_sets.filter(pk__in=restarted, status=task_sets.model.INITIAL_STATE, retry_at__gt=now).update(retry_at=now, modified_at=now)
    # Leave paused and cancelled task sets in charge of their own transitions.
    overdue = interrupted.exclude(eligible).filter(Q(retry_at__isnull=True) | Q(retry_at__gt=now))
    return count + tasks.model._default_manager.filter(pk__in=overdue.values("pk")).update(retry_at=now, modified_at=now)


def recover_task_sets(task_sets: QuerySet["ModelWithQueue"], active: QuerySet, due: QuerySet, *, now: datetime) -> tuple[int, int, int]:
    """Requeue interrupted parents. Return counts for parents with due children, only delayed children
    and no active children, in that order. Use correlated `active` and `due` querysets scoped to the parent.
    """
    requeue = {"status": task_sets.model.INITIAL_STATE, "modified_at": now}
    # Keep the child's deadline. Using the recovery time for an old
    # backlog would let it jump ahead of every recent submission.
    ready = task_sets.annotate(has_due_child=Exists(due)).filter(has_due_child=True)
    next_due = Subquery(due.order_by("retry_at").values("retry_at")[:1])
    resumed = ready.update(retry_at=Coalesce(next_due, Value(now)), **requeue)
    waiting = task_sets.annotate(
        has_active_child=Exists(active),
        has_due_child=Exists(due),
        next_child_retry=Subquery(active.filter(retry_at__gt=now).order_by("retry_at").values("retry_at")[:1]),
    ).filter(has_active_child=True, has_due_child=False)
    delayed = waiting.update(retry_at=Coalesce("next_child_retry", Value(now)), **requeue)
    finished = task_sets.annotate(has_active_child=Exists(active)).filter(has_active_child=False)
    return resumed, delayed, finished.update(retry_at=now, **requeue)
