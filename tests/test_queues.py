from datetime import timedelta
from importlib.metadata import distribution

import pytest
from django.db.models import OuterRef, Q
from django.utils import timezone
from inventory.models import Package, PackageFile, run_next

from django_abx_model_workers import RETRY_AT_MAX
from django_abx_model_workers.claims import lifecycle_lock
from django_abx_model_workers.queues import QueuePolicy, TaskSetQueue, reconcile_task_set, recover_task_sets, recover_tasks
from django_abx_model_workers.scheduler import ModelQueue, Periodic, Scheduler, dispatch

pytestmark = pytest.mark.django_db
states = ("queued", "started")


@pytest.fixture
def policy():
    return QueuePolicy(Package, PackageFile, "package", "entries", ("pk",), states, states)


def files(package, when):
    return PackageFile.objects.bulk_create(
        [PackageFile(package=package, path=str(path), retry_at=when) for path in (distribution(package.name).files or ())[:3]]
    )


def test_new_task_set_precedes_older_jobs_and_keeps_file_order(policy):
    now = timezone.now()
    old = now - timedelta(minutes=5)
    package = Package.objects.create(name="Django", retry_at=old)
    first, _, last = files(package, old)
    last.update_and_requeue(retry_at=old + timedelta(minutes=1))
    assert policy.next_task(policy.active()) == first.pk
    other = Package.objects.create(name="psutil", retry_at=now)
    assert policy.next_task(policy.active()) is None
    assert policy.next_task(policy.active(), scoped=True) == first.pk
    assert policy.higher_priority(str(package.pk), [])
    assert not policy.higher_priority(str(other.pk), [])
    policy.deferred[package.pk] = now.timestamp() + 60
    assert policy.select(policy.active()) is None
    policy.deferred[package.pk] = old.timestamp()
    assert policy.select(policy.active()) == first.pk
    assert not policy.deferred


def test_shared_queue_skips_owned_task_sets_and_does_not_preempt(policy):
    now = timezone.now()
    old = now - timedelta(minutes=1)
    owned = Package.objects.create(name="Django", status="started", retry_at=now)
    files(owned, now)
    task_set = Package.objects.create(name="psutil", status="started", retry_at=old)
    first, *_ = files(task_set, old)
    # A new submission on a peer must not displace local work.
    Package.objects.create(name="asgiref", retry_at=now)
    assert policy.higher_priority(str(task_set.pk), [])
    policy.shared = lambda: True
    policy.owned = lambda: Package.objects.filter(pk=owned.pk)
    assert not policy.higher_priority(str(task_set.pk), [])
    assert policy.next_task(policy.active(), scoped=True) == first.pk
    assert policy.select(Package.objects.filter(status="started"), newest_first=True) == task_set.pk
    assert owned.entries.filter(retry_at=now).count() == 3


@pytest.fixture
def queue(policy):
    tasks = ModelQueue(PackageFile, PackageFile.claim_processing_lock, select=policy.select)
    task_sets = ModelQueue(Package, Package.claim_processing_lock, select=policy.select)
    return TaskSetQueue(task_sets=task_sets, tasks=tasks, maintenance=tasks, policy=policy, cleanup=())


def test_task_set_queue_claims_one_due_row_per_pass(queue, policy):
    package = Package.objects.create(name="Django")
    first, second, _ = files(package, timezone.now())
    assert queue.run_due()
    first.refresh_from_db()
    assert first.retry_at > timezone.now()
    assert policy.next_task(policy.active()) == second.pk


def test_recovery_preserves_new_lease_and_schedules_delayed_children(policy):
    now = timezone.now()
    future = now + timedelta(minutes=30)
    task_set = Package.objects.create(name="Django", status="started")
    delayed = Package.objects.create(name="psutil", status="started")
    finished = Package.objects.create(name="asgiref", status="started")
    files(task_set, future)
    files(delayed, future)
    task_set.entries.update(status="started")
    tasks = PackageFile.objects.all()
    task_sets = Package.objects.all()
    renewed = task_set.entries.first()
    eligible = Q(package__status__in=states)
    # Only the children without a live owner should restart.
    interrupted = task_set.entries.exclude(pk=renewed.pk)
    assert recover_tasks(task_sets, tasks, interrupted, relation="package_id", eligible=eligible, now=now) == 2
    active = tasks.filter(package=OuterRef("pk"), status__in=states)
    due = active.filter(retry_at__lte=now)
    assert recover_task_sets(task_sets.filter(status="started"), active, due, now=now) == (1, 1, 1)
    renewed.refresh_from_db()
    assert renewed.status == "started" and renewed.retry_at == future
    assert task_sets.get(pk=task_set.pk).retry_at == now
    assert task_sets.get(pk=delayed.pk).retry_at == future
    assert task_sets.get(pk=finished.pk).retry_at == now
    assert not task_sets.exclude(status="queued").exists()


def test_reconcile_repairs_missing_deadlines(policy):
    task_set = Package.objects.create(name="Django", status="started")
    files(task_set, None)
    now = timezone.now()
    assert reconcile_task_set(
        task_set,
        task_set.entries.all(),
        runnable=states,
        open_states=states,
        lock_seconds=60,
        finished=lambda: not task_set.entries.exists(),
        finish=task_set.pause,
    )
    assert task_set.entries.filter(retry_at__gte=now).count() == 3
    assert policy.active().count() == 3


def test_started_task_resumes_before_older_queued_work(queue, policy):
    now = timezone.now()
    lease = now + timedelta(minutes=5)
    task_set = Package.objects.create(name="Django", status="started", retry_at=lease)
    backlog = Package.objects.create(name="psutil", status="started", retry_at=lease)
    old = now - timedelta(hours=1)
    files(backlog, old)
    interrupted, *_ = files(task_set, now)
    assert interrupted.update_and_requeue(status="started")
    assert not policy.higher_priority(str(backlog.pk), [])
    assert queue.run_due()
    interrupted.refresh_from_db()
    assert interrupted.status == "started" and interrupted.retry_at > now
    assert backlog.entries.filter(retry_at=old).count() == 3


def test_recovery_wakes_queued_parent_and_leaves_paused_task_set_in_control(policy):
    now = timezone.now()
    future = now + timedelta(minutes=30)
    queued = Package.objects.create(name="Django", retry_at=future)
    paused = Package.objects.create(name="psutil")
    assert paused.pause()
    files(queued, future)
    files(paused, future)
    tasks = PackageFile.objects.all()
    tasks.update(status="started")
    interrupted = tasks.filter(status="started")
    task_sets = Package.objects.all()
    eligible = Q(package__status__in=states)
    assert recover_tasks(task_sets, tasks, interrupted, relation="package_id", eligible=eligible, now=now) == 6
    assert recover_tasks(task_sets, tasks, interrupted, relation="package_id", eligible=eligible, now=now) == 0
    queued.refresh_from_db()
    paused.refresh_from_db()
    assert queued.retry_at == now
    assert queued.entries.filter(status="queued", retry_at=now).count() == 3
    assert paused.is_paused and paused.retry_at == RETRY_AT_MAX
    # The application still needs to clean up interrupted children, but
    # the queue must not restart them while their parent remains paused.
    assert paused.entries.filter(status="started", retry_at=now).count() == 3
    assert not policy.active().filter(package=paused).exists()


@pytest.mark.parametrize("reload", [False, True])
def test_dispatch_rechecks_running_job_under_lock(tmp_path, reload):
    row = Package.objects.create(name="Django", status="started")
    selected = Package.objects.get(pk=row.pk)
    lock = tmp_path / "inventory.lock"
    assert row.pause()
    assert not dispatch(selected, lock=lifecycle_lock(row.name, lock), process=Package.claim_processing_lock, reload=reload)
    assert row.resume()
    assert dispatch(selected, lock=lifecycle_lock(row.name, lock), process=Package.claim_processing_lock, reload=reload)
    row.refresh_from_db()
    assert row.retry_at > timezone.now()
    row.delete()
    assert not dispatch(selected, lock=lifecycle_lock(selected.name, lock), process=Package.claim_processing_lock, reload=reload)


@pytest.mark.parametrize(("interval", "completed"), [(60, 1), (0, 2)])
def test_periodic_work_does_not_keep_the_scheduler_busy(interval, completed):
    for name in ("Django", "psutil"):
        Package.objects.create(name=name)
    scheduler = Scheduler(queues=[Periodic(interval, [run_next])])
    assert not scheduler()
    assert not scheduler()
    assert Package.objects.filter(status="completed", retry_at=None, files__gt=0).count() == completed
    assert Package.get_queue().count() == 2 - completed
