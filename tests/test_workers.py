import asyncio
from contextlib import contextmanager
from datetime import timedelta
from importlib.metadata import distribution, version
from threading import Event
from time import monotonic

import pytest
from abxbus import BaseEvent
from asgiref.sync import sync_to_async
from django.db import connection, connections
from django.test.utils import CaptureQueriesContext
from django.utils import timezone
from inventory.models import Package, find_packages, run_next

from django_abx_model_workers import RETRY_AT_MAX
from django_abx_model_workers.claims import (
    after_lifecycle_locks,
    claim_lost,
    claim_scope,
    held_claims,
    lifecycle_lock,
    lifecycle_locks_held,
    renew_process_claim,
)
from django_abx_model_workers.events import (
    TaskSetCleanupEvent,
    TaskSetReleaseEvent,
    WorkerCleanupEvent,
    WorkerStartEvent,
    WorkerStopEvent,
)
from django_abx_model_workers.runner import TaskRunner
from django_abx_model_workers.scanner import Scanner, read_checkpoint
from django_abx_model_workers.scheduler import first_due_id, run_pending, wait_for_db_change


class InventoryEvent(BaseEvent):
    pass


class InventoryAbortEvent(BaseEvent):
    user_initiated: bool
    error: str = ""


class PackageEvent(BaseEvent):
    name: str


@pytest.mark.django_db(transaction=True)
def test_scanner_resumes_and_drains_queue(tmp_path):
    checkpoint = tmp_path / "packages.json"
    operations = []

    @contextmanager
    def record_queries(config):
        # Django's connection is thread-local. Opening the context on the
        # scheduler thread would miss the actual background inserts.
        with CaptureQueriesContext(connection) as queries:
            yield
        operations.append((config, list(queries)))

    scanner = Scanner(checkpoint, lambda: [find_packages, find_packages], budget=2, interval=0, operation=record_queries)
    scanner.start(config={"batch": 1})
    scanner.thread.join(timeout=10)
    assert not scanner.thread.is_alive()
    assert read_checkpoint(checkpoint)["offset"] == 2
    assert Package.get_queue().count() == 2
    scanner.start(config={"batch": 2})
    scanner.thread.join(timeout=10)
    assert not scanner.thread.is_alive()
    assert read_checkpoint(checkpoint)["offset"] == 0
    assert Package.get_queue().count() == 4
    assert [config for config, _ in operations] == [{"batch": 1}, {"batch": 2}]
    assert all(any("INSERT" in query["sql"] for query in queries) for _, queries in operations)
    assert run_pending(run_next) == 0
    assert Package.status_counts() == dict(queued=0, started=0, paused=0, completed=4)
    for row in Package.objects.all():
        assert row.files == len(distribution(row.name).files)
        assert row.version == version(row.name)
    assert not Package.get_queue().exists()


@pytest.mark.django_db
def test_claim_fences_a_stale_worker_and_pause_blocks_dispatch():
    row = Package.objects.create(name="Django")
    stale = Package.objects.get(pk=row.pk)
    assert row.pause()
    assert row.retry_at == RETRY_AT_MAX
    assert not stale.claim_processing_lock()
    assert not row.claim_processing_lock()
    assert row.resume()
    stale.refresh_from_db()
    assert row.claim_processing_lock()
    assert not stale.claim_processing_lock()
    assert not stale.update_and_requeue(status="completed", retry_at=None)
    assert stale.status == "queued"
    assert stale.retry_at == row.retry_at
    assert row.update_and_requeue(status="completed", retry_at=None)
    assert not row.pause()
    assert not row.resume()


@pytest.mark.django_db
def test_future_jobs_and_machine_affinity():
    Package.objects.create(name="Django")
    accepted = Package.objects.create(name="asgiref")
    Package.objects.create(name="psutil", retry_at=timezone.now() + timedelta(days=1))
    assert first_due_id(Package.objects.all(), affinity="name", matches=lambda name: name == "asgiref") == accepted.pk
    assert first_due_id(Package.objects.filter(name="psutil")) is None


@pytest.mark.django_db(transaction=True)
def test_heartbeat_renews_only_its_owner():
    row = Package.objects.create(name="Django")
    assert row.claim_processing_lock(lock_seconds=10)
    before = row.retry_at
    owner = Package.objects.filter(pk=row.pk, status="queued")
    with renew_process_claim(owner, name="inventory", interval=0.1) as lost:
        deadline = monotonic() + 5
        while row.retry_at == before and monotonic() < deadline:
            assert not lost.wait(0.02)
            row.refresh_from_db()
        assert row.retry_at > before
        owner.update(status="completed", retry_at=None)
        assert lost.wait(5)
    row.refresh_from_db()
    assert row.retry_at is None
    with pytest.raises(RuntimeError, match="ownership"):
        with renew_process_claim(owner, name="inventory", interval=0.1, lost_message="lost ownership") as lost:
            assert lost.wait(5)
            assert claim_lost()
    assert not claim_lost()


def test_release_waits_for_outer_claim_and_lock(tmp_path):
    released = Event()
    with claim_scope("Django") as nested:
        assert not nested
        with lifecycle_lock("inventory", tmp_path / "inventory.lock"):
            assert lifecycle_locks_held()
            with claim_scope("Django") as nested:
                assert nested
                assert held_claims() == ["Django"]
                assert after_lifecycle_locks(released.set)
        assert not released.is_set()
    assert not lifecycle_locks_held()
    assert released.is_set()


@pytest.mark.django_db(transaction=True)
def test_scheduler_waits_only_while_needed():
    assert run_pending(run_next, read_only=lambda: True) == 1
    assert Package.objects.create(name="Django")
    wait_for_db_change("inventory", lambda: not Package.objects.exists())
    assert run_pending(run_next) == 0


def test_completed_tasks_and_duplicate_submission():
    async def measure():
        runner = TaskRunner()
        inspected = []

        async def inspect(event: PackageEvent):
            result = await asyncio.to_thread(version, "Django")
            inspected.append(result)

        runner.bus.on(PackageEvent, inspect)
        assert await runner.start_task("Django", PackageEvent(name="Django"))
        assert await runner.start_task("Django", PackageEvent(name="Django")) is None
        assert await runner.wait_for_tasks()
        assert not runner.tasks
        assert inspected == [version("Django")]
        event = await runner.bus.find(PackageEvent, name="Django")
        assert event and event.event_completed_at
        await runner.bus.destroy()

    asyncio.run(measure())


def test_wait_for_tasks_surfaces_already_failed_task(tmp_path):
    async def inspect(event: PackageEvent):
        await asyncio.to_thread((tmp_path / "inventory.json").read_text)

    async def measure():
        runner = TaskRunner()
        runner.bus.on(PackageEvent, inspect)
        task = await runner.start_task("inventory", PackageEvent(name="inventory"))
        await asyncio.wait([task])
        with pytest.raises(FileNotFoundError):
            await runner.wait_for_tasks()
        assert not runner.tasks
        await runner.bus.destroy()

    asyncio.run(measure())


@pytest.mark.django_db(transaction=True)
def test_daemon_picks_up_a_scan_and_shuts_down(tmp_path):
    scanner = Scanner(tmp_path / "packages.json", lambda: [find_packages], budget=4)
    deadline = monotonic() + 20

    def check_shutdown():
        assert monotonic() < deadline
        if Package.objects.filter(status="completed").count() == 4:
            raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        run_pending(run_next, daemon=True, idle_seconds=0.2, scanner=scanner, check_shutdown=check_shutdown)
    assert not Package.get_queue().exists()
    assert Package.objects.get(name="Django").version == version("Django")


@pytest.mark.django_db(transaction=True)
def test_ordered_queues_process_installed_packages(tmp_path):
    from django_abx_model_workers.scheduler import ModelQueue, Scheduler

    def record(row):
        if not row.claim_processing_lock():
            return False
        return row.update_and_requeue(version=version(row.name), status="completed", retry_at=None)

    queue = ModelQueue(Package, record)
    Package.objects.create(name="asgiref")
    Package.objects.create(name="Django")
    ledger = tmp_path / "versions.txt"

    def publish():
        # Publish a complete inventory only on a pass with no remaining work.
        ledger.write_text("\n".join(Package.objects.order_by("-pk").values_list("version", flat=True)))

    scheduler = Scheduler(queues=(lambda: queue.run_due(queue.due(name="Django")), lambda: queue.run_due(queue.due())), idle=(publish,))
    assert scheduler()
    assert Package.objects.get(name="Django").version == version("Django")
    assert Package.objects.get(name="asgiref").version == ""
    assert not ledger.exists()
    assert run_pending(scheduler) == 0
    assert ledger.read_text().splitlines() == [version("Django"), version("asgiref")]


@pytest.fixture
def package_task_set():
    from django_abx_model_workers.resource_admission import ResourceAdmission
    from django_abx_model_workers.task_sets import TaskSetRunner

    class Packages(TaskSetRunner[tuple[str, ...], str, int]):
        def task_set_event(self):
            return InventoryEvent()

        def task_event(self, task_id):
            return PackageEvent(name=task_id)

        def limits(self, config):
            return config, 0, 0

        def configuration(self):
            return 2

        def defer(self, **options):
            return self.admission.resource_pressure() is not None

        def pending(self, active, slots):
            return [name for name in self.task_set if name not in active and name not in files][:slots]

        async def inspect(self, event: PackageEvent):
            assert self.algorithm.window == self.configuration()
            package = await asyncio.to_thread(distribution, event.name)
            files[event.name] = len(package.files)

    class Limits:
        initial = 1
        refill = None

        def active(self, tracked):
            return tracked

        def update_limits(self, config):
            self.window = config

        def capacity(self, tracked, window):
            return tracked, min(self.window, window) - tracked

        async def first_batch(self, ids, slots, pending):
            return ids[:slots]

    files = {}
    slots = {}
    names = ("Django", "asgiref", "sqlparse")
    runner = Packages(names, task_set_id="packages", abort_event=InventoryAbortEvent, admission=ResourceAdmission(), slots=slots)
    runner.bus.on(PackageEvent, runner.inspect)
    runner.algorithm = Limits()
    runner.max_concurrent_tasks = runner.configuration()
    return runner, files, slots


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("explicit", [False, True])
@pytest.mark.parametrize("takeover", [False, True])
def test_package_task_set_records_files_and_closes_report(tmp_path, explicit, takeover, package_task_set):
    runner, files, slots = package_task_set
    names = runner.task_set
    report = tmp_path / "packages.txt"
    output = report.open("w")

    async def execute(event: InventoryEvent):
        await runner.run_batch(event, runner.task_set, runner.configuration(), explicit=explicit, first=[])
        records = await runner.bus.filter(PackageEvent, child_of=event, past=True, future=False)
        assert sorted(item.name for item in records) == sorted(names)
        assert all(item.event_parent_id == event.event_id and item.event_completed_at for item in records)

    async def stop(event: WorkerStopEvent):
        output.writelines(f"{name} {files[name]}\n" for name in sorted(files))

    async def close(event: WorkerCleanupEvent):
        output.close()

    row = Package.objects.create(name="Django")
    assert row.claim_processing_lock(lock_seconds=30, refresh=True)
    owner = Package.objects.filter(pk=row.pk, status="queued")
    published = report.with_suffix(".ready")

    async def finish(event: TaskSetReleaseEvent):
        assert output.closed
        if takeover:
            # Lose the lease during an awaited release step. Only the new
            # owner may publish a report after the heartbeat observes this.
            try:
                await owner.aupdate(status="completed", retry_at=None)
            finally:
                # The async ORM uses its own connection on the shared executor.
                await sync_to_async(connections.close_all)()
            assert await asyncio.to_thread(lost.wait, 5)

    async def publish(event: TaskSetReleaseEvent):
        if not claim_lost():
            published.hardlink_to(report)

    runner.bus.on(InventoryEvent, execute)
    runner.bus.on(WorkerStopEvent, stop)
    runner.bus.on(WorkerCleanupEvent, close)
    runner.bus.on(TaskSetReleaseEvent, finish)
    runner.bus.on(TaskSetReleaseEvent, publish)

    def run():
        runner.run_task_set()

    if takeover:
        with pytest.raises(RuntimeError, match="lost ownership"):
            with renew_process_claim(owner, name="inventory", interval=0.1, lost_message="lost ownership") as lost:
                run()
        assert not published.exists()
    else:
        run()
        assert published.samefile(report)
    assert output.closed and not slots and not runner.tasks
    assert report.read_text().splitlines() == [f"{name} {len(distribution(name).files)}" for name in sorted(names)]


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("failure", ["load", "execute", "close", "cancel", "abort"])
def test_package_task_set_releases_claim_after_errors(tmp_path, package_task_set, failure):
    import signal

    runner, _, slots = package_task_set
    row = Package.objects.create(name="Django")
    assert row.claim_processing_lock(lock_seconds=30, refresh=True)
    report = tmp_path / "packages.txt"
    output = report.open("w")
    published = report.with_suffix(".ready")
    published.touch()

    async def load(event: WorkerStartEvent):
        if failure == "load":
            report.with_suffix(".in").read_text().splitlines()

    async def execute(event: InventoryEvent):
        if failure == "execute":
            report.with_suffix(".in").read_text().splitlines()
        if failure == "abort":
            await event.emit(InventoryAbortEvent(user_initiated=True))
        if failure == "cancel":
            runner.shutdown(signal.SIGTERM, daemon=True)
        await runner.run_batch(event, runner.task_set, runner.configuration(), explicit=True, first=[])

    async def stop(event: WorkerStopEvent):
        output.flush()

    async def close(event: WorkerCleanupEvent):
        output.close()
        # A previous report already occupies the destination. Retrying
        # shutdown would flush a closed stream and mask the original error.
        published.hardlink_to(report)

    async def cleanup(event: TaskSetCleanupEvent):
        report.unlink()

    async def release_lock(event: TaskSetReleaseEvent):
        report.with_suffix(".lock").unlink()

    async def release(event: TaskSetReleaseEvent):
        try:
            await Package.objects.filter(pk=row.pk, retry_at=row.retry_at).aupdate(retry_at=None)
        finally:
            await sync_to_async(connections.close_all)()

    expected = {
        "load": FileNotFoundError,
        "execute": FileNotFoundError,
        "close": FileExistsError,
        "cancel": asyncio.CancelledError,
        "abort": KeyboardInterrupt,
    }
    runner.bus.on(WorkerStartEvent, load)
    runner.bus.on(InventoryEvent, execute)
    runner.bus.on(WorkerStopEvent, stop)
    runner.bus.on(WorkerCleanupEvent, close)
    runner.bus.on(TaskSetCleanupEvent, cleanup)
    runner.bus.on(TaskSetReleaseEvent, release_lock)
    runner.bus.on(TaskSetReleaseEvent, release)
    with pytest.raises(expected[failure]) as exc:
        runner.run_task_set()
    assert output.closed and not report.exists() and not slots and not runner.tasks
    row.refresh_from_db()
    assert row.retry_at is None
    assert len(exc.value.__notes__) == (1 if failure == "close" else 2)
    assert "FileNotFoundError" in exc.value.__notes__[-1]
    if failure != "close":
        assert "FileExistsError" in exc.value.__notes__[0]
