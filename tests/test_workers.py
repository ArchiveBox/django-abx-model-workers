import asyncio
from datetime import timedelta
from importlib.metadata import distribution, version
from threading import Event
from time import monotonic

import pytest
from django.utils import timezone
from inventory.models import Package, find_packages, run_next

from django_model_workers import RETRY_AT_MAX
from django_model_workers.claims import (
    after_lifecycle_locks,
    claim_lost,
    claim_scope,
    held_claims,
    lifecycle_lock,
    lifecycle_locks_held,
    renew_process_claim,
)
from django_model_workers.runner import TaskRunner
from django_model_workers.scanner import Scanner, read_checkpoint
from django_model_workers.scheduler import first_due_id, run_pending, wait_for_db_change


@pytest.mark.django_db(transaction=True)
def test_scanner_resumes_and_drains_queue(tmp_path):
    checkpoint = tmp_path / "packages.json"
    scanner = Scanner(checkpoint, lambda: [find_packages, find_packages], budget=2, interval=0)
    scanner.start()
    scanner.thread.join(timeout=10)
    assert not scanner.thread.is_alive()
    assert read_checkpoint(checkpoint)["offset"] == 2
    assert Package.get_queue().count() == 2
    scanner.start()
    scanner.thread.join(timeout=10)
    assert not scanner.thread.is_alive()
    assert read_checkpoint(checkpoint)["offset"] == 0
    assert Package.get_queue().count() == 4
    assert run_pending(run_next) == 0
    assert Package.status_counts() == dict(queued=0, started=0, paused=0, sealed=4)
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
    assert not stale.update_and_requeue(status="sealed", retry_at=None)
    assert stale.status == "queued"
    assert stale.retry_at == row.retry_at
    assert row.update_and_requeue(status="sealed", retry_at=None)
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
        owner.update(status="sealed", retry_at=None)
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

        async def inspect():
            result = await asyncio.to_thread(version, "Django")
            inspected.append(result)

        assert await runner.start_task("Django", inspect)
        assert await runner.start_task("Django", inspect) is None
        assert await runner.wait_for_tasks()
        assert not runner.tasks
        assert inspected == [version("Django")]

    asyncio.run(measure())


def test_wait_for_tasks_surfaces_already_failed_task(tmp_path):
    async def inspect():
        await asyncio.to_thread((tmp_path / "inventory.json").read_text)

    async def measure():
        runner = TaskRunner()
        task = await runner.start_task("inventory", inspect)
        await asyncio.wait([task])
        with pytest.raises(FileNotFoundError):
            await runner.wait_for_tasks()
        assert not runner.tasks

    asyncio.run(measure())


@pytest.mark.django_db(transaction=True)
def test_daemon_picks_up_a_scan_and_shuts_down(tmp_path):
    scanner = Scanner(tmp_path / "packages.json", lambda: [find_packages], budget=4)
    deadline = monotonic() + 20

    def check_shutdown():
        assert monotonic() < deadline
        if Package.objects.filter(status="sealed").count() == 4:
            raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        run_pending(run_next, daemon=True, idle_seconds=0.2, scanner=scanner, check_shutdown=check_shutdown)
    assert not Package.get_queue().exists()
    assert Package.objects.get(name="Django").version == version("Django")
