import asyncio
import socket
import sys
from contextlib import suppress
from datetime import timedelta
from threading import Event
from uuid import uuid4

import pytest
from django.core.cache import cache
from django.utils import timezone
from inventory.models import Package, find_packages

from django_abx_model_workers.live import QueueStatus, ResourceUsage, WorkerStatus, queue_status
from django_abx_model_workers.resource_admission import ResourceAdmission


@pytest.mark.django_db
def test_queue_status_and_task_lease():
    assert find_packages({}, 4, {}) == 4
    packages = list(Package.objects.order_by("pk"))
    running, expired, hidden, pending = packages
    for row in (running, expired, hidden):
        assert row.claim_processing_lock()
        assert row.update_and_requeue(status=Package.StatusChoices.STARTED, retry_at=row.retry_at)
    visible = Package.objects.exclude(pk=hidden.pk)
    counts = queue_status(
        visible,
        queued=Package.StatusChoices.QUEUED,
        started=Package.StatusChoices.STARTED,
        active_ids=lambda: (running.pk, running.pk, hidden.pk),
    )
    assert counts == QueueStatus(queued=1, active=1)
    now = timezone.now()
    status = WorkerStatus()
    assert status.task_state(str(pending.pk), started=False, retry_at=pending.retry_at, now=now) == "waiting"
    assert status.task_state(str(expired.pk), started=True, retry_at=expired.retry_at, now=now) == "waiting"
    assert status.task_state(str(expired.pk), started=True, retry_at=expired.retry_at, now=expired.retry_at) == "interrupted"


def test_resource_usage_for_running_process(tmp_path):
    async def serve():
        # Use a real child process and a private ephemeral listener. The worker
        # owns this process, so its resident memory belongs in this task set's sample.
        server = await asyncio.create_subprocess_exec(
            sys.executable,
            "-u",
            "-m",
            "http.server",
            "--bind",
            "127.0.0.1",
            "0",
            cwd=tmp_path,
            stdout=asyncio.subprocess.PIPE,
        )
        task_set_id = uuid4().hex
        task_id = str(server.pid)
        ready = Event()
        samples = {}
        sampler = ResourceUsage(
            cpu_capacity=ResourceAdmission.cpu_capacity,
            cache="default",
            prefix="live",
            samples=samples,
            limits=("port",),
            ready=ready,
        )
        status = WorkerStatus()
        sample_task = None
        try:
            line = (await server.stdout.readline()).decode()
            assert line.startswith("Serving HTTP on 127.0.0.1 port ")
            port = int(line.split(" port ")[1].split()[0])
            started = timezone.now()
            status.record(
                worker_id=str(server.pid), task_set_id=task_set_id, hostname=socket.gethostname(), task_id=task_id, started_at=started
            )
            assert status.started_at[task_id] == started
            assert status.worker_ids == {str(server.pid)}
            assert status.task_state(task_id, started=True, retry_at=None, now=timezone.now()) == "running"
            assert status.task_set_state(task_set_id, paused=False) == "running"
            assert status.task_set_state(task_set_id, paused=True) == "paused"
            sample_task = asyncio.create_task(sampler(task_set_id, {server.pid: server}, {"port": port}))
            assert await asyncio.to_thread(ready.wait, 10)
            sample = samples[task_set_id]
            assert sample["limits"] == {"port": port}
            assert sample["ram_bytes"] > 0
            assert sample["cpu_percent"] >= 0
            assert sampler.read(task_set_id, now=timezone.now(), remote=samples) == sample
            assert sampler.read(task_set_id, now=timezone.now() + timedelta(seconds=21), remote=samples) is None
        finally:
            if sample_task:
                sample_task.cancel()
                with suppress(asyncio.CancelledError):
                    await sample_task
            if server.returncode is None:
                server.terminate()
            await server.wait()
            cache.delete(f"live:{task_set_id}")
        assert task_set_id not in samples

    asyncio.run(serve())
