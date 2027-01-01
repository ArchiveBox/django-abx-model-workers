"""Claim and launch registered worker commands from a process queue."""

from datetime import timedelta

from django.utils import timezone

from . import ACTIVE_STATE_LEASE_SECONDS


def run_next_job(jobs, *, running, registry, prepare, cwd, scan_command=None, invalid_request="Invalid worker request.") -> None:
    """Call during a scheduling pass to launch one queued command. The worker reserves the row, checks the command
    against your registry and starts a child process. The child records the result. Invalid commands and launch
    failures mark the row as failed.
    """
    # The idle case needs just the indexed queue lookup. Consult running
    # commands and register a parent only when there is work to launch.
    if not jobs.exists():
        return
    runner = jobs.model.current()
    active_types = set(running().values_list("worker_type", flat=True))
    # Different worker types can run together. A second page of the same
    # operation must wait for its active subprocess to exit.
    jobs = jobs.exclude(worker_type__in=active_types)
    job = jobs.first()
    if job is None:
        return
    # A claimed but not yet launched row remains queued: the reaper must
    # never mistake the scheduler's PID for the child process.
    if not job.safe_update(
        {
            "retry_at": timezone.now() + timedelta(seconds=ACTIVE_STATE_LEASE_SECONDS),
            "machine_id": runner.machine_id,
            "parent_id": runner.pk,
            # Until the child records a real outcome, loss of its process must
            # not be interpreted as a successful job by the generic reaper.
            "exit_code": 1,
        },
        extra_filter={"status": jobs.model.StatusChoices.QUEUED, "retry_at__lte": timezone.now()},
    ):
        return

    try:
        registration = registry[job.worker_type]
        prefix = scan_command() if scan_command and registration.get("scan") else list(registration["command"])
        if job.cmd[: len(prefix)] != prefix:
            raise ValueError
        args = [*prefix, *registration["validate"](job.cmd[len(prefix) :])]
    except (TypeError, ValueError, AttributeError):
        job.stderr = invalid_request
        job.save(update_fields=["stderr"])
        job.mark_exited(exit_code=1)
        return

    # Build executable arguments from typed IDs, never run stored arbitrary
    # commands or environments. The children own their terminal result.
    prepare(job, registration, args)
    job.retry_at = None
    try:
        job.launch(background=True, cwd=str(cwd))
    except OSError as error:
        job.stderr = str(error)
        job.save(update_fields=["stderr"])
        job.mark_exited(exit_code=1)
