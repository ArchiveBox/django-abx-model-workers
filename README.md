# django-model-workers

[![Tests](https://github.com/ArchiveBox/django-model-workers/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/ArchiveBox/django-model-workers/actions/workflows/tests.yml)
![Django 5.2+](https://img.shields.io/badge/Django-5.2%2B-0C4B33?logo=django&logoColor=white)
![Python 3.13+](https://img.shields.io/badge/Python-3.13%2B-306998?logo=python&logoColor=white)

⚙️ **Use Django model rows as a background job queue.** A worker is a process that picks up due rows and runs your code. Keep the work, its status and its next retry together in SQLite or PostgreSQL, without operating a separate message broker.

- **Resume interrupted work.** A worker reserves each job until a deadline. If it exits, another worker can pick up the job when the deadline passes.
- **Process large imports in stages.** Scan a few files at a time, save your place and run tasks for each import in the order you choose.
- **Share work across machines.** Choose which machines can run a job. Skip groups another worker owns and recover unfinished tasks after a restart.
- **Keep web requests responsive.** Limit parallel work as CPU, memory or disk pressure rises. Let running jobs finish as the limit falls.
- **Schedule recurring work.** Check for due reports or expire old records between batches. Pause and resume individual jobs.
- **See what’s running.** Add worker and log pages to Django admin or show task progress, queue counts and resource use on a page.

![A scanner queues four installed Python packages for inspection](https://raw.githubusercontent.com/ArchiveBox/django-model-workers/main/docs/images/scanner.png)

1. **Install**

   ```sh
   uv add git+https://github.com/ArchiveBox/django-model-workers.git
   ```

2. **Job model** · `inventory/models.py`

   ```python
   from django.db import models
   from django_model_workers.models import ModelWithQueue


   class Package(ModelWithQueue):
       name = models.CharField(max_length=200, unique=True)
       version = models.CharField(max_length=100, blank=True)
       files = models.PositiveIntegerField(default=0)
   ```

   ```sh
   uv run python manage.py makemigrations
   uv run python manage.py migrate
   uv run python manage.py shell
   ```

3. **Queue a row and run the worker in the shell**

   ```python
   from importlib.metadata import distribution
   from django_model_workers.scheduler import run_pending
   from inventory.models import Package


   def run_next():
       row = Package.get_queue().first()
       if row is None:
           return False
       if row.claim_processing_lock():
           package = distribution(row.name)
           row.update_and_requeue(
               version=package.version,
               files=len(package.files or ()),
               status="completed",
               retry_at=None,
           )
       return True


   Package.objects.get_or_create(name="Django")
   run_pending(run_next)
   Package.status_counts()
   ```

```mermaid
flowchart LR
    A[New row] --> B[Queued]
    B -->|pause| C[Paused]
    C -->|resume| B
    B -->|claim| D[Worker]
    D -->|retry due| B
    D -->|finish| E[Completed]
```

- **Claims** · `claim_processing_lock()` reserves the row for 60 seconds by moving `retry_at` into the future. If the worker stops, another can try after the deadline. Make repeated attempts safe for any side effects.
- **Completion** · `update_and_requeue()` checks that the worker still owns the same deadline. Set `retry_at=None` to leave the queue. The default final status is `completed`.
- **Scheduling** · `run_pending(run_next)` stops when `run_next()` returns false. Pass `daemon=True` to keep checking for work.

![The worker finishes three packages while Django is paused, then resumes Django](https://raw.githubusercontent.com/ArchiveBox/django-model-workers/main/docs/images/pause.png)

🔎 **Discovery** · [Scanner](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/scanner.py) shares a budget across scan functions and saves a JSON checkpoint between passes. [See the inventory model, scanner and worker together](https://github.com/ArchiveBox/django-model-workers/blob/main/tests/inventory/models.py).

⚡ **Concurrency** · [TaskRunner](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/runner.py) tracks asynchronous tasks by ID, waits for completions and refills available slots. [ResourceAdmission](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/resource_admission.py) estimates how many tasks fit using CPU capacity, available memory and measured child process usage.

![Installed versions and file counts after all four jobs finish](https://raw.githubusercontent.com/ArchiveBox/django-model-workers/main/docs/images/finished.png)

[Django queries](https://docs.djangoproject.com/en/5.2/topics/db/queries/) · [Database transactions](https://docs.djangoproject.com/en/5.2/topics/db/transactions/) · [psutil](https://pypi.org/project/psutil/) · Celery ([GitHub](https://github.com/celery/celery), [PyPI](https://pypi.org/project/celery/)) · [Worker loop](https://github.com/ArchiveBox/ArchiveBox/blob/dev/archivebox/workers/runner.py) · [Scan functions](https://github.com/ArchiveBox/ArchiveBox/blob/dev/archivebox/core/rescan.py) · [Queue models](https://github.com/ArchiveBox/ArchiveBox/blob/dev/archivebox/workers/models.py)

## API Reference

- **[Schedule jobs from several models](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/scheduler.py).** Give each model a `ModelQueue` with a handler that claims the row and saves its result. `Scheduler` checks queues in order and runs maintenance between jobs. `Periodic` sets the interval and `Retention` deletes expired rows in batches.
- **[Pause or retry a job](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/models.py).** Call `row.pause()` to take the row out of the queue and `row.resume(when=...)` to schedule its return. Use [`renew_process_claim()`](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/claims.py) to extend a reservation during a long command.
- **[Run several tasks at once](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/runner.py).** `TaskRunner` tracks each task by ID. Request a stop with `stop_task()` or let an operator choose **abort**, **retry** or **skip** after an interruption.
- **[Distribute work](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/queues.py).** `QueuePolicy` and `GroupQueue` select due tasks, respect machine affinity and skip groups claimed elsewhere. [Recover unfinished groups and tasks](https://github.com/ArchiveBox/django-model-workers/blob/main/tests/test_queues.py) after a restart.
- **[Run queued commands](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/jobs.py).** `run_next_job()` checks the requested command against your registry before launching a child process. An unknown command or a failed launch marks the request as failed.

To report queue counts once a minute while the worker above runs continuously, pass a scheduler to `run_pending()`.

```python
import logging
from django_model_workers.scheduler import Periodic, Scheduler


def report_counts():
    logging.getLogger("inventory").info("Package queue %s", Package.status_counts())


worker = Scheduler(queues=[run_next], before=[Periodic(60, [report_counts])])
run_pending(worker, daemon=True)
```

### `GroupRunner`

[GroupRunner](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/groups.py) coordinates related tasks, such as one import with a job per file. [Example subclass](https://github.com/ArchiveBox/django-model-workers/blob/main/tests/test_workers.py#L218-L315)

1. Supply settings and limits in `configuration()` and `limits()`.
2. Choose task IDs in `pending()`, start them in `enqueue()` and decide when busy workers should retry in `defer()`.
3. Use `run_services()` to load state, run tasks, stop producers and flush pending writes before closing resources. `cleanup` always runs. `release` runs while the worker still owns the claim.

### Worker and log pages

1. Install the `admin` extra and [register the four views](https://github.com/ArchiveBox/ArchiveBox/blob/dev/archivebox/config/views.py) with [django-admin-data-views](https://pypi.org/project/django-admin-data-views/).
2. Configure [WorkerViews](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/views.py) with an access decorator, log directory and a source providing `workers()` and `worker(key, *, max_bytes)`. [Supervisor integration](https://github.com/ArchiveBox/django-supervisord-takeover)

- **Workers** · Check state, process ID, uptime, command and exit status. Open a worker for its configuration and recent output.
- **Logs** · Browse files by date, see the latest message from each and open a file to read recent lines.
- **Web requests** · [WorkerApplication](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/asgi.py) adjusts the ASGI request limit as available resources change. [RequestActivity](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/request_activity.py) tracks requests by group from arrival through cleanup.

### `JobQueue`

[JobQueue](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/progress.py) collects progress from several workers. Call `report()` when counts change and `rows()` to display the latest totals by operation.

With [django-live-progress](https://github.com/ArchiveBox/django-live-progress), the [optional integration](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/live.py) shows these details.

- Whether a local or remote worker is running and how many waiting and active jobs the viewer can access.
- Whether a task is active, waiting for a retry or past its deadline.
- CPU and memory samples collected even when the progress page is closed.
