# django-abx-model-workers

[![Tests](https://github.com/ArchiveBox/django-abx-model-workers/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/ArchiveBox/django-abx-model-workers/actions/workflows/tests.yml)
![Django 5.2+](https://img.shields.io/badge/Django-5.2%2B-0C4B33?logo=django&logoColor=white)
![Python 3.13+](https://img.shields.io/badge/Python-3.13%2B-306998?logo=python&logoColor=white)

⚙️ **Run background jobs using Django’s existing database as the queue.**

- Schedule, pause and resume jobs.
- Retry interrupted jobs and resume work from saved progress.
- Distribute work across machines.
- Limit parallel tasks based on available resources.
- Check worker logs in Django admin and show live progress on a web page.

![A scanner queues four installed Python packages for inspection](https://raw.githubusercontent.com/ArchiveBox/django-abx-model-workers/main/docs/images/scanner.png)

1. **Install**

   ```sh
   uv add git+https://github.com/ArchiveBox/django-abx-model-workers.git
   ```

2. **Job model** · `inventory/models.py`

   ```python
   from django.db import models
   from django_abx_model_workers.models import ModelWithQueue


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
   from django_abx_model_workers.scheduler import run_pending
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

- **Claims** · `claim_processing_lock()` reserves a job for 60 seconds. Another worker can retry it after that.
- **Completion** · `update_and_requeue()` checks ownership before saving the result. Set `retry_at=None` to remove the job from the queue.
- **Scheduling** · `daemon=True` keeps the worker running between jobs.

![The worker finishes three packages while Django is paused, then resumes Django](https://raw.githubusercontent.com/ArchiveBox/django-abx-model-workers/main/docs/images/pause.png)

🔎 **Large imports** · [Scan files in batches](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scanner.py) and resume from the last saved position. [See the inventory model, scanner and worker together](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/tests/inventory/models.py).

⚡ **Concurrency** · [TaskRunner](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/runner.py) starts new work as tasks finish. [ResourceAdmission](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/resource_admission.py) limits parallel work according to available CPU and memory.

![Installed versions and file counts after all four jobs finish](https://raw.githubusercontent.com/ArchiveBox/django-abx-model-workers/main/docs/images/finished.png)

[Django queries](https://docs.djangoproject.com/en/5.2/topics/db/queries/) · [Database transactions](https://docs.djangoproject.com/en/5.2/topics/db/transactions/) · [psutil](https://pypi.org/project/psutil/) · Celery ([GitHub](https://github.com/celery/celery), [PyPI](https://pypi.org/project/celery/)) · [Worker loop](https://github.com/ArchiveBox/ArchiveBox/blob/dev/archivebox/workers/runner.py) · [Scan functions](https://github.com/ArchiveBox/ArchiveBox/blob/dev/archivebox/core/rescan.py) · [Queue models](https://github.com/ArchiveBox/ArchiveBox/blob/dev/archivebox/workers/models.py)

## API Reference

- **[Schedule jobs from several models](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scheduler.py).** Give each model a `ModelQueue` with a handler that claims the row and saves its result. `Scheduler` checks queues in order and runs maintenance between jobs. `Periodic` sets the interval and `Retention` deletes expired rows in batches.
- **[Pause or retry a job](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/models.py).** Call `row.pause()` to take the row out of the queue and `row.resume(when=...)` to schedule its return. Use [`renew_process_claim()`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/claims.py) to extend a reservation during a long command.
- **[Run several tasks at once](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/runner.py).** `TaskRunner` tracks each task by ID. Emit `TaskStopEvent` on the runner’s bus to stop one active task, or let an operator choose **abort**, **retry** or **skip** after an interruption.
- **[Distribute work](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/queues.py).** Use `QueuePolicy` and `TaskSetQueue` to restrict jobs to eligible machines and skip task sets that another worker has claimed. [Recover unfinished task sets and tasks](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/tests/test_queues.py) after a restart.
- **[Run queued commands](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/jobs.py).** `run_next_job()` checks the requested command against the registered commands before launching a child process. An unknown command or a failed launch marks the request as failed.

To report queue counts once a minute while the worker above runs continuously, pass a scheduler to `run_pending()`.

```python
import logging
from django_abx_model_workers.scheduler import Periodic, Scheduler


def report_counts():
    logging.getLogger("inventory").info("Package queue %s", Package.status_counts())


worker = Scheduler(queues=[run_next], before=[Periodic(60, [report_counts])])
run_pending(worker, daemon=True)
```

### `TaskSetRunner`

[TaskSetRunner](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/task_sets.py) coordinates related tasks, such as one import with a job per file. [Example subclass](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/tests/test_workers.py#L232-L342)

1. Pass the application’s abort event class as `abort_event`. Supply settings and limits in `configuration()` and `limits()`.
2. Choose task IDs in `pending()` and decide when busy workers should retry in `defer()`. Return the application’s abxbus event for each admitted task from `task_event()`.
3. Register services for [worker and task set events](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/events.py) before calling `run_task_set()`. Load state on `WorkerStartEvent` and call `run_batch()` from the handler for the event returned by `task_set_event()`. `TaskSetCleanupEvent` always runs. Check ownership before each write on `TaskSetReleaseEvent`.

### Worker and log pages

1. Install the `admin` extra and [register the four views](https://github.com/ArchiveBox/ArchiveBox/blob/dev/archivebox/config/views.py) with [django-admin-data-views](https://pypi.org/project/django-admin-data-views/).
2. Configure [WorkerViews](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/views.py) with an access decorator, log directory and a source providing `workers()` and `worker(key, *, max_bytes)`. [Supervisor integration](https://github.com/ArchiveBox/django-supervisord-takeover)

- **Workers** · Check state, process ID, uptime, command and exit status. Open a worker for its configuration and recent output.
- **Logs** · Browse files by date, see the latest message from each and open a file to read recent lines.
- **Web requests** · [WorkerApplication](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/asgi.py) adjusts the ASGI request limit as available resources change.

### `JobQueue`

[JobQueue](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/progress.py) collects progress from several workers. Call `report()` when counts change and `rows()` to display the latest totals by operation.

With [django-live-progress](https://github.com/ArchiveBox/django-live-progress), the [optional integration](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/live.py) shows these details.

- Whether a local or remote worker is running and how many waiting and active jobs the viewer can access.
- Whether a task is active, waiting for a retry or past its deadline.
- CPU and memory usage over time.
