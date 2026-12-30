# django-model-workers

[![Tests](https://github.com/ArchiveBox/django-model-workers/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/ArchiveBox/django-model-workers/actions/workflows/tests.yml)
![Django 5.2+](https://img.shields.io/badge/Django-5.2%2B-0C4B33?logo=django&logoColor=white)
![Python 3.13+](https://img.shields.io/badge/Python-3.13%2B-306998?logo=python&logoColor=white)

⚙️ **Use Django model rows as a background job queue.** A worker is a process that picks up due rows and runs your code. Keep the work, its status and its next retry together in SQLite or PostgreSQL, without operating a separate message broker.

- **Import files** in small batches and resume a directory scan from its last checkpoint.
- **Generate reports** outside a web request. Pause or resume individual jobs from the Django shell.
- **Refresh an inventory** with several workers. A database update decides which worker gets each row.

![A scanner queues four installed Python packages for inspection](docs/images/scanner.png)

1. **Install**

   ```sh
   uv add git+https://github.com/ArchiveBox/django-model-workers.git
   ```

2. **Define a job in your app, e.g. `inventory/models.py`**

   ```python
   from django.db import models
   from django_model_workers.models import ModelWithQueue


   class Package(ModelWithQueue):
       name = models.CharField(max_length=200, unique=True)
       version = models.CharField(max_length=100, blank=True)
   ```

   ```sh
   uv run python manage.py makemigrations
   uv run python manage.py migrate
   uv run python manage.py shell
   ```

3. **Queue a row and run the worker in the shell**

   ```python
   from importlib.metadata import version
   from django_model_workers.scheduler import run_pending
   from inventory.models import Package


   def run_next():
       row = Package.get_queue().first()
       if row is None:
           return False
       if row.claim_processing_lock():
           row.update_and_requeue(version=version(row.name), status="sealed", retry_at=None)
       return True


   Package.objects.create(name="Django")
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
    D -->|finish| E[Sealed]
```

- **Claims** · `claim_processing_lock()` reserves the row for 60 seconds by moving `retry_at` into the future. If the worker stops, another can try after the deadline. Make repeated attempts safe for any side effects.
- **Completion** · `update_and_requeue()` checks that the worker still owns the same deadline. Set `retry_at=None` to leave the queue. The default final status is `sealed`.
- **Scheduling** · `run_pending(run_next)` stops when `run_next()` returns false. Pass `daemon=True` to keep checking for work.

![The worker finishes three packages while Django is paused, then resumes Django](docs/images/pause.png)

🔎 **Discovery** · [Scanner](django_model_workers/scanner.py) shares a budget across scan functions and saves a JSON checkpoint between passes. [See the inventory model, scanner and worker together](tests/inventory/models.py).

⚡ **Concurrency** · [TaskRunner](django_model_workers/runner.py) tracks asynchronous tasks by ID, waits for completions and refills available slots. [ResourceAdmission](django_model_workers/resource_admission.py) estimates how many tasks fit using CPU capacity, available memory and measured child process usage.

![Installed versions and file counts after all four jobs finish](docs/images/finished.png)

[Django queries](https://docs.djangoproject.com/en/5.2/topics/db/queries/) · [Database transactions](https://docs.djangoproject.com/en/5.2/topics/db/transactions/) · [psutil](https://pypi.org/project/psutil/) · Celery ([GitHub](https://github.com/celery/celery), [PyPI](https://pypi.org/project/celery/)) · [Worker loop](https://github.com/ArchiveBox/ArchiveBox/blob/dev/archivebox/workers/runner.py) · [Scan functions](https://github.com/ArchiveBox/ArchiveBox/blob/dev/archivebox/core/rescan.py) · [Queue models](https://github.com/ArchiveBox/ArchiveBox/blob/dev/archivebox/workers/models.py)
