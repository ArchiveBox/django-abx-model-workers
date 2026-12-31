# django-model-workers

[![Tests](https://github.com/ArchiveBox/django-model-workers/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/ArchiveBox/django-model-workers/actions/workflows/tests.yml)
![Django 5.2+](https://img.shields.io/badge/Django-5.2%2B-0C4B33?logo=django&logoColor=white)
![Python 3.13+](https://img.shields.io/badge/Python-3.13%2B-306998?logo=python&logoColor=white)

⚙️ **Use Django model rows as a background job queue.** A worker is a process that picks up due rows and runs your code. Keep the work, its status and its next retry together in SQLite or PostgreSQL, without operating a separate message broker.

- **Import files** in small batches and resume a directory scan from its last checkpoint.
- **Generate reports** outside a web request. Pause or resume individual jobs from the Django shell.
- **Refresh an inventory** with several workers. A database update decides which worker gets each row.

![A scanner queues four installed Python packages for inspection](https://raw.githubusercontent.com/ArchiveBox/django-model-workers/main/docs/images/scanner.png)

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

![The worker finishes three packages while Django is paused, then resumes Django](https://raw.githubusercontent.com/ArchiveBox/django-model-workers/main/docs/images/pause.png)

🔎 **Discovery** · [Scanner](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/scanner.py) shares a budget across scan functions and saves a JSON checkpoint between passes. [See the inventory model, scanner and worker together](https://github.com/ArchiveBox/django-model-workers/blob/main/tests/inventory/models.py).

⚡ **Concurrency** · [TaskRunner](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/runner.py) tracks asynchronous tasks by ID, waits for completions and refills available slots. [ResourceAdmission](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/resource_admission.py) estimates how many tasks fit using CPU capacity, available memory and measured child process usage.

![Installed versions and file counts after all four jobs finish](https://raw.githubusercontent.com/ArchiveBox/django-model-workers/main/docs/images/finished.png)

[Django queries](https://docs.djangoproject.com/en/5.2/topics/db/queries/) · [Database transactions](https://docs.djangoproject.com/en/5.2/topics/db/transactions/) · [psutil](https://pypi.org/project/psutil/) · Celery ([GitHub](https://github.com/celery/celery), [PyPI](https://pypi.org/project/celery/)) · [Worker loop](https://github.com/ArchiveBox/ArchiveBox/blob/dev/archivebox/workers/runner.py) · [Scan functions](https://github.com/ArchiveBox/ArchiveBox/blob/dev/archivebox/core/rescan.py) · [Queue models](https://github.com/ArchiveBox/ArchiveBox/blob/dev/archivebox/workers/models.py)

## API Reference

[Worker and log pages](#worker-and-log-pages) · [`WorkerApplication`](#workerapplication) · [`renew_process_claim`](#renew_process_claim) · [`GroupRunner`](#grouprunner) · [`run_next_job`](#run_next_job) · [`ModelWithQueue`](#modelwithqueue) · [`JobQueue`](#jobqueue) · [`RequestActivity`](#requestactivity) · [`ResourceAdmission`](#resourceadmission) · [`TaskRunner`](#taskrunner) · [`Scanner`](#scanner) · [`run_pending`](#run_pending) · [`ModelQueue`](#modelqueue) · [`Scheduler`](#scheduler) · [`BackgroundJob`](#backgroundjob) · [`WorkerViews`](#workerviews)

### Worker and log pages

Create one `WorkerViews` instance and register its four views with `django-admin-data-views`.
Choose the route prefixes in your admin settings. For example, with `workers/` and `logs/`
the [views](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/views.py) handle these requests.

#### `GET workers/`

`worker_list_view` reads the current Supervisor status and links process IDs to their records
and log files. When Supervisor is stopped, the table is empty.

#### `GET workers/<str:key>/`

`worker_detail_view` reads the named worker’s configuration, uptime and recent output.
Use the manager name as `key` to inspect Supervisor itself.

#### `GET logs/`

`log_list_view` lists `.log` files in the configured directory, newest first.
It reads the last nonempty line from the final kilobyte of each file.

#### `GET logs/<str:key>/`

`log_detail_view` reads the selected file’s size, last 20 lines and up to 100 KB of recent text.
Workers write the logs. The view reads them after your `protect` decorator grants access.

### `WorkerApplication`

[`from django_model_workers.asgi import WorkerApplication`](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/asgi.py#L13)

Subclass this for each server worker. At startup the server calls `load()` to create the application. The worker
samples available resources and adjusts the application’s request limit while it runs. At shutdown it stops
sampling and calls `shutdown()`.

`WorkerApplication()`

### `renew_process_claim`

[`from django_model_workers.claims import renew_process_claim`](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/claims.py#L51)

Wrap a long job in this context manager to keep its reservation active. A background thread extends the deadline
on the database row until the block ends. It sets the returned event if another process takes ownership.

```python
renew_process_claim(
    owner, *, name, process=None, read_only=None, interval=10,
    lost_message=None,
)
```

### `GroupRunner`

[`from django_model_workers.groups import GroupRunner`](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/groups.py#L54)

Create one runner for a parent and its jobs. Your subclass supplies settings with `configuration()` and
`limits()`, picks job IDs with `pending()`, and starts them with `enqueue()`. The runner tracks active IDs and
releases its share of the available slots on exit. Implement `defer()` to decide when busy workers should retry.

`GroupRunner(group, *, group_id, admission, slots=None)`

#### `GroupRunner.run_services`

Load state, execute the work, stop producers and close resources. Pass a context manager factory as `progress`
to keep a display open until pending writes finish.

```python
async run_services(
    *, load, execute, stop, close, flush=None, finalize=None, progress=None,
    on_admission=None, claimed=None,
)
```

#### `GroupRunner.services`

Start background coroutines for the duration of an `async with` block. Cancel and await them on exit.

`async services(*services: Coroutine[Any, Any, None])`

### `run_next_job`

[`from django_model_workers.jobs import run_next_job`](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/jobs.py#L10)

Call during a scheduling pass to launch one queued command. The worker reserves the row, checks the command
against your registry and starts a child process. The child records the result. Invalid commands and launch
failures mark the row as failed.

```python
run_next_job(
    jobs, *, running, registry, prepare, cwd, scan_command=None,
    invalid_request='Invalid worker request.',
)
```

### `ModelWithQueue`

[`from django_model_workers.models import ModelWithQueue`](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/models.py#L25)

Inherit from this abstract Django model to turn each new row into a queued job.

- `status` · `CharField` with `queued`, `started`, `paused` and `sealed` by default.
- `retry_at` · `DateTimeField` set to now on creation. A worker moves it forward to reserve the job.
- `modified_at` · `DateTimeField` updated on save and when a worker claims the job.

A worker picks a row with [`get_queue()`](#modelwithqueueget_queue), calls [`claim_processing_lock()`](#modelwithqueueclaim_processing_lock) and saves the result with
[`update_and_requeue()`](#modelwithqueueupdate_and_requeue). Your app can [`pause()`](#modelwithqueuepause) or [`resume()`](#modelwithqueueresume) a job between attempts.

#### `ModelWithQueue.pause`

Stop a job from becoming due until it is resumed. Return `False` if it cannot be paused. With `save=False`,
change only the Python object.

`pause(*, save: bool = True) -> bool`

#### `ModelWithQueue.resume`

Put a paused job back in the queue for the given time, or immediately if `when` is omitted. Return whether the
change succeeded.

`resume(*, when: datetime | None = None, save: bool = True) -> bool`

#### `ModelWithQueue.update_and_requeue`

Save changes only if the stored retry deadline still matches this row. Pass `retry_at=None` to finish or a
future time to retry. A failed update returns `False`.

`update_and_requeue(*, refresh: bool = True, **kwargs: Any) -> bool`

#### `ModelWithQueue.get_queue`

Return rows whose retry time has arrived, earliest first. Selecting a row leaves it available to other workers.

`get_queue()`

#### `ModelWithQueue.claim_processing_lock`

Reserve a due job for 60 seconds by default. Start work only if this returns `True`. Another worker can retry
after the deadline if the first one stops.

`claim_processing_lock(lock_seconds: int = ACTIVE_STATE_LEASE_SECONDS) -> bool`

### `JobQueue`

[`from django_model_workers.progress import JobQueue`](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/progress.py#L16)

Create one queue for the job types shown together. Workers call `report()` as counts change. Each report
replaces the last sample in the cache or on the process record. The display calls `rows()` to group those
samples by operation.

`JobQueue(registry, process, query, count, resuming, cache='default', prefix='job')`

### `RequestActivity`

[`from django_model_workers.request_activity import RequestActivity`](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/request_activity.py#L30)

Wrap the server application with `observe()` at startup. As requests arrive, send responses and finish cleanup,
the wrapper updates in-memory counts for each request group. Read `counts()` to see where requests are waiting.

`RequestActivity(*, families, classify, key, timeout_key, exclude=(), fixed=())`

### `ResourceAdmission`

[`from django_model_workers.resource_admission import ResourceAdmission`](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/resource_admission.py#L144)

Share one instance across batches of work. [`TaskRunner`](#taskrunner) records the memory cost of completed jobs here. Before
starting more jobs, the runner combines that estimate with current memory and CPU limits to decide how many can
run together.

`ResourceAdmission()`

### `TaskRunner`

[`from django_model_workers.runner import TaskRunner`](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/runner.py#L16)

Create one runner for a batch of asynchronous jobs. [`start_task()`](#taskrunnerstart_task) records each running task by ID.
[`wait_for_tasks()`](#taskrunnerwait_for_tasks) removes finished tasks and calls your `refill()` method when there is room for more work.

`TaskRunner(admission: ResourceAdmission | None = None)`

#### `TaskRunner.start_task`

Start one coroutine and track it by ID. Return the new task, or `None` if that ID is already running.

`async start_task(task_id, run, *, context=None)`

#### `TaskRunner.stop_tasks`

Allow running tasks up to five seconds to finish, then cancel any still running. An abort skips the wait.

`async stop_tasks() -> None`

#### `TaskRunner.wait_for_tasks`

Wait for work to finish, calling `refill()` as slots open. Return `True` when the queue is drained. Task
failures are raised after other active tasks finish.

`async wait_for_tasks(*, refill: Callable[[], Awaitable[None]] | None = None) -> bool`

### `Scanner`

[`from django_model_workers.scanner import Scanner`](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/scanner.py#L38)

Create one scanner per checkpoint file. Each pass gives your scan functions the previous state and a shared work
budget. They update the state and report how much work they did. The scanner saves the new state as JSON so the
next pass can continue where it stopped.

```python
Scanner(
    checkpoint, scans, *, interval=1800, budget=20, settle_seconds=3600,
    admission=None, target=None, previous_jobs=None, exited='exited',
    recent=None, recent_key='recent', close=None, operation=nullcontext, name='rescan',
)
```

#### `Scanner.start`

Start a background scan unless the previous one is still running.

`start(config=None, state=None, *, history=True)`

### `run_pending`

[`from django_model_workers.scheduler import run_pending`](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/scheduler.py#L97)

Call this to start a worker. Each pass calls `run_next` to claim and process one job. By default the worker
exits when no job is available. Set `daemon=True` to keep waiting for new jobs. Pass a [`Scheduler`](#scheduler) to check
several queues in order.

```python
run_pending(
    run_next, *, daemon=False, idle_seconds=2.0, check_shutdown=None,
    read_only=None, recover=None, scanner=None, config=None, optimize=None,
    next_delay=None, wait=None, operation=nullcontext,
)
```

### `ModelQueue`

[`from django_model_workers.scheduler import ModelQueue`](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/scheduler.py#L173)

Create one queue per model and handler. On each [`run_due()`](#modelqueuerun_due) call, the queue selects a due row and reloads it.
Your handler must claim the row before doing work, save the outcome and return whether it handled the job.

`ModelQueue(model, process, select=first_due_id, owned=None)`

#### `ModelQueue.run_due`

Select one due job, reload it from the database and pass it to the handler if allowed.

`run_due(queryset, *, allowed=None, **selection)`

### `Scheduler`

[`from django_model_workers.scheduler import Scheduler`](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/scheduler.py#L205)

Check queues in the supplied order. Run `before` callbacks each pass and `idle` callbacks when no queue does
work. Pass the scheduler to [`run_pending()`](#run_pending).

`Scheduler(queues, before=(), idle=())`

### `BackgroundJob`

[`from django_model_workers.scheduler import BackgroundJob`](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/scheduler.py#L225)

Keep one instance per recurring job. Call `start()` on each pass. It checks for pending work since the previous
start time, remembers the new start time and runs one batch in a thread. Calls during an active batch leave it
running.

`BackgroundJob(name: str)`

### `WorkerViews`

[`from django_model_workers.views import WorkerViews`](https://github.com/ArchiveBox/django-model-workers/blob/main/django_model_workers/views.py#L69)

Create these views when registering the worker and log pages in Django admin. On each request the supplied
access check runs before the view reads Supervisor status, process records or log files.

```python
WorkerViews(
    *, protect, logs, parse_date, supervisor, worker, config_file, processes,
    process_url, log_url, command, manager, manager_log, startup_marker,
)
```
