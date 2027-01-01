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

[Worker and log pages](#worker-and-log-pages)

- `asgi` · [`WorkerApplication`](#workerapplication)
- `claims` · [`renew_process_claim`](#renew_process_claim) · [`lifecycle_locks_held`](#lifecycle_locks_held) · [`after_lifecycle_locks`](#after_lifecycle_locks) · [`lifecycle_lock`](#lifecycle_lock) · [`claim_lost`](#claim_lost) · [`held_claims`](#held_claims) · [`claim_scope`](#claim_scope)
- `events` · [`TaskSetAdmissionEvent`](#tasksetadmissionevent) · [`TaskSetDeferredEvent`](#tasksetdeferredevent) · [`WorkerStartEvent`](#workerstartevent) · [`TaskStopEvent`](#taskstopevent) · [`WorkerStopEvent`](#workerstopevent) · [`WorkerFlushEvent`](#workerflushevent) · [`WorkerCleanupEvent`](#workercleanupevent) · [`TaskSetCleanupEvent`](#tasksetcleanupevent) · [`TaskSetReleaseEvent`](#tasksetreleaseevent)
- `jobs` · [`run_next_job`](#run_next_job)
- `live` · [`runner_status`](#runner_status) · [`queue_status`](#queue_status) · [`WorkerStatus`](#workerstatus) · [`ResourceUsage`](#resourceusage)
- `models` · [`ModelWithQueue`](#modelwithqueue)
- `progress` · [`JobQueue`](#jobqueue)
- `queues` · [`QueuePolicy`](#queuepolicy) · [`TaskSetQueue`](#tasksetqueue) · [`reconcile_task_set`](#reconcile_task_set) · [`recover_tasks`](#recover_tasks) · [`recover_task_sets`](#recover_task_sets)
- `resource_admission` · [`ResourceAdmission`](#resourceadmission)
- `runner` · [`AbortEvent`](#abortevent) · [`TaskPolicy`](#taskpolicy) · [`TaskRunner`](#taskrunner)
- `scanner` · [`read_checkpoint`](#read_checkpoint) · [`save_checkpoint`](#save_checkpoint) · [`Scanner`](#scanner)
- `scheduler` · [`notify_db_change`](#notify_db_change) · [`wait_for_db_change`](#wait_for_db_change) · [`first_due_id`](#first_due_id) · [`run_pending`](#run_pending) · [`ModelQueue`](#modelqueue) · [`Scheduler`](#scheduler) · [`BackgroundJob`](#backgroundjob) · [`dispatch_schedules`](#dispatch_schedules) · [`Periodic`](#periodic) · [`Retention`](#retention) · [`BackgroundService`](#backgroundservice) · [`dispatch`](#dispatch)
- `task_sets` · [`AdmissionOptions`](#admissionoptions) · [`TaskLimits`](#tasklimits) · [`TaskSetRunner`](#tasksetrunner)
- `views` · [`WorkerViews`](#workerviews)

### Worker and log pages

Create one `WorkerViews` instance and register its four views with `django-admin-data-views`.
Choose the route prefixes in your admin settings. For example, with `workers/` and `logs/`
the [views](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/views.py) handle these requests.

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

[`from django_abx_model_workers.asgi import WorkerApplication`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/asgi.py#L12)

Subclass this for each server worker. At startup the server calls `load()` to create the application. The worker
samples available resources and adjusts the application’s request limit while it runs. At shutdown it stops
sampling and calls `shutdown()`.

`WorkerApplication()`

### `renew_process_claim`

[`from django_abx_model_workers.claims import renew_process_claim`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/claims.py#L51)

Keep an existing reservation alive during a long job. Pass a queryset restricted to the owning
process and attempt. A thread checks every `interval` seconds and extends an unexpired claim to 60 seconds
from database time. Pass `process` to publish its latest `stdout` on the same write.

The context yields a `threading.Event`. Stop work when it is set. A missing or expired claim or a database
error stops renewal. While `read_only()` is true the thread checks expiry without writing. With
`lost_message`, [`claim_lost()`](#claim_lost) reports the loss and normal exit raises `RuntimeError` if the claim was lost.

```python
renew_process_claim(
    owner, *, name, process=None, read_only=None, interval=10,
    lost_message=None,
)
```

### `lifecycle_locks_held`

[`from django_abx_model_workers.claims import lifecycle_locks_held`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/claims.py#L95)

Check whether this thread is inside a [`lifecycle_lock()`](#lifecycle_lock) block.

`lifecycle_locks_held() -> bool`

### `after_lifecycle_locks`

[`from django_abx_model_workers.claims import after_lifecycle_locks`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/claims.py#L100)

Arrange for a callback to run when the current operation releases its locks. Return `False` if there is no lock
and the caller must run the callback itself.

`after_lifecycle_locks(callback: Callable[[], None]) -> bool`

### `lifecycle_lock`

[`from django_abx_model_workers.claims import lifecycle_lock`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/claims.py#L114)

Hold a local file lock while changing a job’s state. Nested calls with the same key reuse the lock.

`lifecycle_lock(key: str, lock_path: Path) -> Generator[None]`

### `claim_lost`

[`from django_abx_model_workers.claims import claim_lost`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/claims.py#L181)

Check reservations tracked by [`renew_process_claim()`](#renew_process_claim) with `lost_message` in the current context.

`claim_lost() -> bool`

### `held_claims`

[`from django_abx_model_workers.claims import held_claims`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/claims.py#L187)

Return the claim keys registered by the current context’s [`claim_scope()`](#claim_scope) blocks.

`held_claims() -> list[str]`

### `claim_scope`

[`from django_abx_model_workers.claims import claim_scope`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/claims.py#L193)

Yield whether the current operation already owns this claim.

`claim_scope(key: str) -> Generator[bool]`

### `TaskSetAdmissionEvent`

[`from django_abx_model_workers.events import TaskSetAdmissionEvent`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/events.py#L8)

The runner reserved capacity for `task_set_id`. Startup and the first task share this reservation.
Use this event to report admission. The runner checks for cancellation again before [`WorkerStartEvent`](#workerstartevent).

`TaskSetAdmissionEvent(*, task_set_id: str)`

### `TaskSetDeferredEvent`

[`from django_abx_model_workers.events import TaskSetDeferredEvent`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/events.py#L16)

The runner postponed admission for `task_set_id`. A `reason` of `"pressure"` means the worker
needs more resources. With `"priority"`, another task set has precedence. Check the queue for the
next retry time. A worker that keeps its claim can wait and check capacity again.

`TaskSetDeferredEvent(*, task_set_id: str, reason: Literal['pressure', 'priority'])`

### `WorkerStartEvent`

[`from django_abx_model_workers.events import WorkerStartEvent`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/events.py#L26)

Load the rows, configuration and services for `task_set_id`. The runner waits for these handlers
before requesting the application’s task set event. If startup fails, the runner still runs cleanup.

`WorkerStartEvent(*, task_set_id: str)`

### `TaskStopEvent`

[`from django_abx_model_workers.events import TaskStopEvent`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/events.py#L34)

Ask the services handling `task_id` to stop just that task. The runner records the first request
for a running ID and wakes the scheduler.

- `reason="pause"` lets a service stop work and preserve progress for a later attempt.
- `reason="cancel"` tells the service to stop its writers and release resources.
- `reason="ownership"` also cancels the asyncio task because its lease could not be renewed.

For pause and cancel, subscribe on the same bus to stop subprocesses or other external work.
Use [`TaskRunner.stopped()`](#taskrunnerstopped) to check the request while the task is tracked.

`TaskStopEvent(*, task_id: str, reason: Literal['pause', 'cancel', 'ownership'])`

### `WorkerStopEvent`

[`from django_abx_model_workers.events import WorkerStopEvent`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/events.py#L51)

Stop producers for `task_set_id` while consumers can still persist the final writes.
This is the first shutdown event, even when admission or startup failed. Handlers must tolerate
partially initialized services.

`WorkerStopEvent(*, task_set_id: str)`

### `WorkerFlushEvent`

[`from django_abx_model_workers.events import WorkerFlushEvent`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/events.py#L60)

Persist outstanding reports for an admitted `task_set_id`. The runner attempts to drain tasks
and wait for the bus to go idle before this event. Complete pending writes before [`WorkerCleanupEvent`](#workercleanupevent).

`WorkerFlushEvent(*, task_set_id: str)`

### `WorkerCleanupEvent`

[`from django_abx_model_workers.events import WorkerCleanupEvent`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/events.py#L68)

Close worker resources such as log streams for `task_set_id`.
This runs even if startup, stop or flush raised an exception.

`WorkerCleanupEvent(*, task_set_id: str)`

### `TaskSetCleanupEvent`

[`from django_abx_model_workers.events import TaskSetCleanupEvent`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/events.py#L76)

Finish cleanup shared by all tasks in `task_set_id`. Wait for outstanding work such as a
background copy here. Cleanup also runs after ownership loss, so keep changes requiring an
active claim in [`TaskSetReleaseEvent`](#tasksetreleaseevent).

`TaskSetCleanupEvent(*, task_set_id: str)`

### `TaskSetReleaseEvent`

[`from django_abx_model_workers.events import TaskSetReleaseEvent`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/events.py#L85)

Publish the final state or release resources owned by `task_set_id`. The runner emits this
after cleanup only for an admitted task set whose claim has not been lost.

Handlers run serially. Check ownership again before each write because it can change while
an earlier handler waits. Keep independent releases in separate handlers so both get a chance to run.

`TaskSetReleaseEvent(*, task_set_id: str)`

### `run_next_job`

[`from django_abx_model_workers.jobs import run_next_job`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/jobs.py#L10)

Call during a scheduling pass to launch one queued command. The worker reserves the row, checks the command
against your registry and starts a child process. The child records the result. Invalid commands and launch
failures mark the row as failed.

```python
run_next_job(
    jobs, *, running, registry, prepare, cwd, scan_command=None,
    invalid_request='Invalid worker request.',
)
```

### `runner_status`

[`from django_abx_model_workers.live import runner_status`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/live.py#L26)

Check for a live local PID and for other machines serving the queue. Only the local PID can
be inspected on this host. Pass `cache_key` to share the sample for 15 seconds across authorized views.

`runner_status(*, current_machine, processes, machines, cache_key=None)`

### `queue_status`

[`from django_abx_model_workers.live import queue_status`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/live.py#L67)

Count only jobs in the caller's authorized queryset.

`queue_status(tasks, *, queued, started, active_ids)`

### `WorkerStatus`

[`from django_abx_model_workers.live import WorkerStatus`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/live.py#L78)

Accumulate task and worker status from a single pass over running processes.

```python
WorkerStatus(
    worker_ids=set(), task_set_hosts=dict(), task_ids=set(),
    started_at=dict(),
)
```

#### `WorkerStatus.record`

Record one live process. For each task retain the earliest start time among its current processes.

`record(*, worker_id, task_set_id, hostname, task_id, started_at)`

#### `WorkerStatus.task_state`

Return `running` for a live task or `interrupted` for a started task whose deadline is absent
or expired. An unexpired lease can belong to a peer between processes, so the display shows `waiting`.

`task_state(task_id, *, started, retry_at, now)`

#### `WorkerStatus.task_set_state`

Return `paused` for a paused parent, otherwise `running` for a known host or `waiting`.

`task_set_state(task_set_id, *, paused)`

### `ResourceUsage`

[`from django_abx_model_workers.live import ResourceUsage`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/live.py#L138)

Publish local and remote samples independently of polling or open viewers.

```python
ResourceUsage(
    *, cpu_capacity, cache, prefix, samples, limits=(), ready=None,
    shared=None, logger=logging.getLogger(__name__),
    error_message='Could not sample resource usage',
)
```

### `ModelWithQueue`

[`from django_abx_model_workers.models import ModelWithQueue`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/models.py#L27)

Inherit from this abstract Django model to turn each new row into a queued job.

- `status` · `CharField` with `queued`, `started`, `paused` and `completed` by default.
- `retry_at` · `DateTimeField` set to now on creation. A worker moves it forward to reserve the job.
- `modified_at` · `DateTimeField` updated on save and when a worker claims the job.

A worker picks a row with [`get_queue()`](#modelwithqueueget_queue), calls [`claim_processing_lock()`](#modelwithqueueclaim_processing_lock) and saves the result with
[`update_and_requeue()`](#modelwithqueueupdate_and_requeue). Your app can [`pause()`](#modelwithqueuepause) or [`resume()`](#modelwithqueueresume) a job between attempts.

#### `ModelWithQueue.status_counts`

Count jobs by status. Pass a queryset to count only a subset, or provide the statuses you want to display.

`status_counts(queryset=None, statuses=None)`

#### `ModelWithQueue.bump_retry_at`

Move this instance’s retry time forward from now by `seconds`. Save the change explicitly.

`bump_retry_at(seconds: int = 10) -> None`

#### `ModelWithQueue.is_paused`

Return whether the job currently has the paused status.

#### `ModelWithQueue.safe_update`

Write fields in one update guarded by the primary key and any `extra_filter` conditions.
The method sets `modified_at` unless supplied. By default it reloads the row even if the guard failed.
A return value of `False` means the row was deleted or no longer matches.

`safe_update(update_fields, *, refresh=True, extra_filter=None)`

#### `ModelWithQueue.pause`

Stop a job from becoming due until it is resumed. Return `False` if it cannot be paused. With `save=False`,
change only the Python object.

`pause(*, save: bool = True) -> bool`

#### `ModelWithQueue.resume`

Put a paused job back in the queue for the given time, or immediately if `when` is omitted. Return whether the
change succeeded.

`resume(*, when: datetime | None = None, save: bool = True) -> bool`

#### `ModelWithQueue.update_and_requeue`

Save changes only while the database still holds the loaded `retry_at`. A return value of `False`
means this attempt could not publish its result. Stop writing and let the current owner proceed.

Supply a future `retry_at` to schedule a retry, or `retry_at=None` to take the row out of the queue.
Pass the new `status` in the same call when the job changes state.

`update_and_requeue(*, refresh: bool = True, **kwargs: Any) -> bool`

#### `ModelWithQueue.get_queue`

Return rows whose retry time has arrived, earliest first. Selecting a row leaves it available to other workers.

`get_queue()`

#### `ModelWithQueue.claim_for_worker`

Reserve `obj` only if its stored deadline is due and still matches the loaded value. On success,
update `retry_at` and `modified_at` in the database and on the instance. The status stays unchanged.

`claim_for_worker(obj, lock_seconds=ACTIVE_STATE_LEASE_SECONDS)`

#### `ModelWithQueue.claim_processing_lock`

Reserve a due job for 60 seconds by default. Start work only if this returns `True`. Another worker can retry
after the deadline if the first one stops.

`claim_processing_lock(lock_seconds=ACTIVE_STATE_LEASE_SECONDS, *, refresh=False)`

#### `ModelWithQueue.extend_choices`

Decorate a Django `TextChoices` class to combine its states with the supplied base choices.

`extend_choices(base_choices: type[models.TextChoices])`

### `JobQueue`

[`from django_abx_model_workers.progress import JobQueue`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/progress.py#L33)

Create one queue for the job types shown together. Workers call [`report()`](#jobqueuereport) as counts change. Each report
replaces the last sample in the cache or on the process record. The display calls [`rows()`](#jobqueuerows) to group those
samples by operation.

```python
JobQueue(
    registry, process, query, count, resuming, queued_status='queued',
    running_status='running', cache='default', prefix='job',
)
```

#### `JobQueue.worker_types`

List registered job types with commands. Pass `scanned=True` to select only types with a scan step.

`worker_types(*, scanned: bool = False) -> tuple[str, ...]`

#### `JobQueue.report`

Report the latest counts for one operation. Set `queued=True` until work begins. A process key
stores the JSON sample in `stdout` for the next claim renewal. Other keys use the cache for two minutes.

`report(key, counts, *, detail='', queued=False)`

#### `JobQueue.advance`

Increment a cached sample, leaving the final item pending until cleanup completes.
If the sample expired, the next [`report()`](#jobqueuereport) supplies fresh counts.

`advance(key, count, *, queued=False)`

#### `JobQueue.clear`

Remove the cached sample for this key when work finishes.

`clear(key)`

#### `JobQueue.rows`

Return progress grouped by operation. With `live=True`, show only active work that has run for at least three
seconds.

`rows(*, live=False)`

#### `JobQueue.pending`

Return queued jobs due now, including jobs shared across workers.

`pending() -> QuerySet`

### `QueuePolicy`

[`from django_abx_model_workers.queues import QueuePolicy`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/queues.py#L23)

Choose work across related Django models. Set `relation` to the child’s foreign key and `children`
to the reverse relation. Supply the runnable states for each model and the ordering within one task set.
Selection chooses candidates. The worker still needs to reserve each row.

```python
QueuePolicy(
    task_sets, tasks, relation, children, task_order, task_set_states,
    task_states, oldest=('retry_at', 'pk'), newest=('-retry_at', '-pk'),
    shared=lambda: False, owned=None, live=None, affinity=None, matches=None,
    deferred=dict(),
)
```

#### `QueuePolicy.active`

Return due children whose own status and parent’s status both allow execution.

`active() -> QuerySet[Child]`

#### `QueuePolicy.next_task_set`

Choose a parent for the supplied children. An unscoped pass also considers queued parents that
have no children yet, so a newly submitted task set can start before an older backlog.

`next_task_set(active: QuerySet[Child], *, scoped: bool = False)`

#### `QueuePolicy.next_task`

Select a task within the preferred or next task set, preserving `task_order` inside the set.

`next_task(active, *, scoped=False, preferred=None)`

#### `QueuePolicy.preferred`

Use fresh machine heartbeats to distribute work across peers. Treat the result as a preference
and recheck ownership when claiming the task set.

```python
preferred(
    active, *, machines, machine_id, orders, resource, fallback, resolve,
    spare=False,
)
```

#### `QueuePolicy.ready`

Find up to `slots` runnable IDs, scanning past blocked resources. If every candidate is blocked,
a shared worker defers locally so a peer with different limits can still take the job.

`ready(pending, busy, slots, *, task_set_id, resource, select, admit, defer, report)`

### `TaskSetQueue`

[`from django_abx_model_workers.queues import TaskSetQueue`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/queues.py#L264)

Combine queues for parents, tasks and maintenance with a [`QueuePolicy`](#queuepolicy). Pass [`run_due`](#tasksetqueuerun_due) to a
[`Scheduler`](#scheduler) to handle one unit of work per pass.

```python
TaskSetQueue(
    task_sets, tasks, policy, maintenance, cleanup, preferred=None,
    allowed=None,
)
```

#### `TaskSetQueue.run_due`

Try due children, queued parents and started work before maintenance. Supply `task_set_id`
to restrict this pass to one parent, or `maintain=False` to leave cleanup to another worker.

`run_due(task_set_id=None, *, busy=None, maintain=True)`

### `reconcile_task_set`

[`from django_abx_model_workers.queues import reconcile_task_set`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/queues.py#L315)

Check child deadlines and the parent reservation before starting a task set. Start work only
when this returns `None`. A result of `True` means the pass handled the transition. `False` leaves
the task set for another pass.

```python
reconcile_task_set(
    task_set, tasks, *, runnable, open_states, lock_seconds, finished, finish,
)
```

### `recover_tasks`

[`from django_abx_model_workers.queues import recover_tasks`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/queues.py#L366)

Requeue interrupted tasks that still match the loaded deadline and active status. Bring queued
parents forward with them and mark other interrupted tasks due for review. Return the number of tasks updated.

`recover_tasks(task_sets, tasks, interrupted, *, relation, eligible, now)`

### `recover_task_sets`

[`from django_abx_model_workers.queues import recover_task_sets`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/queues.py#L398)

Requeue interrupted parents. Return counts for parents with due children, only delayed children
and no active children, in that order. Use correlated `active` and `due` querysets scoped to the parent.

`recover_task_sets(task_sets, active, due, *, now)`

### `ResourceAdmission`

[`from django_abx_model_workers.resource_admission import ResourceAdmission`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/resource_admission.py#L193)

Share one instance across batches of work. [`TaskRunner`](#taskrunner) records the memory cost of completed jobs here. Before
starting more jobs, the runner combines that estimate with current memory and CPU limits to decide how many can
run together.

`ResourceAdmission()`

#### `ResourceAdmission.task_limit`

Return a concurrency limit for the given setting. Use zero to let the worker choose a limit.

`task_limit(configured: int) -> int`

#### `ResourceAdmission.http_request_limit`

Calculate a request limit for the current worker count and active requests. `None` leaves requests unrestricted.

`http_request_limit(workers: int, active: int) -> int | None`

#### `ResourceAdmission.additional_task_slots`

Return the slot count from [`task_slot_decision()`](#resourceadmissiontask_slot_decision) when the caller only needs the remaining capacity.

```python
additional_task_slots(
    configured, active, observed_cost, *, task_set_id=None, minimum_free=0,
    active_memory=None, initial=1,
)
```

#### `ResourceAdmission.task_slot_decision`

Return the number of additional tasks that can start and a reason when resources prevent admission.
Supply memory estimates in bytes. The decision accounts for active tasks, free space reserved by
`minimum_free` and recent pressure. Partial pressure can still allow one task to make progress.

```python
task_slot_decision(
    configured, active, observed_cost, *, task_set_id=None, minimum_free=0,
    active_memory=None, initial=1,
)
```

#### `ResourceAdmission.process_tree_memory`

Return memory use for this process and its descendants in bytes, or `None` when unavailable.

`process_tree_memory() -> int | None`

### `AbortEvent`

[`from django_abx_model_workers.runner import AbortEvent`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/runner.py#L18)

The application’s abort event must inherit from `abxbus.BaseEvent` and accept `user_initiated`
and `error`. Pass its class to [`TaskSetRunner`](#tasksetrunner). The worker and application services observe the same
event instance, whether it came from a signal or another service.

`AbortEvent(*, user_initiated: bool, error: str)`

### `TaskPolicy`

[`from django_abx_model_workers.runner import TaskPolicy`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/runner.py#L30)

Count active tasks with `active(tracked)`. An algorithm may supply an `asyncio.Event` as
`refill` to wake the scheduler as soon as it can start more work.

### `TaskRunner`

[`from django_abx_model_workers.runner import TaskRunner`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/runner.py#L40)

Run independent application events concurrently. Each task ID stays in `tasks` until
[`wait_for_tasks()`](#taskrunnerwait_for_tasks) collects its result. A newly created bus runs events in parallel.

Register handlers before starting work. Awaiting [`start_task()`](#taskrunnerstart_task) returns the scheduled task,
so a loop can start several jobs before waiting for their results.

```python
import asyncio
from importlib.metadata import distribution

from abxbus import BaseEvent
from django_abx_model_workers.runner import TaskRunner


class PackageEvent(BaseEvent):
    name: str


async def inspect_package(event: PackageEvent):
    package = await asyncio.to_thread(distribution, event.name)
    print(event.name, package.version, len(package.files or ()))


async def inspect_packages():
    runner = TaskRunner()
    runner.bus.on(PackageEvent, inspect_package)
    try:
        for name in ("Django", "asgiref", "sqlparse"):
            await runner.start_task(name, PackageEvent(name=name))
        await runner.wait_for_tasks()
    finally:
        await runner.bus.destroy()


asyncio.run(inspect_packages())
```

`TaskRunner(admission=None, *, bus=None)`

#### `TaskRunner.resource_deferred`

True while the last admission decision deferred work because of resource pressure.

#### `TaskRunner.stopped`

Return whether the runner recorded a [`TaskStopEvent`](#taskstopevent) for this ID. Collecting the result clears the request.

`stopped(task_id: str) -> bool`

#### `TaskRunner.wake`

Wake the scheduler when a task finishes or a slot becomes available before completion.

`wake() -> None`

#### `TaskRunner.heartbeat_active_leases`

Override this method to extend database reservations for tasks that are still running.

`async heartbeat_active_leases() -> None`

#### `TaskRunner.refill`

Override this method to start more tasks when capacity becomes available.

`async refill() -> None`

#### `TaskRunner.start_task`

Schedule the application event and return its asyncio task. A duplicate ID returns `None`,
even if the earlier task finished but its result is still waiting to be collected.

Pass a `BaseEvent` directly, or an async context manager that yields one. The runner enters the
context inside the scheduled task so the task can be cancelled during setup. Yield `None` to
skip dispatch if the row became ineligible. The scope stays open through handler completion.

`async start_task(task_id: str, event: ExecutionEvent) -> asyncio.Task[None] | None`

#### `TaskRunner.deliver`

Emit one event, wait for its handlers and propagate their errors. With `parent`, the
event becomes a child of that event. Without it, the runner starts a new root on its bus.

`async deliver(event: ExecutionEvent, *, parent: BaseEvent | None = None) -> None`

#### `TaskRunner.stop_tasks`

Give active tasks up to five seconds to finish, then cancel and drain the rest.
An abort skips the grace period. Draining never starts more work.

`async stop_tasks() -> None`

#### `TaskRunner.wait_for_tasks`

Collect finished tasks, renew active leases and call [`refill()`](#taskrunnerrefill) as capacity changes.
Pass a custom [`refill`](#taskrunnerrefill) to limit the next selection, or `drain=True` to finish only tracked work.

Return `True` after a normal pass or `False` when draining or stopped. A task failure stops
refills while siblings settle. A single failure propagates directly, multiple failures raise
`ExceptionGroup`, and unexpected cancellation propagates as `CancelledError`.

`async wait_for_tasks(*, refill=None, drain=False)`

### `read_checkpoint`

[`from django_abx_model_workers.scanner import read_checkpoint`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scanner.py#L17)

Load scan progress from JSON, returning an empty dictionary for a missing or invalid file.

`read_checkpoint(path)`

### `save_checkpoint`

[`from django_abx_model_workers.scanner import save_checkpoint`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scanner.py#L27)

Write scan progress atomically, or remove the checkpoint when the supplied dictionary is empty.

`save_checkpoint(path, completed)`

### `Scanner`

[`from django_abx_model_workers.scanner import Scanner`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scanner.py#L46)

Create one scanner per checkpoint file. Each pass gives your scan functions the previous state and a shared work
budget. They update the state and report how much work they did. The scanner saves the new state as JSON so the
next pass can continue where it stopped.

```python
Scanner(
    checkpoint, scans, *, interval=1800, budget=20, settle_seconds=3600,
    admission=None, target=None, previous_jobs=None, exited='exited',
    recent=None, recent_key='recent', close=None, operation=nullcontext,
    name='rescan', logger=logging.getLogger(__name__),
)
```

#### `Scanner.start`

Start a background scan unless the previous one is still running.

`start(config: Config | None = None, state=None, *, history=True)`

### `notify_db_change`

[`from django_abx_model_workers.scheduler import notify_db_change`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scheduler.py#L19)

Notify PostgreSQL listeners on `channel`. Inside a transaction the notification arrives on commit.
SQLite workers detect changes to the database file automatically.

`notify_db_change(channel: str) -> None`

### `wait_for_db_change`

[`from django_abx_model_workers.scheduler import wait_for_db_change`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scheduler.py#L30)

Wait up to `timeout` seconds while `active()` remains true. PostgreSQL listens on `channel`
before rechecking the condition. On SQLite a change in `PRAGMA data_version` prompts a recheck.

`wait_for_db_change(channel, active, *, recent=False, timeout=2)`

### `first_due_id`

[`from django_abx_model_workers.scheduler import first_due_id`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scheduler.py#L74)

Select the first eligible primary key, or `None`. The default order is earliest deadline first,
then primary key. Use `newest_first=True` to reverse the ordering. With `affinity`, supply `matches`
to skip jobs assigned to other machines. Claim the selected row before starting work.

```python
first_due_id(
    queryset, *, due=None, ordering=('retry_at', 'pk'), affinity=None,
    matches=None, newest_first=False,
)
```

### `run_pending`

[`from django_abx_model_workers.scheduler import run_pending`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scheduler.py#L119)

Call `run_next()` until the queue is idle. Return `0` when drained or `1` if the database is
read-only. Return a positive number of seconds from `next_delay()` to wait for deferred work before exiting.

Use `daemon=True` to keep checking for new work. In this mode `recover` runs every 30 seconds even on a
busy queue. The scanner and database optimization run on idle passes. Pass a [`Scheduler`](#scheduler) to combine queues.

```python
run_pending(
    run_next, *, daemon=False, idle_seconds=2.0, check_shutdown=None,
    read_only=None, recover=None, scanner=None, config=None, optimize=None,
    next_delay=None, wait=None, operation=nullcontext,
    logger=logging.getLogger(__name__),
)
```

### `ModelQueue`

[`from django_abx_model_workers.scheduler import ModelQueue`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scheduler.py#L201)

Create one queue per model and handler. On each [`run_due()`](#modelqueuerun_due) call, the queue selects a due row and reloads it.
Your handler must claim the row before doing work, save the outcome and return whether it handled the job.

`ModelQueue(model, process, select=first_due_id, owned=None)`

#### `ModelQueue.run_id`

Reload the selected row and check `allowed()` before calling `process`. A deleted row, a handled
job or a row recognized by `owned` returns `True` so the scheduler can select again.

`run_id(pk, *, allowed: Callable[[], bool] | None = None) -> bool`

#### `ModelQueue.run_due`

Select one due job, reload it from the database and pass it to the handler if allowed.

`run_due(queryset, *, allowed=None, newest_first=False)`

#### `ModelQueue.due`

Return rows whose retry time has arrived. Additional keyword arguments filter the queryset.

`due(**scope) -> QuerySet[Row]`

### `Scheduler`

[`from django_abx_model_workers.scheduler import Scheduler`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scheduler.py#L236)

Give [`run_pending()`](#run_pending) a list of queues in priority order. Each pass calls every `before` service,
then stops at the first queue that reports work. The `idle` services run only when all queues return false.

To report the package counts from the README once a minute while the worker runs continuously, use [`Periodic`](#periodic).

```python
import logging
from django_abx_model_workers.scheduler import Periodic, Scheduler


def report_counts():
    logging.getLogger("inventory").info("Package queue %s", Package.status_counts())


worker = Scheduler(queues=[run_next], before=[Periodic(60, [report_counts])])
run_pending(worker, daemon=True)
```

`Scheduler(queues, before=(), idle=())`

### `BackgroundJob`

[`from django_abx_model_workers.scheduler import BackgroundJob`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scheduler.py#L271)

Keep one instance per recurring job. Call [`start()`](#backgroundjobstart) on each pass. It checks for pending work since the previous
start time, remembers the new start time and runs one batch in a thread. Calls during an active batch leave it
running.

`BackgroundJob(name: str)`

#### `BackgroundJob.start`

Start a thread if work is pending and the previous batch has finished. A full check passes `None` instead of the
last start time.

`start(pending, run, after, *, full)`

### `dispatch_schedules`

[`from django_abx_model_workers.scheduler import dispatch_schedules`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scheduler.py#L318)

Check all schedules against one timestamp. Call `dispatch_if_due(now)` for each due entry.
The result is always `False` so a scheduler can continue checking queues.

`dispatch_schedules(schedules: Callable[[], Iterable[Schedule]]) -> bool`

### `Periodic`

[`from django_abx_model_workers.scheduler import Periodic`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scheduler.py#L330)

Run the services immediately on the first call and then at most once per `interval` seconds.
The scheduler drives the clock. Returning `False` lets other queues run on the same pass.

`Periodic(interval, services, last=float('-inf'))`

### `Retention`

[`from django_abx_model_workers.scheduler import Retention`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scheduler.py#L354)

Run bounded cleanup for models implementing `delete_expired()`. Schedule [`expire()`](#retentionexpire) during
normal operation and [`repair()`](#retentionrepair) on idle passes to fill in missing deadlines.

`Retention(models, batch_size=100, cursors=dict())`

#### `Retention.expire`

Delete up to `batch_size` expired rows per model using existing deadlines.

`expire() -> None`

#### `Retention.repair`

Include rows with missing deadlines and continue from the previous pass’s cursor for each model.

`repair() -> None`

### `BackgroundService`

[`from django_abx_model_workers.scheduler import BackgroundService`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scheduler.py#L378)

Check a [`BackgroundJob`](#backgroundjob) at most once per `interval` seconds. Call with `full=True` to ignore
the interval and include a sweep when the regular check finds no pending work.

`BackgroundService(job, interval, pending, run, after, before, sweep, next_check=0.0)`

### `dispatch`

[`from django_abx_model_workers.scheduler import dispatch`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scheduler.py#L401)

Enter the supplied lock, reload the row and return the result of `process(row)`. A lock yielding
`False` or a row deleted before the refresh returns `False`. Pass `fields` to limit the refresh or
`reload=True` to give the handler a new instance.

`dispatch(row, *, lock, process, fields=None, reload=False)`

### `AdmissionOptions`

[`from django_abx_model_workers.task_sets import AdmissionOptions`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/task_sets.py#L59)

Keyword arguments the runner can pass to [`TaskSetRunner.defer()`](#tasksetrunnerdefer). `excluded` lists tracked IDs,
`active` counts occupied slots and `required_memory` is measured in bytes. `claimed` identifies a
reservation by ID, status and deadline. `requeue` allows a guarded return to the queue.
`pressure_reason` carries the decision already made during refill.

### `TaskLimits`

[`from django_abx_model_workers.task_sets import TaskLimits`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/task_sets.py#L74)

Set `runner.algorithm` to a policy with an initial slot count, a refill signal and three operations.
`update_limits(config)` applies current settings. `capacity(tracked, window)` returns the active
count and remaining room. `first_batch(ids, slots, pending)` chooses the first IDs asynchronously.

### `TaskSetRunner`

[`from django_abx_model_workers.task_sets import TaskSetRunner`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/task_sets.py#L89)

Run one parent and its tasks on a dedicated abxbus. Give the runner the parent row,
its stable `task_set_id`, your `abort_event` class and a [`ResourceAdmission`](#resourceadmission) instance.
The [inventory worker](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/tests/test_workers.py) schedules installed packages by name.

1. Implement [`configuration()`](#tasksetrunnerconfiguration), [`limits()`](#tasksetrunnerlimits), [`pending()`](#tasksetrunnerpending) and [`defer()`](#tasksetrunnerdefer). Set `algorithm` to a
   [`TaskLimits`](#tasklimits) policy and set `max_concurrent_tasks` for the initial batch.
2. Return your own abxbus events from [`task_set_event()`](#tasksetrunnertask_set_event) and [`task_event()`](#tasksetrunnertask_event). Register services
   on `runner.bus` before calling [`run_task_set()`](#tasksetrunnerrun_task_set).
3. Load state on [`WorkerStartEvent`](#workerstartevent). Call [`run_batch()`](#tasksetrunnerrun_batch) in the application handler that owns
   the tasks. Each task event is a direct child of that handler’s event.
4. Use [`WorkerFlushEvent`](#workerflushevent) for final writes and [`TaskSetReleaseEvent`](#tasksetreleaseevent) for work requiring ownership.

In [ArchiveBox](https://github.com/ArchiveBox/ArchiveBox/blob/dev/archivebox/workers/runner.py),
the application supplies `CrawlEvent`, `SnapshotEvent` and `CrawlAbortEvent`. Its services see
this sequence on a successful run.

```text
TaskSetAdmissionEvent
WorkerStartEvent
CrawlEvent
├── CrawlSetupEvent
├── CrawlStartEvent
│   └── SnapshotEvent (one per admitted capture)
│       ├── SnapshotCleanupEvent
│       └── SnapshotCompletedEvent
├── CrawlCleanupEvent
└── CrawlCompletedEvent
WorkerStopEvent
WorkerFlushEvent
WorkerCleanupEvent
TaskSetCleanupEvent
TaskSetReleaseEvent
```

```python
TaskSetRunner(
    task_set, *, task_set_id, abort_event, admission, slots=None, bus=None,
)
```

#### `TaskSetRunner.enqueue`

Check admission, convert the selected key to a string ID and schedule its application event.

`async enqueue(key: Key, /) -> None`

#### `TaskSetRunner.task_set_event`

Return the parent application event after admission and startup. An async context manager
can keep shared services alive for the whole execution or yield `None` if there is no work.

`task_set_event() -> ExecutionEvent`

#### `TaskSetRunner.task_event`

Return the event for one task ID, or an async context manager that yields it.
Load per-task state inside the context when setup and final writes must share a lease.
See [`TaskRunner.start_task()`](#taskrunnerstart_task) for duplicate IDs and skipped dispatch.

`task_event(task_id: str) -> ExecutionEvent`

#### `TaskSetRunner.pending`

Return up to `slots` eligible task IDs in scheduling order. Exclude IDs in `active`.
Return an empty list when no task is due. This synchronous method can query Django directly.

`pending(active: Sequence[Key | str], slots: int, /) -> list[Key]`

#### `TaskSetRunner.limits`

Return the configured concurrency, minimum free memory in bytes and number of blocked slots, in that order.

`limits(config: Config) -> tuple[int, int, int]`

#### `TaskSetRunner.configuration`

Load the settings used for the next admission decision. The runner reads them again when refilling the queue.

`configuration() -> Config`

#### `TaskSetRunner.defer`

Return `True` when work must wait. If `requeue` is set, check the supplied claim before
changing its retry deadline. Otherwise the foreground worker can wait while keeping its reservation.

`defer(**kwargs: Unpack[AdmissionOptions]) -> bool`

#### `TaskSetRunner.start`

Create and run a task set inside `operation()` with fresh Django connections.
Check shutdown before constructing the runner. With `retry_deferred=True`, allow a recheck
interval after a pressure deferral before returning to the caller.

`start(create, *, name, operation, check_shutdown, retry_deferred=False)`

#### `TaskSetRunner.run_task_set`

Start the runner from synchronous code. When runners share a `slots` dictionary,
reserve a slot for this task set and remove its entry on exit, including on failure.

`run_task_set() -> None`

#### `TaskSetRunner.run`

Run one task set from an async caller. The runner owns the bus through shutdown.
On failure it still attempts each cleanup step, raises the primary error and attaches
later failures as notes. A user abort raises `KeyboardInterrupt` after cleanup.

`async run() -> None`

#### `TaskSetRunner.user_aborted`

True when the recorded abort came from the user. A displaced worker can also stop without user action.

#### `TaskSetRunner.request_abort`

Record and emit the application’s [`AbortEvent`](#abortevent) immediately. Use `user=True` for
an operator’s choice or `error` to report a resource failure. With neither, an interrupted
worker leaves publication to the next owner.

`request_abort(*, user: bool = False, error: str = '') -> None`

#### `TaskSetRunner.interrupt_choice`

Wait for the terminal owner to supply `"abort"`, `"retry"` or `"skip"`. An external abort also ends the wait.

`async interrupt_choice() -> Literal['abort', 'retry', 'skip']`

#### `TaskSetRunner.choose_interrupt_action`

Resolve the pending prompt. Choosing `"abort"` also requests a user abort.
The application decides how to run a retry or skip the interrupted work.

`choose_interrupt_action(choice: Literal['abort', 'retry', 'skip']) -> None`

#### `TaskSetRunner.shutdown`

Request an abort and cancel the running task so its cleanup can finish.
A daemon signalled before startup exits with status `128 + signal number`.

`shutdown(sig: signal.Signals, *, daemon: bool) -> None`

#### `TaskSetRunner.watch`

Poll for cancellation and individual task stops. Return `True` when the caller needs to
announce cancellation or `False` when an abort already reached the runner. An optional
`check` receives the active IDs at the slower `interval`.

```python
async watch(
    *, poll_interval=1.0, check=None, interval=60,
    error_message='Could not check active tasks',
)
```

#### `TaskSetRunner.admit_task`

Return whether another task can start. Reuse the startup reservation once,
then check pressure and stop requests before scheduling each additional task.

`async admit_task() -> bool`

#### `TaskSetRunner.services`

Run background coroutines inside `async with runner.services(...)`. The context yields
their tasks, cancels all of them on exit and waits for shutdown. Supply a cancellation
`watcher` to share one database poll across the running tasks.

`async services(*services, watcher=None)`

#### `TaskSetRunner.active_ids`

Return the tracked IDs that are still running and have no recorded stop request.

`active_ids() -> list[str]`

#### `TaskSetRunner.renew_task_set`

Override to extend the parent’s lease to `until`. Check the stored owner before writing.

`async renew_task_set(until: datetime) -> None`

#### `TaskSetRunner.renew_task`

Extend one task’s lease to `until`. Return `False` on lost ownership. The runner checks
for explicit stop requests before issuing [`TaskStopEvent`](#taskstopevent) with `reason="ownership"`.

`async renew_task(key: str, until: datetime) -> bool | None`

#### `TaskSetRunner.stop_requested_tasks`

Override to read external stop requests and emit [`TaskStopEvent`](#taskstopevent) for affected IDs.

`async stop_requested_tasks() -> None`

#### `TaskSetRunner.execution_interrupted`

Check whether the process lost ownership or stopped without a user decision or reported error.
An interrupted execution must leave durable results to its successor.

`execution_interrupted() -> bool`

#### `TaskSetRunner.wait_for_resource_admission`

Wait for capacity while keeping the foreground claim. With `requeue_on_pressure`,
pass the claim to [`defer()`](#tasksetrunnerdefer) and return `False` on deferral so another job can run.

`async wait_for_resource_admission(*, claimed=None)`

#### `TaskSetRunner.heartbeat_active_leases`

Renew the parent and unfinished tasks at most once every ten seconds.
The process claim has a separate heartbeat through [`renew_process_claim()`](#renew_process_claim).

`async heartbeat_active_leases() -> None`

#### `TaskSetRunner.admission_capacity`

Return tracked IDs, the number of available slots and a pressure reason if present.
A result of `None` means a task finished during sampling and its result needs collecting first.

`async admission_capacity(config: Config) -> tuple[list[str], int, str | None] | None`

#### `TaskSetRunner.refill`

Refresh limits, check for higher priority work, and request only as many IDs as fit.
Already admitted tasks can finish when another task set takes priority.

`async refill() -> None`

#### `TaskSetRunner.run_batch`

Admit tasks under `event` and refill slots as work finishes. Pass `explicit=True`
to process only the supplied IDs. With `explicit=False` the policy chooses the first
batch and [`pending()`](#tasksetrunnerpending) can supply newly discovered tasks.

Pass an already reserved first task in `first`, or an empty list. A reserved task uses
the startup slot. Stopping admission still lets the runner collect outstanding work.

`async run_batch(event, ids, config, *, explicit, first)`

### `WorkerViews`

[`from django_abx_model_workers.views import WorkerViews`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/views.py#L93)

Install the `admin` extra and [register the four views](https://github.com/ArchiveBox/ArchiveBox/blob/dev/archivebox/config/views.py)
with [django-admin-data-views](https://pypi.org/project/django-admin-data-views/). Supply a log directory
and a source implementing `workers()` and `worker(key, *, max_bytes)`, such as the
[Supervisor integration](https://github.com/ArchiveBox/django-supervisord-takeover).

The `protect` decorator checks access before each request reads worker state, process records or log files.

`WorkerViews(*, protect, logs, parse_date, source, process_url, log_url)`
