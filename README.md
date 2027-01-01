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
- `live` · [`RunnerStatus`](#runnerstatus) · [`runner_status`](#runner_status) · [`QueueStatus`](#queuestatus) · [`queue_status`](#queue_status) · [`WorkerStatus`](#workerstatus) · [`ResourceSample`](#resourcesample) · [`Config`](#config) · [`Subprocess`](#subprocess) · [`ResourceUsage`](#resourceusage)
- `models` · [`DefaultStatusChoices`](#defaultstatuschoices) · [`ModelWithQueue`](#modelwithqueue)
- `progress` · [`JobQuery`](#jobquery) · [`Process`](#process) · [`JobQueue`](#jobqueue)
- `queues` · [`QueuePolicy`](#queuepolicy) · [`live_machines`](#live_machines) · [`TaskSetQueue`](#tasksetqueue) · [`reconcile_task_set`](#reconcile_task_set) · [`recover_tasks`](#recover_tasks) · [`recover_task_sets`](#recover_task_sets)
- `resource_admission` · [`task_pressure`](#task_pressure) · [`task_memory_requirement`](#task_memory_requirement) · [`zfs_arc_reclaimable_bytes`](#zfs_arc_reclaimable_bytes) · [`zram_swap_identifiers`](#zram_swap_identifiers) · [`swap_source_identifiers`](#swap_source_identifiers) · [`disk_backed_swap_free_bytes`](#disk_backed_swap_free_bytes) · [`host_swap_free_bytes`](#host_swap_free_bytes) · [`ProcessTreeMemorySample`](#processtreememorysample) · [`ResourceAdmission`](#resourceadmission)
- `runner` · [`ExecutionEvent`](#executionevent) · [`AbortEvent`](#abortevent) · [`TaskPolicy`](#taskpolicy) · [`TaskRunner`](#taskrunner)
- `scanner` · [`read_checkpoint`](#read_checkpoint) · [`save_checkpoint`](#save_checkpoint) · [`Scan`](#scan) · [`RecentScan`](#recentscan) · [`Scanner`](#scanner)
- `scheduler` · [`notify_db_change`](#notify_db_change) · [`wait_for_db_change`](#wait_for_db_change) · [`first_due_id`](#first_due_id) · [`run_pending`](#run_pending) · [`Selector`](#selector) · [`ModelQueue`](#modelqueue) · [`Scheduler`](#scheduler) · [`BackgroundJob`](#backgroundjob) · [`Schedule`](#schedule) · [`dispatch_schedules`](#dispatch_schedules) · [`Periodic`](#periodic) · [`Retained`](#retained) · [`Retention`](#retention) · [`BackgroundService`](#backgroundservice) · [`dispatch`](#dispatch)
- `task_sets` · [`run_in_thread`](#run_in_thread) · [`AdmissionOptions`](#admissionoptions) · [`TaskLimits`](#tasklimits) · [`TaskSetRunner`](#tasksetrunner)
- `views` · [`obj_to_yaml`](#obj_to_yaml) · [`WorkerInfo`](#workerinfo) · [`WorkerSource`](#workersource) · [`WorkerViews`](#workerviews)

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

```python
class WorkerApplication(ABC):
    @staticmethod
    @abstractmethod
    def load() -> Any: ...

    @staticmethod
    @abstractmethod
    def shutdown() -> None: ...

    @staticmethod
    @abstractmethod
    def admission() -> ResourceAdmission: ...

    @staticmethod
    def request_scope(scope): ...

    def __init__(self): ...

    async def update_request_limit(self): ...

    async def __call__(self, scope, receive, send): ...
```

Run one ASGI application per worker process. Implement [`load()`](#workerapplicationload), [`admission()`](#workerapplicationadmission) and [`shutdown()`](#workerapplicationshutdown)
as static methods and give the server an instance of the subclass. The server must send ASGI lifespan
messages. [ArchiveBox’s HTTP worker](https://github.com/ArchiveBox/ArchiveBox/blob/dev/archivebox/workers/http_server.py)
shows how to initialize Django after the worker process starts.

On startup the worker reads `WEB_CONCURRENCY`, defaulting to one process, and sets the first
request limit before accepting traffic. During shutdown it stops sampling before releasing resources.

#### `WorkerApplication.load`

```python
@staticmethod
@abstractmethod
def load() -> Any: ...
```

Create the ASGI application in a worker thread during lifespan startup. The returned callable
must expose the active request count as `active` and accept updates to `max_active` and `resource_sample`.

#### `WorkerApplication.shutdown`

```python
@staticmethod
@abstractmethod
def shutdown() -> None: ...
```

Close process-local resources in a worker thread before the server receives `lifespan.shutdown.complete`.

#### `WorkerApplication.admission`

```python
@staticmethod
@abstractmethod
def admission() -> ResourceAdmission: ...
```

Return the worker’s [`ResourceAdmission`](#resourceadmission) instance. Reuse it across samples to track changes in load.

#### `WorkerApplication.request_scope`

```python
@staticmethod
def request_scope(scope): ...
```

Return the scope passed to the application. Override this to attach request metadata.
The default passes the original scope through unchanged. Lifespan messages stay with the worker.

#### `WorkerApplication.update_request_limit`

```python
async def update_request_limit(self): ...
```

Sample capacity off the event loop and update the application’s request limit. The worker calls
this at startup and periodically while serving. A lower limit leaves active requests running.

### `renew_process_claim`

[`from django_abx_model_workers.claims import renew_process_claim`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/claims.py#L51)

```python
@contextmanager
def renew_process_claim(owner, *, name, process=None, read_only=None, interval=10, lost_message=None): ...
```

Keep an existing reservation alive during a long job. Pass a queryset restricted to the owning
process and attempt. A thread checks every `interval` seconds and extends an unexpired claim to 60 seconds
from database time. Pass `process` to publish its latest `stdout` on the same write.

The context yields a `threading.Event`. Stop work when it is set. A missing or expired claim or a database
error stops renewal. While `read_only()` is true the thread checks expiry without writing. With
`lost_message`, [`claim_lost()`](#claim_lost) reports the loss and normal exit raises `RuntimeError` if the claim was lost.

### `lifecycle_locks_held`

[`from django_abx_model_workers.claims import lifecycle_locks_held`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/claims.py#L95)

```python
def lifecycle_locks_held() -> bool: ...
```

Check whether this thread is inside a [`lifecycle_lock()`](#lifecycle_lock) block.

### `after_lifecycle_locks`

[`from django_abx_model_workers.claims import after_lifecycle_locks`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/claims.py#L100)

```python
def after_lifecycle_locks(callback: Callable[[], None]) -> bool: ...
```

Arrange for a callback to run when the current operation releases its locks. Return `False` if there is no lock
and the caller must run the callback itself.

### `lifecycle_lock`

[`from django_abx_model_workers.claims import lifecycle_lock`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/claims.py#L114)

```python
@contextmanager
def lifecycle_lock(key: str, lock_path: Path) -> Generator[None]: ...
```

Hold a local file lock while changing a job’s state. Nested calls with the same key reuse the lock.

### `claim_lost`

[`from django_abx_model_workers.claims import claim_lost`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/claims.py#L181)

```python
def claim_lost() -> bool: ...
```

Check reservations tracked by [`renew_process_claim()`](#renew_process_claim) with `lost_message` in the current context.

### `held_claims`

[`from django_abx_model_workers.claims import held_claims`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/claims.py#L187)

```python
def held_claims() -> list[str]: ...
```

Return the claim keys registered by the current context’s [`claim_scope()`](#claim_scope) blocks.

### `claim_scope`

[`from django_abx_model_workers.claims import claim_scope`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/claims.py#L193)

```python
@contextmanager
def claim_scope(key: str) -> Generator[bool]: ...
```

Yield whether the current operation already owns this claim.

### `TaskSetAdmissionEvent`

[`from django_abx_model_workers.events import TaskSetAdmissionEvent`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/events.py#L8)

```python
class TaskSetAdmissionEvent(BaseEvent):
    task_set_id: str
```

The runner reserved capacity for `task_set_id`. Startup and the first task share this reservation.
Use this event to report admission. The runner checks for cancellation again before [`WorkerStartEvent`](#workerstartevent).

### `TaskSetDeferredEvent`

[`from django_abx_model_workers.events import TaskSetDeferredEvent`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/events.py#L16)

```python
class TaskSetDeferredEvent(BaseEvent):
    task_set_id: str
    reason: Literal["pressure", "priority"]
```

The runner postponed admission for `task_set_id`. A `reason` of `"pressure"` means the worker
needs more resources. With `"priority"`, another task set has precedence. Check the queue for the
next retry time. A worker that keeps its claim can wait and check capacity again.

### `WorkerStartEvent`

[`from django_abx_model_workers.events import WorkerStartEvent`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/events.py#L26)

```python
class WorkerStartEvent(BaseEvent):
    task_set_id: str
```

Load the rows, configuration and services for `task_set_id`. The runner waits for these handlers
before requesting the application’s task set event. If startup fails, the runner still runs cleanup.

### `TaskStopEvent`

[`from django_abx_model_workers.events import TaskStopEvent`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/events.py#L34)

```python
class TaskStopEvent(BaseEvent):
    task_id: str
    reason: Literal["pause", "cancel", "ownership"]
```

Ask the services handling `task_id` to stop just that task. The runner records the first request
for a running ID and wakes the scheduler.

- `reason="pause"` lets a service stop work and preserve progress for a later attempt.
- `reason="cancel"` tells the service to stop its writers and release resources.
- `reason="ownership"` also cancels the asyncio task because its lease could not be renewed.

For pause and cancel, subscribe on the same bus to stop subprocesses or other external work.
Use [`TaskRunner.stopped()`](#taskrunnerstopped) to check the request while the task is tracked.

### `WorkerStopEvent`

[`from django_abx_model_workers.events import WorkerStopEvent`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/events.py#L51)

```python
class WorkerStopEvent(BaseEvent):
    task_set_id: str
```

Stop producers for `task_set_id` while consumers can still persist the final writes.
This is the first shutdown event, even when admission or startup failed. Handlers must tolerate
partially initialized services.

### `WorkerFlushEvent`

[`from django_abx_model_workers.events import WorkerFlushEvent`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/events.py#L60)

```python
class WorkerFlushEvent(BaseEvent):
    task_set_id: str
```

Persist outstanding reports for an admitted `task_set_id`. The runner attempts to drain tasks
and wait for the bus to go idle before this event. Complete pending writes before [`WorkerCleanupEvent`](#workercleanupevent).

### `WorkerCleanupEvent`

[`from django_abx_model_workers.events import WorkerCleanupEvent`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/events.py#L68)

```python
class WorkerCleanupEvent(BaseEvent):
    task_set_id: str
```

Close worker resources such as log streams for `task_set_id`.
This runs even if startup, stop or flush raised an exception.

### `TaskSetCleanupEvent`

[`from django_abx_model_workers.events import TaskSetCleanupEvent`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/events.py#L76)

```python
class TaskSetCleanupEvent(BaseEvent):
    task_set_id: str
```

Finish cleanup shared by all tasks in `task_set_id`. Wait for outstanding work such as a
background copy here. Cleanup also runs after ownership loss, so keep changes requiring an
active claim in [`TaskSetReleaseEvent`](#tasksetreleaseevent).

### `TaskSetReleaseEvent`

[`from django_abx_model_workers.events import TaskSetReleaseEvent`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/events.py#L85)

```python
class TaskSetReleaseEvent(BaseEvent):
    task_set_id: str
```

Publish the final state or release resources owned by `task_set_id`. The runner emits this
after cleanup only for an admitted task set whose claim has not been lost.

Handlers run serially. Check ownership again before each write because it can change while
an earlier handler waits. Keep independent releases in separate handlers so both get a chance to run.

### `run_next_job`

[`from django_abx_model_workers.jobs import run_next_job`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/jobs.py#L10)

```python
def run_next_job(jobs, *, running, registry, prepare, cwd, scan_command=None, invalid_request="Invalid worker request.") -> None: ...
```

Call during a scheduling pass to launch one queued command. The worker reserves the row, checks the command
against your registry and starts a child process. The child records the result. Invalid commands and launch
failures mark the row as failed.

### `RunnerStatus`

[`from django_abx_model_workers.live import RunnerStatus`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/live.py#L20)

```python
class RunnerStatus(NamedTuple):
    machine_id: UUID | str | int | None
    pid: int | None
    running: bool
```

Report the local machine and PID when available. `running` also covers a live worker on another machine.

### `runner_status`

[`from django_abx_model_workers.live import runner_status`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/live.py#L28)

```python
def runner_status(
    *, current_machine: Callable[[], Model | None], processes: QuerySet, machines: Callable[[], QuerySet], cache_key: str | None = None
) -> RunnerStatus: ...
```

Check for a live local PID and for other machines serving the queue. Only the local PID can
be inspected on this host. Pass `cache_key` to share the sample for 15 seconds across authorized views.

### `QueueStatus`

[`from django_abx_model_workers.live import QueueStatus`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/live.py#L64)

```python
class QueueStatus(NamedTuple):
    queued: int
    active: int
```

Read the waiting and active counts returned by [`queue_status()`](#queue_status) for the selected tasks.

### `queue_status`

[`from django_abx_model_workers.live import queue_status`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/live.py#L71)

```python
def queue_status(tasks: QuerySet, *, queued: str, started: str, active_ids: Callable[[], Iterable[UUID | str | int]]) -> QueueStatus: ...
```

Count only jobs in the caller's authorized queryset.

### `WorkerStatus`

[`from django_abx_model_workers.live import WorkerStatus`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/live.py#L82)

```python
@dataclass
class WorkerStatus:
    worker_ids: set[str] = field(default_factory=set)
    task_set_hosts: dict[str, str] = field(default_factory=dict)
    task_ids: set[str] = field(default_factory=set)
    started_at: dict[str, datetime] = field(default_factory=dict)

    def record(self, *, worker_id: str, task_set_id: str, hostname: str, task_id: str | None, started_at: datetime | None) -> None: ...

    def task_state(
        self, task_id: str, *, started: bool, retry_at: datetime | None, now: datetime
    ) -> Literal["running", "interrupted", "waiting"]: ...

    def task_set_state(self, task_set_id: str, *, paused: bool) -> Literal["running", "paused", "waiting"]: ...
```

Accumulate task and worker status from a single pass over running processes.

#### `WorkerStatus.record`

```python
def record(self, *, worker_id: str, task_set_id: str, hostname: str, task_id: str | None, started_at: datetime | None) -> None: ...
```

Record one live process. For each task retain the earliest start time among its current processes.

#### `WorkerStatus.task_state`

```python
def task_state(
    self, task_id: str, *, started: bool, retry_at: datetime | None, now: datetime
) -> Literal["running", "interrupted", "waiting"]: ...
```

Return `running` for a live task or `interrupted` for a started task whose deadline is absent
or expired. An unexpired lease can belong to a peer between processes, so the display shows `waiting`.

#### `WorkerStatus.task_set_state`

```python
def task_set_state(self, task_set_id: str, *, paused: bool) -> Literal["running", "paused", "waiting"]: ...
```

Return `paused` for a paused parent, otherwise `running` for a known host or `waiting`.

### `ResourceSample`

[`from django_abx_model_workers.live import ResourceSample`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/live.py#L121)

```python
class ResourceSample(TypedDict):
    sampled_at: float
    ram_bytes: int
    cpu_percent: float
    limits: dict[str, Any]
```

A resource reading with memory in bytes, CPU usage as a percentage and the limits in effect at sampling time.

### `Config`

[`from django_abx_model_workers.live import Config`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/live.py#L130)

```python
class Config(Protocol):
    def __getitem__(self, key: str, /) -> object: ...
```

Supply the named resource settings read by [`ResourceUsage`](#resourceusage) through item lookup.

### `Subprocess`

[`from django_abx_model_workers.live import Subprocess`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/live.py#L138)

```python
class Subprocess(Protocol):
    @property
    def pid(self) -> int: ...

    @property
    def returncode(self) -> int | None: ...
```

Expose the process ID and exit code to [`ResourceUsage`](#resourceusage). A running process has a `None` return code.

### `ResourceUsage`

[`from django_abx_model_workers.live import ResourceUsage`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/live.py#L148)

```python
@dataclass(kw_only=True)
class ResourceUsage:
    cpu_capacity: Callable[[], float]
    cache: str
    prefix: str
    samples: MutableMapping[str, ResourceSample]
    limits: tuple[str, ...] = ()
    ready: Event | None = None
    shared: Callable[[], bool] | None = None
    logger: logging.Logger = logging.getLogger(__name__)
    error_message: str = "Could not sample resource usage"

    async def __call__(self, task_set_id: str, processes: Mapping[Any, Subprocess], config: Config) -> None: ...

    def read(self, task_set_id: str, *, now: datetime, remote: Mapping[str, ResourceSample] | None = None) -> ResourceSample | None: ...
```

Publish local and remote samples independently of polling or open viewers.

### `DefaultStatusChoices`

[`from django_abx_model_workers.models import DefaultStatusChoices`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/models.py#L17)

```python
class DefaultStatusChoices(models.TextChoices):
    QUEUED = ("queued", "Queued")
    STARTED = ("started", "Started")
    PAUSED = ("paused", "Paused")
    COMPLETED = ("completed", "Completed")
```

The four default states of [`ModelWithQueue`](#modelwithqueue). Use [`ModelWithQueue.extend_choices()`](#modelwithqueueextend_choices) to add application states.

### `ModelWithQueue`

[`from django_abx_model_workers.models import ModelWithQueue`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/models.py#L29)

```python
class ModelWithQueue(models.Model):
    @staticmethod
    def StatusField(
        *,
        choices: "type[models.TextChoices] | Iterable[tuple[str, str | Promise]]" = DefaultStatusChoices.choices,
        default: str = DefaultStatusChoices.QUEUED,
        max_length: int = 15,
    ) -> models.CharField: ...

    @staticmethod
    def RetryAtField(
        *, default: Callable[[], datetime] = timezone.now, help_text: str = ""
    ) -> "models.DateTimeField[str | date | None, datetime | None]": ...

    @classmethod
    def status_counts(cls, queryset: models.QuerySet | None = None, statuses: Iterable[str] | None = None) -> dict[str, int]: ...

    @property
    def RETRY_AT(self) -> datetime | None: ...

    @RETRY_AT.setter
    def RETRY_AT(self, value: datetime | None) -> None: ...

    @property
    def STATE(self) -> str: ...

    @STATE.setter
    def STATE(self, value: str) -> None: ...

    @staticmethod
    def outside_runner() -> tuple[str, str | None] | None: ...

    def save(self, *args: Any, **kwargs: Any) -> None: ...

    def bump_retry_at(self, seconds: int = 10) -> None: ...

    @property
    def is_paused(self) -> bool: ...

    def safe_update(self, update_fields: dict[str, Any], *, refresh: bool = True, extra_filter: dict[str, Any] | None = None) -> bool: ...

    def pause(self, *, save: bool = True) -> bool: ...

    def resume(self, *, when: datetime | None = None, save: bool = True) -> bool: ...

    def update_and_requeue(self, *, refresh: bool = True, **kwargs: Any) -> bool: ...

    @classmethod
    def get_queue(cls): ...

    @classmethod
    def claim_for_worker(cls, obj: "ModelWithQueue", lock_seconds: int = ACTIVE_STATE_LEASE_SECONDS) -> bool: ...

    def claim_processing_lock(self, lock_seconds: int = ACTIVE_STATE_LEASE_SECONDS, *, refresh: bool = False) -> bool: ...

    @classmethod
    def extend_choices(cls, base_choices: type[models.TextChoices]): ...
```

Inherit from this abstract Django model to turn each new row into a queued job.

- `status` · `CharField` with `queued`, `started`, `paused` and `completed` by default.
- `retry_at` · `DateTimeField` set to now on creation. A worker moves it forward to reserve the job.
- `modified_at` · `DateTimeField` updated on save and when a worker claims the job.

A worker picks a row with [`get_queue()`](#modelwithqueueget_queue), calls [`claim_processing_lock()`](#modelwithqueueclaim_processing_lock) and saves the result with
[`update_and_requeue()`](#modelwithqueueupdate_and_requeue). Your app can [`pause()`](#modelwithqueuepause) or [`resume()`](#modelwithqueueresume) a job between attempts.

#### `ModelWithQueue.status_counts`

```python
@classmethod
def status_counts(cls, queryset: models.QuerySet | None = None, statuses: Iterable[str] | None = None) -> dict[str, int]: ...
```

Count jobs by status. Pass a queryset to count only a subset, or provide the statuses you want to display.

#### `ModelWithQueue.bump_retry_at`

```python
def bump_retry_at(self, seconds: int = 10) -> None: ...
```

Move this instance’s retry time forward from now by `seconds`. Save the change explicitly.

#### `ModelWithQueue.is_paused`

```python
@property
def is_paused(self) -> bool: ...
```

Return whether the job currently has the paused status.

#### `ModelWithQueue.safe_update`

```python
def safe_update(self, update_fields: dict[str, Any], *, refresh: bool = True, extra_filter: dict[str, Any] | None = None) -> bool: ...
```

Write fields in one update guarded by the primary key and any `extra_filter` conditions.
The method sets `modified_at` unless supplied. By default it reloads the row even if the guard failed.
A return value of `False` means the row was deleted or no longer matches.

#### `ModelWithQueue.pause`

```python
def pause(self, *, save: bool = True) -> bool: ...
```

Stop a job from becoming due until it is resumed. Return `False` if it cannot be paused. With `save=False`,
change only the Python object.

#### `ModelWithQueue.resume`

```python
def resume(self, *, when: datetime | None = None, save: bool = True) -> bool: ...
```

Put a paused job back in the queue for the given time, or immediately if `when` is omitted. Return whether the
change succeeded.

#### `ModelWithQueue.update_and_requeue`

```python
def update_and_requeue(self, *, refresh: bool = True, **kwargs: Any) -> bool: ...
```

Save changes only while the database still holds the loaded `retry_at`. A return value of `False`
means this attempt could not publish its result. Stop writing and let the current owner proceed.

Supply a future `retry_at` to schedule a retry, or `retry_at=None` to take the row out of the queue.
Pass the new `status` in the same call when the job changes state.

#### `ModelWithQueue.get_queue`

```python
@classmethod
def get_queue(cls): ...
```

Return rows whose retry time has arrived, earliest first. Selecting a row leaves it available to other workers.

#### `ModelWithQueue.claim_for_worker`

```python
@classmethod
def claim_for_worker(cls, obj: "ModelWithQueue", lock_seconds: int = ACTIVE_STATE_LEASE_SECONDS) -> bool: ...
```

Reserve `obj` only if its stored deadline is due and still matches the loaded value. On success,
update `retry_at` and `modified_at` in the database and on the instance. The status stays unchanged.

#### `ModelWithQueue.claim_processing_lock`

```python
def claim_processing_lock(self, lock_seconds: int = ACTIVE_STATE_LEASE_SECONDS, *, refresh: bool = False) -> bool: ...
```

Reserve a due job for 60 seconds by default. Start work only if this returns `True`. Another worker can retry
after the deadline if the first one stops.

#### `ModelWithQueue.extend_choices`

```python
@classmethod
def extend_choices(cls, base_choices: type[models.TextChoices]): ...
```

Decorate a Django `TextChoices` class to combine its states with the supplied base choices.

### `JobQuery`

[`from django_abx_model_workers.progress import JobQuery`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/progress.py#L16)

```python
class JobQuery(Protocol):
    def __call__(
        self, kinds: tuple[str, ...], /, *, statuses: tuple[str, ...], claimed_at: datetime | None = None, include_shared: bool
    ) -> QuerySet: ...
```

Supply a queryset of jobs matching the requested types, states and ownership scope for [`JobQueue`](#jobqueue).

### `Process`

[`from django_abx_model_workers.progress import Process`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/progress.py#L30)

```python
class Process(Protocol):
    stdout: str
```

Expose the process output field used by [`JobQueue.report()`](#jobqueuereport) to publish a progress sample on claim renewal.

### `JobQueue`

[`from django_abx_model_workers.progress import JobQueue`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/progress.py#L37)

```python
@dataclass
class JobQueue:
    registry: Callable[[], Mapping[str, Mapping[str, Any]]]
    process: type[Process]
    query: JobQuery
    count: Callable[[Mapping[str, Any], Sequence[str], bool], int]
    resuming: Q
    queued_status: str = "queued"
    running_status: str = "running"
    cache: str = "default"
    prefix: str = "job"

    def worker_types(self, *, scanned: bool = False) -> tuple[str, ...]: ...

    def report(self, key, counts, *, detail="", queued=False): ...

    def advance(self, key, count, *, queued=False): ...

    def clear(self, key): ...

    def rows(self, *, live=False): ...

    def pending(self) -> QuerySet: ...
```

Create one queue for the job types shown together. Workers call [`report()`](#jobqueuereport) as counts change. Each report
replaces the last sample in the cache or on the process record. The display calls [`rows()`](#jobqueuerows) to group those
samples by operation.

#### `JobQueue.worker_types`

```python
def worker_types(self, *, scanned: bool = False) -> tuple[str, ...]: ...
```

List registered job types with commands. Pass `scanned=True` to select only types with a scan step.

#### `JobQueue.report`

```python
def report(self, key, counts, *, detail="", queued=False): ...
```

Report the latest counts for one operation. Set `queued=True` until work begins. A process key
stores the JSON sample in `stdout` for the next claim renewal. Other keys use the cache for two minutes.

#### `JobQueue.advance`

```python
def advance(self, key, count, *, queued=False): ...
```

Increment a cached sample, leaving the final item pending until cleanup completes.
If the sample expired, the next [`report()`](#jobqueuereport) supplies fresh counts.

#### `JobQueue.clear`

```python
def clear(self, key): ...
```

Remove the cached sample for this key when work finishes.

#### `JobQueue.rows`

```python
def rows(self, *, live=False): ...
```

Return progress grouped by operation. With `live=True`, show only active work that has run for at least three
seconds.

#### `JobQueue.pending`

```python
def pending(self) -> QuerySet: ...
```

Return queued jobs due now, including jobs shared across workers.

### `QueuePolicy`

[`from django_abx_model_workers.queues import QueuePolicy`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/queues.py#L23)

```python
@dataclass
class QueuePolicy[Parent: "ModelWithQueue", Child: "ModelWithQueue"]:
    task_sets: type[Parent]
    tasks: type[Child]
    relation: str
    children: str
    task_order: tuple[str, ...]
    task_set_states: Sequence[str]
    task_states: Sequence[str]
    oldest: tuple[str, ...] = ("retry_at", "pk")
    newest: tuple[str, ...] = ("-retry_at", "-pk")
    shared: Callable[[], bool] = lambda: False
    owned: Callable[[], QuerySet] | None = None
    live: Callable[[], QuerySet] | None = None
    affinity: str | None = None
    matches: Callable[[str | None], bool] | None = None
    deferred: dict[Hashable, float] = field(default_factory=dict)

    def active(self) -> QuerySet[Child]: ...

    def select(self, queryset: QuerySet, *, newest_first: bool = False): ...

    def next_task_set(self, active: QuerySet[Child], *, scoped: bool = False): ...

    def next_task(self, active: QuerySet[Child], *, scoped: bool = False, preferred: object | None = None): ...

    def higher_priority(self, task_set_id: str, active: Sequence[str]) -> bool: ...

    def preferred(
        self,
        active: QuerySet[Child],
        *,
        machines: QuerySet,
        machine_id: object,
        orders: Sequence[str],
        resource: str,
        fallback: Expression,
        resolve: Callable[[str], str],
        spare: bool = False,
    ): ...

    def ready(
        self,
        pending: QuerySet[Child],
        busy: QuerySet[Child],
        slots: int,
        *,
        task_set_id: Hashable,
        resource: str,
        select: Callable[[QuerySet[Child], QuerySet[Child], int], Iterable[tuple[Hashable, str]]],
        admit: Callable[[str, float], float | None],
        defer: Callable[[Hashable, float], object],
        report: Callable[[Hashable, dict[Hashable, float], datetime | None], None],
    ) -> list: ...

    def run_spare(
        self,
        key: object,
        *,
        lock: AbstractContextManager[bool],
        read_only: Callable[[], bool],
        task: Callable[[Child], bool],
        task_set: Callable[[Parent], bool],
    ) -> None: ...

    def next_delay(self, task_set_id: Hashable) -> float: ...
```

Choose work across related Django models. Set `relation` to the child’s foreign key and `children`
to the reverse relation. Supply the runnable states for each model and the ordering within one task set.
Selection chooses candidates. The worker still needs to reserve each row.

#### `QueuePolicy.active`

```python
def active(self) -> QuerySet[Child]: ...
```

Return due children whose own status and parent’s status both allow execution.

#### `QueuePolicy.next_task_set`

```python
def next_task_set(self, active: QuerySet[Child], *, scoped: bool = False): ...
```

Choose a parent for the supplied children. An unscoped pass also considers queued parents that
have no children yet, so a newly submitted task set can start before an older backlog.

#### `QueuePolicy.next_task`

```python
def next_task(self, active: QuerySet[Child], *, scoped: bool = False, preferred: object | None = None): ...
```

Select a task within the preferred or next task set, preserving `task_order` inside the set.

#### `QueuePolicy.preferred`

```python
def preferred(
    self,
    active: QuerySet[Child],
    *,
    machines: QuerySet,
    machine_id: object,
    orders: Sequence[str],
    resource: str,
    fallback: Expression,
    resolve: Callable[[str], str],
    spare: bool = False,
): ...
```

Use fresh machine heartbeats to distribute work across peers. Treat the result as a preference
and recheck ownership when claiming the task set.

#### `QueuePolicy.ready`

```python
def ready(
    self,
    pending: QuerySet[Child],
    busy: QuerySet[Child],
    slots: int,
    *,
    task_set_id: Hashable,
    resource: str,
    select: Callable[[QuerySet[Child], QuerySet[Child], int], Iterable[tuple[Hashable, str]]],
    admit: Callable[[str, float], float | None],
    defer: Callable[[Hashable, float], object],
    report: Callable[[Hashable, dict[Hashable, float], datetime | None], None],
) -> list: ...
```

Find up to `slots` runnable IDs, scanning past blocked resources. If every candidate is blocked,
a shared worker defers locally so a peer with different limits can still take the job.

### `live_machines`

[`from django_abx_model_workers.queues import live_machines`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/queues.py#L254)

```python
def live_machines(
    machines: QuerySet, workers: QuerySet, *, relation: str = "machine_id", seconds: int = ACTIVE_STATE_LEASE_SECONDS
) -> QuerySet: ...
```

Return machines with a related worker whose database heartbeat is newer than the supplied interval in seconds.

### `TaskSetQueue`

[`from django_abx_model_workers.queues import TaskSetQueue`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/queues.py#L265)

```python
@dataclass
class TaskSetQueue[Parent: "ModelWithQueue", Child: "ModelWithQueue"]:
    task_sets: ModelQueue[Parent]
    tasks: ModelQueue[Child]
    policy: QueuePolicy[Parent, Child]
    maintenance: ModelQueue[Child]
    cleanup: Sequence[Q]
    preferred: Callable[[QuerySet[Child]], Hashable | None] | None = None
    allowed: Callable[[], bool] | None = None

    def run_due(self, task_set_id=None, *, busy: Callable[[], bool] | None = None, maintain: bool = True) -> bool: ...
```

Combine queues for parents, tasks and maintenance with a [`QueuePolicy`](#queuepolicy). Pass [`run_due`](#tasksetqueuerun_due) to a
[`Scheduler`](#scheduler) to handle one unit of work per pass.

#### `TaskSetQueue.run_due`

```python
def run_due(self, task_set_id=None, *, busy: Callable[[], bool] | None = None, maintain: bool = True) -> bool: ...
```

Try due children, queued parents and started work before maintenance. Supply `task_set_id`
to restrict this pass to one parent, or `maintain=False` to leave cleanup to another worker.

### `reconcile_task_set`

[`from django_abx_model_workers.queues import reconcile_task_set`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/queues.py#L316)

```python
def reconcile_task_set(
    task_set: "ModelWithQueue",
    tasks: QuerySet["ModelWithQueue"],
    *,
    runnable: Iterable[str],
    open_states: Iterable[str],
    lock_seconds: int,
    finished: Callable[[], bool],
    finish: Callable[[], object],
) -> bool | None: ...
```

Check child deadlines and the parent reservation before starting a task set. Start work only
when this returns `None`. A result of `True` means the pass handled the transition. `False` leaves
the task set for another pass.

### `recover_tasks`

[`from django_abx_model_workers.queues import recover_tasks`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/queues.py#L367)

```python
def recover_tasks(
    task_sets: QuerySet["ModelWithQueue"],
    tasks: QuerySet["ModelWithQueue"],
    interrupted: QuerySet,
    *,
    relation: str,
    eligible: Q,
    now: datetime,
) -> int: ...
```

Requeue interrupted tasks that still match the loaded deadline and active status. Bring queued
parents forward with them and mark other interrupted tasks due for review. Return the number of tasks updated.

### `recover_task_sets`

[`from django_abx_model_workers.queues import recover_task_sets`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/queues.py#L399)

```python
def recover_task_sets(task_sets: QuerySet["ModelWithQueue"], active: QuerySet, due: QuerySet, *, now: datetime) -> tuple[int, int, int]: ...
```

Requeue interrupted parents. Return counts for parents with due children, only delayed children
and no active children, in that order. Use correlated `active` and `due` querysets scoped to the parent.

### `task_pressure`

[`from django_abx_model_workers.resource_admission import task_pressure`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/resource_admission.py#L33)

```python
def task_pressure(reason: str | None, *, active: int, io_full_percent: float) -> str | None: ...
```

Return the pressure reason that blocks another task, or `None` when the current load permits admission.

### `task_memory_requirement`

[`from django_abx_model_workers.resource_admission import task_memory_requirement`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/resource_admission.py#L49)

```python
def task_memory_requirement(observed_cost: int, *, active: bool) -> int: ...
```

Estimate the extra bytes needed for a task. An idle worker caps its estimate so a cheaper task can establish a new sample.

### `zfs_arc_reclaimable_bytes`

[`from django_abx_model_workers.resource_admission import zfs_arc_reclaimable_bytes`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/resource_admission.py#L56)

```python
def zfs_arc_reclaimable_bytes(meminfo: dict[str, int], arc: dict[str, int], pc_percent: int) -> int: ...
```

Estimate clean ZFS data outside Linux MemAvailable, in bytes.
A container can see a virtualized meminfo alongside host-wide ARC stats.

### `zram_swap_identifiers`

[`from django_abx_model_workers.resource_admission import zram_swap_identifiers`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/resource_admission.py#L73)

```python
def zram_swap_identifiers(sys_block: Path = Path("/sys/block")) -> set[str]: ...
```

Return zram block names and major:minor IDs known to sysfs.

### `swap_source_identifiers`

[`from django_abx_model_workers.resource_admission import swap_source_identifiers`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/resource_admission.py#L86)

```python
def swap_source_identifiers(filename: str) -> set[str]: ...
```

Identify a swap source by its visible name and, for block devices, ID.

### `disk_backed_swap_free_bytes`

[`from django_abx_model_workers.resource_admission import disk_backed_swap_free_bytes`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/resource_admission.py#L98)

```python
def disk_backed_swap_free_bytes(swaps: str, zram_identifiers: set[str]) -> int: ...
```

Sum free active swap except zram, whose capacity is already backed by RAM.

### `host_swap_free_bytes`

[`from django_abx_model_workers.resource_admission import host_swap_free_bytes`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/resource_admission.py#L117)

```python
def host_swap_free_bytes(meminfo_swap_free: int) -> int: ...
```

Use only independently backed swap as extra capacity on Linux.

### `ProcessTreeMemorySample`

[`from django_abx_model_workers.resource_admission import ProcessTreeMemorySample`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/resource_admission.py#L185)

```python
class ProcessTreeMemorySample(NamedTuple):
    finished_unix_ns: int
    pss_bytes: int
    swap_bytes: int
    rss_fallback_bytes: int

    @property
    def total_bytes(self) -> int: ...
```

A process tree reading with proportional memory, swap and the resident bytes counted where proportional usage was unavailable.

### `ResourceAdmission`

[`from django_abx_model_workers.resource_admission import ResourceAdmission`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/resource_admission.py#L198)

```python
class ResourceAdmission:
    def slow_pending_requests(self, now: float) -> int: ...

    @staticmethod
    def cpu_capacity() -> float: ...

    def __init__(self): ...

    def defer(
        self,
        task_set,
        children,
        *,
        runnable,
        minimum_free: Callable[[], int],
        excluded=(),
        active=None,
        required_memory=None,
        claimed=None,
        requeue=True,
        pressure_reason=None,
        logger=logging.getLogger(__name__),
        message="Admission deferred for task set %s: %s",
    ) -> bool: ...

    def task_limit(self, configured: int) -> int: ...

    def http_workers(self) -> int: ...

    def observe_http_cpu(self, source: str, used: float, capacity: float, now: float) -> float | None: ...

    def sustained_http_limit(self, limit: int | None, *, slow: int, now: float) -> int | None: ...

    def http_request_limit(self, workers: int, active: int) -> int | None: ...

    def http_limit(self, workers: int, active: int) -> int | None: ...

    def concurrency_limit(self, ceiling: int, *, pressure: bool, now: float, partial_pressure: bool = False, initial: int = 1) -> int: ...

    def additional_task_slots(
        self,
        configured: int,
        active: int,
        observed_cost: int | None,
        *,
        task_set_id: str | None = None,
        minimum_free: int = 0,
        active_memory: int | None = None,
        initial: int = 1,
    ) -> int: ...

    def task_slot_decision(
        self,
        configured: int,
        active: int,
        observed_cost: int | None,
        *,
        task_set_id: str | None = None,
        minimum_free: int = 0,
        active_memory: int | None = None,
        initial: int = 1,
    ) -> tuple[int, str | None]: ...

    def refill_slots(
        self, configured: int, active: int, slots: int, *, now: float, partial: bool = False, initial: int = 1
    ) -> tuple[int, int]: ...

    @staticmethod
    def slots_for_headroom(
        configured: int, active: int, observed_cost: int | None, available: int, *, active_memory: int | None = None
    ) -> int: ...

    def http_memory_headroom(self, *, minimum_free: int = 0, required_memory: int = 0, gaps: dict[str, int] | None = None) -> int: ...

    def memory_headroom(
        self,
        *,
        minimum_free: int = 0,
        required_memory: int = 0,
        include_swap: bool = True,
        respect_high: bool = False,
        reserve_fraction: float = 0,
        gaps: dict[str, int] | None = None,
    ) -> int: ...

    def process_tree_memory(self) -> int | None: ...

    def sample_process_tree_memory(self) -> ProcessTreeMemorySample | None: ...

    def observe_stalls(self, source: str, total: int, avg10: float, sampled_at: float, threshold: float) -> bool: ...

    def observe_cpu_throttling(self, source: str, throttled: int, sampled_at: float, period_usec: int) -> bool: ...

    def resource_pressure(
        self, *, required_memory: int | None = None, minimum_free: int = 0, active_tasks: int | None = None
    ) -> str | None: ...
```

Share one instance across batches of work. [`TaskRunner`](#taskrunner) records the memory cost of completed jobs here. Before
starting more jobs, the runner combines that estimate with current memory and CPU limits to decide how many can
run together.

#### `ResourceAdmission.task_limit`

```python
def task_limit(self, configured: int) -> int: ...
```

Return a concurrency limit for the given setting. Use zero to let the worker choose a limit.

#### `ResourceAdmission.http_request_limit`

```python
def http_request_limit(self, workers: int, active: int) -> int | None: ...
```

Calculate a request limit for the current worker count and active requests. `None` leaves requests unrestricted.

#### `ResourceAdmission.additional_task_slots`

```python
def additional_task_slots(
    self,
    configured: int,
    active: int,
    observed_cost: int | None,
    *,
    task_set_id: str | None = None,
    minimum_free: int = 0,
    active_memory: int | None = None,
    initial: int = 1,
) -> int: ...
```

Return the slot count from [`task_slot_decision()`](#resourceadmissiontask_slot_decision) when the caller only needs the remaining capacity.

#### `ResourceAdmission.task_slot_decision`

```python
def task_slot_decision(
    self,
    configured: int,
    active: int,
    observed_cost: int | None,
    *,
    task_set_id: str | None = None,
    minimum_free: int = 0,
    active_memory: int | None = None,
    initial: int = 1,
) -> tuple[int, str | None]: ...
```

Return the number of additional tasks that can start and a reason when resources prevent admission.
Supply memory estimates in bytes. The decision accounts for active tasks, free space reserved by
`minimum_free` and recent pressure. Partial pressure can still allow one task to make progress.

#### `ResourceAdmission.process_tree_memory`

```python
def process_tree_memory(self) -> int | None: ...
```

Return memory use for this process and its descendants in bytes, or `None` when unavailable.

### `ExecutionEvent`

[`from django_abx_model_workers.runner import ExecutionEvent`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/runner.py#L15)

```python
type ExecutionEvent = BaseEvent | AbstractAsyncContextManager[BaseEvent | None]
```

### `AbortEvent`

[`from django_abx_model_workers.runner import AbortEvent`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/runner.py#L18)

```python
class AbortEvent(Protocol):
    user_initiated: bool
    error: str

    def __init__(self, *, user_initiated: bool, error: str): ...
```

The application’s abort event must inherit from `abxbus.BaseEvent` and accept `user_initiated`
and `error`. Pass its class to [`TaskSetRunner`](#tasksetrunner). The worker and application services observe the same
event instance, whether it came from a signal or another service.

### `TaskPolicy`

[`from django_abx_model_workers.runner import TaskPolicy`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/runner.py#L30)

```python
class TaskPolicy(Protocol):
    refill: asyncio.Event | None

    def active(self, tracked: int, /) -> int: ...
```

Count active tasks with `active(tracked)`. An algorithm may supply an `asyncio.Event` as
`refill` to wake the scheduler as soon as it can start more work.

### `TaskRunner`

[`from django_abx_model_workers.runner import TaskRunner`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/runner.py#L40)

```python
class TaskRunner[Policy: TaskPolicy = TaskPolicy]:
    def __init__(self, admission: ResourceAdmission | None = None, *, bus: EventBus | None = None) -> None: ...

    @property
    def resource_deferred(self) -> bool: ...

    def stopped(self, task_id: str) -> bool: ...

    def wake(self) -> None: ...

    async def on_TaskStopEvent(self, event: TaskStopEvent) -> None: ...

    def other_slots(self) -> int: ...

    async def heartbeat_active_leases(self) -> None: ...

    async def admission_stopped(self) -> bool: ...

    async def wait_for_resource_admission(self) -> bool: ...

    async def refill(self) -> None: ...

    async def start_task(self, task_id: str, event: ExecutionEvent) -> asyncio.Task[None] | None: ...

    async def deliver(self, event: ExecutionEvent, *, parent: BaseEvent | None = None) -> None: ...

    async def stop_tasks(self) -> None: ...

    async def wait_for_tasks(self, *, refill: Callable[[], Awaitable[None]] | None = None, drain: bool = False) -> bool: ...
```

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

#### `TaskRunner.resource_deferred`

```python
@property
def resource_deferred(self) -> bool: ...
```

True while the last admission decision deferred work because of resource pressure.

#### `TaskRunner.stopped`

```python
def stopped(self, task_id: str) -> bool: ...
```

Return whether the runner recorded a [`TaskStopEvent`](#taskstopevent) for this ID. Collecting the result clears the request.

#### `TaskRunner.wake`

```python
def wake(self) -> None: ...
```

Wake the scheduler when a task finishes or a slot becomes available before completion.

#### `TaskRunner.heartbeat_active_leases`

```python
async def heartbeat_active_leases(self) -> None: ...
```

Override this method to extend database reservations for tasks that are still running.

#### `TaskRunner.refill`

```python
async def refill(self) -> None: ...
```

Override this method to start more tasks when capacity becomes available.

#### `TaskRunner.start_task`

```python
async def start_task(self, task_id: str, event: ExecutionEvent) -> asyncio.Task[None] | None: ...
```

Schedule the application event and return its asyncio task. A duplicate ID returns `None`,
even if the earlier task finished but its result is still waiting to be collected.

Pass a `BaseEvent` directly, or an async context manager that yields one. The runner enters the
context inside the scheduled task so the task can be cancelled during setup. Yield `None` to
skip dispatch if the row became ineligible. The scope stays open through handler completion.

#### `TaskRunner.deliver`

```python
async def deliver(self, event: ExecutionEvent, *, parent: BaseEvent | None = None) -> None: ...
```

Emit one event, wait for its handlers and propagate their errors. With `parent`, the
event becomes a child of that event. Without it, the runner starts a new root on its bus.

#### `TaskRunner.stop_tasks`

```python
async def stop_tasks(self) -> None: ...
```

Give active tasks up to five seconds to finish, then cancel and drain the rest.
An abort skips the grace period. Draining never starts more work.

#### `TaskRunner.wait_for_tasks`

```python
async def wait_for_tasks(self, *, refill: Callable[[], Awaitable[None]] | None = None, drain: bool = False) -> bool: ...
```

Collect finished tasks, renew active leases and call [`refill()`](#taskrunnerrefill) as capacity changes.
Pass a custom [`refill`](#taskrunnerrefill) to limit the next selection, or `drain=True` to finish only tracked work.

Return `True` after a normal pass or `False` when draining or stopped. A task failure stops
refills while siblings settle. A single failure propagates directly, multiple failures raise
`ExceptionGroup`, and unexpected cancellation propagates as `CancelledError`.

### `read_checkpoint`

[`from django_abx_model_workers.scanner import read_checkpoint`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scanner.py#L17)

```python
def read_checkpoint(path): ...
```

Load scan progress from JSON, returning an empty dictionary for a missing or invalid file.

### `save_checkpoint`

[`from django_abx_model_workers.scanner import save_checkpoint`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scanner.py#L27)

```python
def save_checkpoint(path, completed): ...
```

Write scan progress atomically, or remove the checkpoint when the supplied dictionary is empty.

### `Scan`

[`from django_abx_model_workers.scanner import Scan`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scanner.py#L39)

```python
type Scan = Callable[[dict[str, Any], int, dict | None], int]
```

### `RecentScan`

[`from django_abx_model_workers.scanner import RecentScan`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scanner.py#L42)

```python
class RecentScan(Protocol):
    def __call__(self, config: object, scanner: dict, history: dict | None = None, /) -> int: ...
```

Check recent changes before a full scan. Return the amount of the shared scan budget used.

### `Scanner`

[`from django_abx_model_workers.scanner import Scanner`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scanner.py#L48)

```python
class Scanner[Config = object]:
    def __init__(
        self,
        checkpoint: Path | Callable[[], Path],
        scans: Callable[[], Iterable[Scan]],
        *,
        interval: int = 1800,
        budget: int = 20,
        settle_seconds: int = 3600,
        admission: ResourceAdmission | None = None,
        target: Callable[[], str | None] | None = None,
        previous_jobs: Callable[[Iterable[str]], Iterable[Mapping[str, object]]] | None = None,
        exited: str = "exited",
        recent: RecentScan | None = None,
        recent_key: str = "recent",
        close: Callable[[], None] | None = None,
        operation: Callable[[Config | None], AbstractContextManager] = nullcontext,
        name: str = "rescan",
        logger: logging.Logger = logging.getLogger(__name__),
    ): ...

    def start(self, config: Config | None = None, state=None, *, history=True): ...

    def __call__(self, listings: dict | None = None, *, config: Config | None = None, state=None, history=True) -> None: ...
```

Create one scanner per checkpoint file. Each pass gives your scan functions the previous state and a shared work
budget. They update the state and report how much work they did. The scanner saves the new state as JSON so the
next pass can continue where it stopped.

#### `Scanner.start`

```python
def start(self, config: Config | None = None, state=None, *, history=True): ...
```

Start a background scan unless the previous one is still running.

### `notify_db_change`

[`from django_abx_model_workers.scheduler import notify_db_change`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scheduler.py#L19)

```python
def notify_db_change(channel: str) -> None: ...
```

Notify PostgreSQL listeners on `channel`. Inside a transaction the notification arrives on commit.
SQLite workers detect changes to the database file automatically.

### `wait_for_db_change`

[`from django_abx_model_workers.scheduler import wait_for_db_change`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scheduler.py#L30)

```python
def wait_for_db_change(channel: str, active: Callable[[], bool], *, recent: bool = False, timeout: float = 2) -> None: ...
```

Wait up to `timeout` seconds while `active()` remains true. PostgreSQL listens on `channel`
before rechecking the condition. On SQLite a change in `PRAGMA data_version` prompts a recheck.

### `first_due_id`

[`from django_abx_model_workers.scheduler import first_due_id`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scheduler.py#L74)

```python
def first_due_id(
    queryset: QuerySet,
    *,
    due: QuerySet | None = None,
    ordering: tuple[str, ...] = ("retry_at", "pk"),
    affinity=None,
    matches: Callable[[str | None], bool] | None = None,
    newest_first: bool = False,
) -> Hashable | None: ...
```

Select the first eligible primary key, or `None`. The default order is earliest deadline first,
then primary key. Use `newest_first=True` to reverse the ordering. With `affinity`, supply `matches`
to skip jobs assigned to other machines. Claim the selected row before starting work.

### `run_pending`

[`from django_abx_model_workers.scheduler import run_pending`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scheduler.py#L119)

```python
def run_pending[Config](
    run_next: Callable[[], bool],
    *,
    daemon: bool = False,
    idle_seconds: float = 2.0,
    check_shutdown: Callable[[], None] | None = None,
    read_only: Callable[[], bool] | None = None,
    recover: Callable[[], object] | None = None,
    scanner: Scanner[Config] | None = None,
    config: Config | None = None,
    optimize: Callable[[], object] | None = None,
    next_delay: Callable[[], float] | None = None,
    wait: Callable[[datetime, float], None] | None = None,
    operation: Callable[[], AbstractContextManager] = nullcontext,
    logger: logging.Logger = logging.getLogger(__name__),
) -> int: ...
```

Call `run_next()` until the queue is idle. Return `0` when drained or `1` if the database is
read-only. Return a positive number of seconds from `next_delay()` to wait for deferred work before exiting.

Use `daemon=True` to keep checking for new work. In this mode `recover` runs every 30 seconds even on a
busy queue. The scanner and database optimization run on idle passes. Pass a [`Scheduler`](#scheduler) to combine queues.

### `Selector`

[`from django_abx_model_workers.scheduler import Selector`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scheduler.py#L196)

```python
class Selector(Protocol):
    def __call__(self, queryset: QuerySet, *, newest_first: bool = False) -> Hashable | None: ...
```

Select a primary key for [`ModelQueue`](#modelqueue), or return `None` when the queryset has no eligible job.

### `ModelQueue`

[`from django_abx_model_workers.scheduler import ModelQueue`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scheduler.py#L203)

```python
@dataclass
class ModelQueue[Row: Model]:
    model: type[Row]
    process: Callable[[Row], bool]
    select: Selector = first_due_id
    owned: Callable[[Row], bool] | None = None

    def run_id(self, pk, *, allowed: Callable[[], bool] | None = None) -> bool: ...

    def run_due(self, queryset: QuerySet[Row], *, allowed: Callable[[], bool] | None = None, newest_first: bool = False) -> bool: ...

    def due(self, **scope) -> QuerySet[Row]: ...
```

Create one queue per model and handler. On each [`run_due()`](#modelqueuerun_due) call, the queue selects a due row and reloads it.
Your handler must claim the row before doing work, save the outcome and return whether it handled the job.

#### `ModelQueue.run_id`

```python
def run_id(self, pk, *, allowed: Callable[[], bool] | None = None) -> bool: ...
```

Reload the selected row and check `allowed()` before calling `process`. A deleted row, a handled
job or a row recognized by `owned` returns `True` so the scheduler can select again.

#### `ModelQueue.run_due`

```python
def run_due(self, queryset: QuerySet[Row], *, allowed: Callable[[], bool] | None = None, newest_first: bool = False) -> bool: ...
```

Select one due job, reload it from the database and pass it to the handler if allowed.

#### `ModelQueue.due`

```python
def due(self, **scope) -> QuerySet[Row]: ...
```

Return rows whose retry time has arrived. Additional keyword arguments filter the queryset.

### `Scheduler`

[`from django_abx_model_workers.scheduler import Scheduler`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scheduler.py#L238)

```python
@dataclass
class Scheduler:
    queues: Sequence[Callable[[], bool]]
    before: Sequence[Callable[[], None]] = ()
    idle: Sequence[Callable[[], object]] = ()

    def __call__(self) -> bool: ...
```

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

### `BackgroundJob`

[`from django_abx_model_workers.scheduler import BackgroundJob`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scheduler.py#L273)

```python
class BackgroundJob:
    def __init__(self, name: str): ...

    def start(
        self, pending: Callable[[datetime | None], bool], run: Callable[[datetime | None], None], after: Callable[[], None], *, full: bool
    ): ...
```

Keep one instance per recurring job. Call [`start()`](#backgroundjobstart) on each pass. It checks for pending work since the previous
start time, remembers the new start time and runs one batch in a thread. Calls during an active batch leave it
running.

#### `BackgroundJob.start`

```python
def start(
    self, pending: Callable[[datetime | None], bool], run: Callable[[datetime | None], None], after: Callable[[], None], *, full: bool
): ...
```

Start a thread if work is pending and the previous batch has finished. A full check passes `None` instead of the
last start time.

### `Schedule`

[`from django_abx_model_workers.scheduler import Schedule`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scheduler.py#L315)

```python
class Schedule(Protocol):
    def is_due(self, now: datetime, /) -> bool: ...

    def dispatch_if_due(self, now: datetime, /) -> None: ...
```

Check and dispatch a schedule against the same timestamp. Recheck eligibility at dispatch if several workers can run it.

### `dispatch_schedules`

[`from django_abx_model_workers.scheduler import dispatch_schedules`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scheduler.py#L322)

```python
def dispatch_schedules(schedules: Callable[[], Iterable[Schedule]]) -> bool: ...
```

Check all schedules against one timestamp. Call `dispatch_if_due(now)` for each due entry.
The result is always `False` so a scheduler can continue checking queues.

### `Periodic`

[`from django_abx_model_workers.scheduler import Periodic`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scheduler.py#L334)

```python
@dataclass
class Periodic:
    interval: float
    services: Sequence[Callable[[], object]]
    last: float = float("-inf")

    def __call__(self) -> bool: ...
```

Run the services immediately on the first call and then at most once per `interval` seconds.
The scheduler drives the clock. Returning `False` lets other queues run on the same pass.

### `Retained`

[`from django_abx_model_workers.scheduler import Retained`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scheduler.py#L352)

```python
class Retained(Protocol):
    @classmethod
    def delete_expired(cls, *, batch_size: int, backfill_missing: bool, backfill_cursors: dict = ...) -> object: ...
```

Implement batch deletion for [`Retention`](#retention). During repair, use the supplied cursors to resume checking missing deadlines.

### `Retention`

[`from django_abx_model_workers.scheduler import Retention`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scheduler.py#L360)

```python
@dataclass
class Retention:
    models: Sequence[type[Retained]]
    batch_size: int = 100
    cursors: dict = field(default_factory=dict)

    def expire(self) -> None: ...

    def repair(self) -> None: ...
```

Run bounded cleanup for models implementing `delete_expired()`. Schedule [`expire()`](#retentionexpire) during
normal operation and [`repair()`](#retentionrepair) on idle passes to fill in missing deadlines.

#### `Retention.expire`

```python
def expire(self) -> None: ...
```

Delete up to `batch_size` expired rows per model using existing deadlines.

#### `Retention.repair`

```python
def repair(self) -> None: ...
```

Include rows with missing deadlines and continue from the previous pass’s cursor for each model.

### `BackgroundService`

[`from django_abx_model_workers.scheduler import BackgroundService`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scheduler.py#L384)

```python
@dataclass
class BackgroundService:
    job: BackgroundJob
    interval: float
    pending: Callable[[datetime | None], bool]
    run: Callable[[datetime | None], None]
    after: Callable[[], None]
    before: Callable[[], None]
    sweep: Callable[[], bool]
    next_check: float = 0.0

    def __call__(self, full: bool = False) -> bool: ...
```

Check a [`BackgroundJob`](#backgroundjob) at most once per `interval` seconds. Call with `full=True` to ignore
the interval and include a sweep when the regular check finds no pending work.

### `dispatch`

[`from django_abx_model_workers.scheduler import dispatch`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/scheduler.py#L407)

```python
def dispatch[Row: Model](
    row: Row,
    *,
    lock: AbstractContextManager[bool | None],
    process: Callable[[Row], bool],
    fields: Sequence[str] | None = None,
    reload: bool = False,
) -> bool: ...
```

Enter the supplied lock, reload the row and return the result of `process(row)`. A lock yielding
`False` or a row deleted before the refresh returns `False`. Pass `fields` to limit the refresh or
`reload=True` to give the handler a new instance.

### `run_in_thread`

[`from django_abx_model_workers.task_sets import run_in_thread`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/task_sets.py#L37)

```python
def run_in_thread(run: Callable[[], None], *, name: str) -> None: ...
```

Run directly on the main thread or use a new thread with the caller’s context. Wait for completion and propagate errors.

### `AdmissionOptions`

[`from django_abx_model_workers.task_sets import AdmissionOptions`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/task_sets.py#L60)

```python
class AdmissionOptions(TypedDict, total=False):
    excluded: Sequence[str]
    active: int | None
    required_memory: int | None
    claimed: tuple[str, str, datetime] | None
    requeue: bool
    pressure_reason: str | None
```

Keyword arguments the runner can pass to [`TaskSetRunner.defer()`](#tasksetrunnerdefer). `excluded` lists tracked IDs,
`active` counts occupied slots and `required_memory` is measured in bytes. `claimed` identifies a
reservation by ID, status and deadline. `requeue` allows a guarded return to the queue.
`pressure_reason` carries the decision already made during refill.

### `TaskLimits`

[`from django_abx_model_workers.task_sets import TaskLimits`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/task_sets.py#L75)

```python
class TaskLimits(TaskPolicy, Protocol):
    initial: int

    def update_limits(self, config: Any) -> None: ...

    def capacity(self, tracked: int, window: int) -> tuple[int, int]: ...

    async def first_batch[K](
        self, ids: Sequence[K], slots: int, pending: Callable[[Sequence[K | str], int], Awaitable[list[K]]], /
    ) -> Iterable[K]: ...
```

Set `runner.algorithm` to a policy with an initial slot count, a refill signal and three operations.
`update_limits(config)` applies current settings. `capacity(tracked, window)` returns the active
count and remaining room. `first_batch(ids, slots, pending)` chooses the first IDs asynchronously.

### `TaskSetRunner`

[`from django_abx_model_workers.task_sets import TaskSetRunner`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/task_sets.py#L90)

```python
class TaskSetRunner[TaskSet, Key, Config, Policy: TaskLimits = TaskLimits](TaskRunner[Policy], ABC):
    def __init__(
        self,
        task_set: TaskSet,
        *,
        task_set_id: str,
        abort_event: type[AbortEvent],
        admission: ResourceAdmission,
        slots: dict[str, int] | None = None,
        bus: EventBus | None = None,
    ): ...

    async def enqueue(self, key: Key, /) -> None: ...

    @abstractmethod
    def task_set_event(self) -> ExecutionEvent: ...

    @abstractmethod
    def task_event(self, task_id: str) -> ExecutionEvent: ...

    @abstractmethod
    def pending(self, active: Sequence[Key | str], slots: int, /) -> list[Key]: ...

    @abstractmethod
    def limits(self, config: Config) -> tuple[int, int, int]: ...

    @abstractmethod
    def configuration(self) -> Config: ...

    @abstractmethod
    def defer(self, **kwargs: Unpack[AdmissionOptions]) -> bool: ...

    def higher_priority(self, active: list[str]) -> bool: ...

    def other_slots(self) -> int: ...

    @classmethod
    def start(
        cls,
        create: Callable[[], Self],
        *,
        name: str,
        operation: Callable[[], AbstractContextManager],
        check_shutdown: Callable[[], None],
        retry_deferred: bool = False,
    ) -> None: ...

    def run_task_set(self) -> None: ...

    async def run(self) -> None: ...

    async def measure_initial_cost(self) -> None: ...

    def interrupt_handlers(self, interrupt: Callable[[], None], *, interactive: bool) -> dict[signal.Signals, Callable[[], None]]: ...

    @property
    def user_aborted(self) -> bool: ...

    def request_abort(self, *, user: bool = False, error: str = "") -> None: ...

    async def on_abort(self, event: AbortEvent) -> None: ...

    @property
    def draining(self) -> bool: ...

    @property
    def prompting(self) -> bool: ...

    async def interrupt_choice(self) -> Literal["abort", "retry", "skip"]: ...

    def choose_interrupt_action(self, choice: Literal["abort", "retry", "skip"]) -> None: ...

    def shutdown(self, sig: signal.Signals, *, daemon: bool) -> None: ...

    async def cancelled(self) -> bool: ...

    async def abort_requested(self) -> bool: ...

    async def watch(
        self,
        *,
        poll_interval: float = 1.0,
        check: Callable[[list[str]], Awaitable[None]] | None = None,
        interval: float = 60,
        error_message: str = "Could not check active tasks",
    ) -> bool: ...

    async def admit_task(self) -> bool: ...

    @asynccontextmanager
    async def services(self, *services: Coroutine[Any, Any, None], watcher: Coroutine[Any, Any, None] | None = None): ...

    def active_ids(self) -> list[str]: ...

    async def renew_task_set(self, until: datetime) -> None: ...

    async def renew_task(self, key: str, until: datetime) -> bool | None: ...

    async def stop_requested_tasks(self) -> None: ...

    @staticmethod
    def spare_task_set() -> Hashable | None: ...

    @staticmethod
    def run_spare(key: Hashable, /) -> None: ...

    def execution_interrupted(self) -> bool: ...

    async def admission_stopped(self, *, refresh_config: bool = False) -> bool: ...

    async def wait_for_resource_admission(self, *, claimed: tuple[str, str, datetime] | None = None) -> bool: ...

    async def heartbeat_active_leases(self) -> None: ...

    async def admission_capacity(self, config: Config) -> tuple[list[str], int, str | None] | None: ...

    async def refill(self) -> None: ...

    async def run_batch(self, event: BaseEvent, ids: Sequence[Key], config: Config, *, explicit: bool, first: list[Key]) -> None: ...
```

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

#### `TaskSetRunner.enqueue`

```python
async def enqueue(self, key: Key, /) -> None: ...
```

Check admission, convert the selected key to a string ID and schedule its application event.

#### `TaskSetRunner.task_set_event`

```python
@abstractmethod
def task_set_event(self) -> ExecutionEvent: ...
```

Return the parent application event after admission and startup. An async context manager
can keep shared services alive for the whole execution or yield `None` if there is no work.

#### `TaskSetRunner.task_event`

```python
@abstractmethod
def task_event(self, task_id: str) -> ExecutionEvent: ...
```

Return the event for one task ID, or an async context manager that yields it.
Load per-task state inside the context when setup and final writes must share a lease.
See [`TaskRunner.start_task()`](#taskrunnerstart_task) for duplicate IDs and skipped dispatch.

#### `TaskSetRunner.pending`

```python
@abstractmethod
def pending(self, active: Sequence[Key | str], slots: int, /) -> list[Key]: ...
```

Return up to `slots` eligible task IDs in scheduling order. Exclude IDs in `active`.
Return an empty list when no task is due. This synchronous method can query Django directly.

#### `TaskSetRunner.limits`

```python
@abstractmethod
def limits(self, config: Config) -> tuple[int, int, int]: ...
```

Return the configured concurrency, minimum free memory in bytes and number of blocked slots, in that order.

#### `TaskSetRunner.configuration`

```python
@abstractmethod
def configuration(self) -> Config: ...
```

Load the settings used for the next admission decision. The runner reads them again when refilling the queue.

#### `TaskSetRunner.defer`

```python
@abstractmethod
def defer(self, **kwargs: Unpack[AdmissionOptions]) -> bool: ...
```

Return `True` when work must wait. If `requeue` is set, check the supplied claim before
changing its retry deadline. Otherwise the foreground worker can wait while keeping its reservation.

#### `TaskSetRunner.start`

```python
@classmethod
def start(
    cls,
    create: Callable[[], Self],
    *,
    name: str,
    operation: Callable[[], AbstractContextManager],
    check_shutdown: Callable[[], None],
    retry_deferred: bool = False,
) -> None: ...
```

Create and run a task set inside `operation()` with fresh Django connections.
Check shutdown before constructing the runner. With `retry_deferred=True`, allow a recheck
interval after a pressure deferral before returning to the caller.

#### `TaskSetRunner.run_task_set`

```python
def run_task_set(self) -> None: ...
```

Start the runner from synchronous code. When runners share a `slots` dictionary,
reserve a slot for this task set and remove its entry on exit, including on failure.

#### `TaskSetRunner.run`

```python
async def run(self) -> None: ...
```

Run one task set from an async caller. The runner owns the bus through shutdown.
On failure it still attempts each cleanup step, raises the primary error and attaches
later failures as notes. A user abort raises `KeyboardInterrupt` after cleanup.

#### `TaskSetRunner.user_aborted`

```python
@property
def user_aborted(self) -> bool: ...
```

True when the recorded abort came from the user. A displaced worker can also stop without user action.

#### `TaskSetRunner.request_abort`

```python
def request_abort(self, *, user: bool = False, error: str = "") -> None: ...
```

Record and emit the application’s [`AbortEvent`](#abortevent) immediately. Use `user=True` for
an operator’s choice or `error` to report a resource failure. With neither, an interrupted
worker leaves publication to the next owner.

#### `TaskSetRunner.interrupt_choice`

```python
async def interrupt_choice(self) -> Literal["abort", "retry", "skip"]: ...
```

Wait for the terminal owner to supply `"abort"`, `"retry"` or `"skip"`. An external abort also ends the wait.

#### `TaskSetRunner.choose_interrupt_action`

```python
def choose_interrupt_action(self, choice: Literal["abort", "retry", "skip"]) -> None: ...
```

Resolve the pending prompt. Choosing `"abort"` also requests a user abort.
The application decides how to run a retry or skip the interrupted work.

#### `TaskSetRunner.shutdown`

```python
def shutdown(self, sig: signal.Signals, *, daemon: bool) -> None: ...
```

Request an abort and cancel the running task so its cleanup can finish.
A daemon signalled before startup exits with status `128 + signal number`.

#### `TaskSetRunner.watch`

```python
async def watch(
    self,
    *,
    poll_interval: float = 1.0,
    check: Callable[[list[str]], Awaitable[None]] | None = None,
    interval: float = 60,
    error_message: str = "Could not check active tasks",
) -> bool: ...
```

Poll for cancellation and individual task stops. Return `True` when the caller needs to
announce cancellation or `False` when an abort already reached the runner. An optional
`check` receives the active IDs at the slower `interval`.

#### `TaskSetRunner.admit_task`

```python
async def admit_task(self) -> bool: ...
```

Return whether another task can start. Reuse the startup reservation once,
then check pressure and stop requests before scheduling each additional task.

#### `TaskSetRunner.services`

```python
@asynccontextmanager
async def services(self, *services: Coroutine[Any, Any, None], watcher: Coroutine[Any, Any, None] | None = None): ...
```

Run background coroutines inside `async with runner.services(...)`. The context yields
their tasks, cancels all of them on exit and waits for shutdown. Supply a cancellation
`watcher` to share one database poll across the running tasks.

#### `TaskSetRunner.active_ids`

```python
def active_ids(self) -> list[str]: ...
```

Return the tracked IDs that are still running and have no recorded stop request.

#### `TaskSetRunner.renew_task_set`

```python
async def renew_task_set(self, until: datetime) -> None: ...
```

Override to extend the parent’s lease to `until`. Check the stored owner before writing.

#### `TaskSetRunner.renew_task`

```python
async def renew_task(self, key: str, until: datetime) -> bool | None: ...
```

Extend one task’s lease to `until`. Return `False` on lost ownership. The runner checks
for explicit stop requests before issuing [`TaskStopEvent`](#taskstopevent) with `reason="ownership"`.

#### `TaskSetRunner.stop_requested_tasks`

```python
async def stop_requested_tasks(self) -> None: ...
```

Override to read external stop requests and emit [`TaskStopEvent`](#taskstopevent) for affected IDs.

#### `TaskSetRunner.execution_interrupted`

```python
def execution_interrupted(self) -> bool: ...
```

Check whether the process lost ownership or stopped without a user decision or reported error.
An interrupted execution must leave durable results to its successor.

#### `TaskSetRunner.wait_for_resource_admission`

```python
async def wait_for_resource_admission(self, *, claimed: tuple[str, str, datetime] | None = None) -> bool: ...
```

Wait for capacity while keeping the foreground claim. With `requeue_on_pressure`,
pass the claim to [`defer()`](#tasksetrunnerdefer) and return `False` on deferral so another job can run.

#### `TaskSetRunner.heartbeat_active_leases`

```python
async def heartbeat_active_leases(self) -> None: ...
```

Renew the parent and unfinished tasks at most once every ten seconds.
The process claim has a separate heartbeat through [`renew_process_claim()`](#renew_process_claim).

#### `TaskSetRunner.admission_capacity`

```python
async def admission_capacity(self, config: Config) -> tuple[list[str], int, str | None] | None: ...
```

Return tracked IDs, the number of available slots and a pressure reason if present.
A result of `None` means a task finished during sampling and its result needs collecting first.

#### `TaskSetRunner.refill`

```python
async def refill(self) -> None: ...
```

Refresh limits, check for higher priority work, and request only as many IDs as fit.
Already admitted tasks can finish when another task set takes priority.

#### `TaskSetRunner.run_batch`

```python
async def run_batch(self, event: BaseEvent, ids: Sequence[Key], config: Config, *, explicit: bool, first: list[Key]) -> None: ...
```

Admit tasks under `event` and refill slots as work finishes. Pass `explicit=True`
to process only the supplied IDs. With `explicit=False` the policy chooses the first
batch and [`pending()`](#tasksetrunnerpending) can supply newly discovered tasks.

Pass an already reserved first task in `first`, or an empty list. A reserved task uses
the startup slot. Stopping admission still lets the runner collect outstanding work.

### `obj_to_yaml`

[`from django_abx_model_workers.views import obj_to_yaml`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/views.py#L27)

```python
def obj_to_yaml(obj: Any, indent: int = 0) -> str: ...
```

Format a worker configuration for display on its detail page.

### `WorkerInfo`

[`from django_abx_model_workers.views import WorkerInfo`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/views.py#L70)

```python
class WorkerInfo(Protocol):
    name: str
    process_type: str
    state: str
    pid: int | None
    process_id: str | None
    uptime: str
    started: str
    stopped: str
    command: str
    logfile: str
    log_key: str
    exit_status: str
    config: str | dict[str, object]
    recent_logs: str
```

Supply the status, identity, command and recent output displayed by [`WorkerViews`](#workerviews) for a worker.

### `WorkerSource`

[`from django_abx_model_workers.views import WorkerSource`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/views.py#L89)

```python
class WorkerSource(Protocol):
    manager: str

    def workers(self) -> Sequence[WorkerInfo] | None: ...

    def worker(self, key: str, *, max_bytes: int) -> WorkerInfo | None: ...
```

Provide the worker list and individual log lookups for [`WorkerViews`](#workerviews). Return `None` when the manager
is unavailable or the requested key is unknown. Limit the returned log excerpt to `max_bytes`.

### `WorkerViews`

[`from django_abx_model_workers.views import WorkerViews`](https://github.com/ArchiveBox/django-abx-model-workers/blob/main/django_abx_model_workers/views.py#L100)

```python
class WorkerViews:
    def __init__(
        self,
        *,
        protect: Callable[[Callable[..., HttpResponse]], Callable[..., HttpResponse]],
        logs: Path,
        parse_date: Callable[[object], datetime | None],
        source: WorkerSource,
        process_url: Callable[[str], str],
        log_url: Callable[[str], str],
    ): ...

    def format_parsed_datetime(self, value: object) -> str: ...
```

Install the `admin` extra and [register the four views](https://github.com/ArchiveBox/ArchiveBox/blob/dev/archivebox/config/views.py)
with [django-admin-data-views](https://pypi.org/project/django-admin-data-views/). Supply a log directory
and a source implementing `workers()` and `worker(key, *, max_bytes)`, such as the
[Supervisor integration](https://github.com/ArchiveBox/django-supervisord-takeover).

The `protect` decorator checks access before each request reads worker state, process records or log files.
