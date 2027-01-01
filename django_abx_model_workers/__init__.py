"""### Worker and log pages

Create one `WorkerViews` instance and register its four views with `django-admin-data-views`.
Choose the route prefixes in your admin settings. For example, with `workers/` and `logs/`
the [views](django_abx_model_workers/views.py) handle these requests.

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
"""

from datetime import UTC, datetime

# Leave room for time zone conversion at the upper end of the database range.
RETRY_AT_MAX = datetime(9999, 1, 1, tzinfo=UTC)
ACTIVE_STATE_LEASE_SECONDS = 60
