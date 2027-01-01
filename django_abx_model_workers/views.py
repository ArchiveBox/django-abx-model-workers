"""Optional django-admin-data-views pages. Register the protected callables explicitly."""

from __future__ import annotations

import inspect
import os
from collections.abc import Callable, Sequence
from datetime import datetime
from pathlib import Path
from typing import Any, Protocol, cast

from admin_data_views.typing import ItemContext, SectionData, TableContext
from admin_data_views.utils import ItemLink, render_with_item_view, render_with_table_view
from django.http import HttpRequest, HttpResponse
from django.utils.html import format_html

LOG_DETAIL_TAIL_BYTES = 100_000


def _read_text_tail(path: Path, max_bytes: int = LOG_DETAIL_TAIL_BYTES) -> str:
    with path.open("rb") as log_file:
        size = path.stat().st_size
        log_file.seek(max(size - max_bytes, 0))
        return log_file.read(max_bytes).decode("utf-8", errors="replace")


def obj_to_yaml(obj: Any, indent: int = 0) -> str:
    """Format a worker configuration for display on its detail page."""
    indent_str = "  " * indent
    if indent == 0:
        indent_str = "\n"  # put extra newline between top-level entries

    if isinstance(obj, dict):
        if not obj:
            return "{}"
        result = "\n"
        for key, value in obj.items():
            result += f"{indent_str}{key}:{obj_to_yaml(value, indent + 1)}\n"
        return result

    elif isinstance(obj, list):
        if not obj:
            return "[]"
        result = "\n"
        for item in obj:
            result += f"{indent_str}- {obj_to_yaml(item, indent + 1).lstrip()}\n"
        return result.rstrip()

    elif isinstance(obj, str):
        if "\n" in obj:
            return f" |\n{indent_str}  " + obj.replace("\n", f"\n{indent_str}  ")
        else:
            return f" {obj}"

    elif isinstance(obj, (int, float, bool)):
        return f" {obj!s}"

    elif callable(obj):
        source = (
            "\n".join("" if "def " in line else line for line in inspect.getsource(obj).split("\n") if line.strip())
            .split("lambda: ")[-1]
            .rstrip(",")
        )
        return f" {indent_str}  " + source.replace("\n", f"\n{indent_str}  ")

    else:
        return f" {obj!s}"


class WorkerInfo(Protocol):
    """Supply the status, identity, command and recent output displayed by `WorkerViews` for a worker."""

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


class WorkerSource(Protocol):
    """Provide the worker list and individual log lookups for `WorkerViews`. Return `None` when the manager
    is unavailable or the requested key is unknown. Limit the returned log excerpt to `max_bytes`.
    """

    manager: str

    def workers(self) -> Sequence[WorkerInfo] | None: ...
    def worker(self, key: str, *, max_bytes: int) -> WorkerInfo | None: ...


class WorkerViews:
    """Install the `admin` extra and [register the four views](https://github.com/ArchiveBox/ArchiveBox/blob/dev/archivebox/config/views.py)
    with [django-admin-data-views](https://pypi.org/project/django-admin-data-views/). Supply a log directory
    and a source implementing `workers()` and `worker(key, *, max_bytes)`, such as the
    [Supervisor integration](https://github.com/ArchiveBox/django-supervisord-takeover).

    The `protect` decorator checks access before each request reads worker state, process records or log files.
    """

    def __init__(
        self,
        *,
        protect: Callable[[Callable[..., HttpResponse]], Callable[..., HttpResponse]],
        logs: Path,
        parse_date: Callable[[object], datetime | None],
        source: WorkerSource,
        process_url: Callable[[str], str],
        log_url: Callable[[str], str],
    ):
        self.logs = logs
        self.parse_date = parse_date
        self.source = source
        self.process_url = process_url
        self.log_url = log_url
        # The permission check must wrap rendering as well as log and process reads.
        self.worker_list_view = protect(render_with_table_view(self._worker_list))
        self.worker_detail_view = protect(render_with_item_view(self._worker_detail))
        self.log_list_view = protect(render_with_table_view(self._log_list))
        self.log_detail_view = protect(render_with_item_view(self._log_detail))

    def format_parsed_datetime(self, value: object) -> str:
        parsed = self.parse_date(value)
        return parsed.strftime("%Y-%m-%d %H:%M:%S") if parsed else ""

    def _worker_list(self, request: HttpRequest, **kwargs) -> TableContext:
        rows = {
            "Name": [],
            "Type": [],
            "State": [],
            "PID": [],
            "Started": [],
            "Command": [],
            "Logfile": [],
            "Exit Status": [],
        }

        workers = self.source.workers()
        if workers is None:
            return TableContext(
                title="No running worker processes",
                table=rows,
            )

        def _pid_cell(pid_value: int | None, process_id: str | None, uptime_str: str):
            if pid_value is None:
                return ""
            pid_text = str(pid_value)
            if process_id:
                link = format_html('<a href="{}">{}</a>', self.process_url(process_id), pid_text)
            else:
                link = format_html("{}", pid_text)
            if uptime_str:
                return format_html("{}, uptime {}", link, uptime_str)
            return link

        for worker in workers:
            rows["Name"].append(ItemLink(worker.name, key=worker.name))
            rows["Type"].append(worker.process_type)
            rows["State"].append(worker.state)
            rows["PID"].append(_pid_cell(worker.pid, worker.process_id, worker.uptime))
            rows["Started"].append(worker.started)
            rows["Command"].append(worker.command)
            rows["Logfile"].append(format_html('<a href="{}">{}</a>', self.log_url(worker.log_key), worker.logfile))
            rows["Exit Status"].append(worker.exit_status)

        return TableContext(
            title="Running worker processes",
            table=rows,
        )

    def _worker_detail(self, request: HttpRequest, key: str, **kwargs) -> ItemContext:

        worker = self.source.worker(key, max_bytes=LOG_DETAIL_TAIL_BYTES)
        if worker is None:
            return ItemContext(
                slug="none",
                title=f"error: No running {self.source.manager} process.",
                data=[],
            )

        section = cast(
            SectionData,
            {
                "name": key,
                "description": key,
                "fields": {
                    "Command": worker.name,
                    "PID": str(worker.pid or ""),
                    "State": worker.state,
                    "Started": worker.started,
                    "Stopped": worker.stopped,
                    "Exit Status": worker.exit_status,
                    "Logfile": worker.logfile,
                    "Uptime": worker.uptime,
                    "Config": obj_to_yaml(worker.config) if isinstance(worker.config, dict) else worker.config,
                    "Recent Logs (last 100 KB)": worker.recent_logs,
                },
                "help_texts": {"Uptime": "How long the process has been running ([days:]hours:minutes:seconds)"},
            },
        )

        return ItemContext(
            slug=key,
            title=key,
            data=[section],
        )

    def _log_list(self, request: HttpRequest, **kwargs) -> TableContext:
        log_files: list[Path] = []
        for logfile in sorted(self.logs.glob("*.log"), key=os.path.getmtime)[::-1]:
            if isinstance(logfile, Path):
                log_files.append(logfile)

        rows = {
            "Name": [],
            "Last Updated": [],
            "Size": [],
            "Most Recent Lines": [],
        }

        for logfile in log_files:
            st = logfile.stat()
            rows["Name"].append(ItemLink(str(Path(self.logs.name) / logfile.name), key=logfile.name))
            rows["Last Updated"].append(self.format_parsed_datetime(st.st_mtime))
            rows["Size"].append(f"{st.st_size // 1000} kb")

            with open(logfile, "rb") as f:
                try:
                    f.seek(-1024, os.SEEK_END)
                except OSError:
                    f.seek(0)
                last_lines = f.read().decode("utf-8", errors="replace").split("\n")
                non_empty_lines = [line for line in last_lines if line.strip()]
                rows["Most Recent Lines"].append(non_empty_lines[-1] if non_empty_lines else "")

        return TableContext(
            title="Debug Log files",
            table=rows,
        )

    def _log_detail(self, request: HttpRequest, key: str, **kwargs) -> ItemContext:
        log_file = next(logfile for logfile in self.logs.glob("*.log") if key in logfile.name)

        log_text = _read_text_tail(log_file)
        log_stat = log_file.stat()

        section = cast(
            SectionData,
            {
                "name": key,
                "description": key,
                "fields": {
                    "Path": str(log_file),
                    "Size": f"{log_stat.st_size // 1000} kb",
                    "Last Updated": self.format_parsed_datetime(log_stat.st_mtime),
                    "Tail": "\n".join(log_text.split("\n")[-20:]),
                    "Recent Log (last 100 KB)": log_text,
                },
            },
        )

        return ItemContext(
            slug=key,
            title=key,
            data=[section],
        )
