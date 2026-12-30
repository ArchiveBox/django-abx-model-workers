"""Optional django-admin-data-views pages. Register the protected callables explicitly."""

from __future__ import annotations

import inspect
import os
from collections.abc import Callable
from pathlib import Path
from typing import Any, cast

from admin_data_views.typing import ItemContext, SectionData, TableContext
from admin_data_views.utils import ItemLink, render_with_item_view, render_with_table_view
from django.http import HttpRequest
from django.utils import timezone
from django.utils.html import format_html

LOG_DETAIL_TAIL_BYTES = 100_000


def _read_text_tail(path: Path, max_bytes: int = LOG_DETAIL_TAIL_BYTES) -> str:
    with path.open("rb") as log_file:
        size = path.stat().st_size
        log_file.seek(max(size - max_bytes, 0))
        return log_file.read(max_bytes).decode("utf-8", errors="replace")


def obj_to_yaml(obj: Any, indent: int = 0) -> str:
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


class WorkerViews:
    """Create these views when registering the worker and log pages in Django admin. On each request the supplied
    access check runs before the view reads Supervisor status, process records or log files.
    """

    def __init__(
        self,
        *,
        protect: Callable,
        logs: Path,
        parse_date: Callable,
        supervisor: Callable,
        worker: Callable,
        config_file: Callable[[], Path],
        processes: Callable,
        process_url: Callable,
        log_url: Callable,
        command: str,
        manager: str,
        manager_log: str,
        startup_marker: str,
    ):
        self.logs = logs
        self.parse_date = parse_date
        self.supervisor = supervisor
        self.worker = worker
        self.config_file = config_file
        self.processes = processes
        self.process_url = process_url
        self.log_url = log_url
        self.command = command
        self.manager = manager
        self.manager_log = manager_log
        self.startup_marker = startup_marker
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

        supervisor = self.supervisor()
        if supervisor is None:
            return TableContext(
                title="No running worker processes",
                table=rows,
            )

        all_config: dict[str, dict[str, object]] = {}
        config_items = supervisor.getAllConfigInfo()
        if not isinstance(config_items, list):
            config_items = []
        for config_data in config_items:
            if not isinstance(config_data, dict):
                continue
            config_name = config_data.get("name")
            if not isinstance(config_name, str):
                continue
            all_config[config_name] = config_data

        # Collect every PID we plan to show so we can resolve them to Process rows
        # in a single query. supervisord's per-worker description carries the pid
        # in the form ``pid 12345, uptime 0:01:23`` (or just the bare ``pid``
        # placeholder when stopped); we ignore non-numeric values.
        process_items = supervisor.getAllProcessInfo()
        if not isinstance(process_items, list):
            process_items = []

        def _parse_worker_pid_and_uptime(description: str) -> tuple[int | None, str]:
            body = description.replace("pid ", "", 1)
            pid_part, _, uptime_part = body.partition(", uptime ")
            try:
                return int(pid_part.strip()), uptime_part.strip()
            except ValueError:
                return None, ""

        pids: set[int] = set()
        supervisor_pid = supervisor.getPID()
        if isinstance(supervisor_pid, int):
            pids.add(supervisor_pid)
        for proc_data in process_items:
            if not isinstance(proc_data, dict):
                continue
            pid_int, _ = _parse_worker_pid_and_uptime(str(proc_data.get("description") or ""))
            if pid_int is not None:
                pids.add(pid_int)

        pid_to_process_id: dict[int, str] = {}
        pid_to_process_type: dict[int, str] = {}
        if pids:
            try:
                for row in (
                    self.processes().filter(pid__in=pids).order_by("pid", "-started_at", "-created_at").only("id", "pid", "process_type")
                ):
                    if row.pid in pid_to_process_id:
                        continue  # keep the most recent row per PID
                    pid_to_process_id[row.pid] = str(row.id)
                    pid_to_process_type[row.pid] = row.process_type

            except (ImportError, RuntimeError, TypeError, ValueError):
                pass

        def _pid_cell(pid_value: int | None, uptime_str: str = ""):
            if pid_value is None:
                return ""
            pid_text = str(pid_value)
            process_id = pid_to_process_id.get(pid_value)
            if process_id:
                link = format_html('<a href="{}">{}</a>', self.process_url(process_id), pid_text)
            else:
                link = format_html("{}", pid_text)
            if uptime_str:
                return format_html("{}, uptime {}", link, uptime_str)
            return link

        # Add top row for supervisord process manager. supervisord exposes its
        # state + pid over XML-RPC but not its own start time / exit status / uptime,
        # so we read those from the OS process (or fall back to the Process row
        # recorded in _record_supervisord_process). Exit status stays blank while
        # it's RUNNING — supervisord wouldn't be answering RPC if it had exited.
        rows["Name"].append(ItemLink(self.manager, key=self.manager))
        rows["Type"].append(self.manager)
        supervisor_state = supervisor.getState()
        state_name = str(supervisor_state.get("statename") if isinstance(supervisor_state, dict) else "")
        rows["State"].append(state_name)

        supervisor_started = ""
        supervisor_uptime = ""
        try:
            import time as _time

            import psutil

            ps_proc = psutil.Process(supervisor_pid)
            create_time = ps_proc.create_time()
            supervisor_started = self.format_parsed_datetime(create_time)
            seconds = max(int(_time.time() - create_time), 0)
            hours, remainder = divmod(seconds, 3600)
            minutes, secs = divmod(remainder, 60)
            supervisor_uptime = f"{hours}:{minutes:02d}:{secs:02d}"
        except (ImportError, RuntimeError, TypeError, ValueError):
            try:
                row = (
                    self.processes()
                    .filter(
                        process_type=self.manager,
                        pid=supervisor_pid,
                    )
                    .order_by("-started_at")
                    .first()
                )
                if row and row.started_at:
                    supervisor_started = row.started_at.strftime("%Y-%m-%d %H:%M:%S")
                    seconds = max(int((timezone.now() - row.started_at).total_seconds()), 0)
                    hours, remainder = divmod(seconds, 3600)
                    minutes, secs = divmod(remainder, 60)
                    supervisor_uptime = f"{hours}:{minutes:02d}:{secs:02d}"
            except (RuntimeError, TypeError, ValueError):
                pass

        rows["PID"].append(_pid_cell(supervisor_pid if isinstance(supervisor_pid, int) else None, supervisor_uptime))
        rows["Started"].append(supervisor_started or "-")

        rows["Command"].append(self.command)
        rows["Logfile"].append(
            format_html(
                '<a href="{}">{}</a>',
                self.log_url(self.manager),
                self.manager_log,
            ),
        )
        rows["Exit Status"].append("" if state_name == "RUNNING" else "-")

        # Add a row for each worker process managed by supervisord
        for proc_data in process_items:
            if not isinstance(proc_data, dict):
                continue
            proc_name = str(proc_data.get("name") or "")
            proc_description = str(proc_data.get("description") or "")
            proc_start = proc_data.get("start")
            proc_logfile = str(proc_data.get("stdout_logfile") or "")
            proc_config = all_config.get(proc_name, {})
            pid_int, uptime_str = _parse_worker_pid_and_uptime(proc_description)

            rows["Name"].append(ItemLink(proc_name, key=proc_name))
            # Only the recorded process can distinguish more specific worker types.
            rows["Type"].append(pid_to_process_type.get(pid_int, "worker") if pid_int else "worker")
            rows["State"].append(str(proc_data.get("statename") or ""))
            rows["PID"].append(_pid_cell(pid_int, uptime_str))
            rows["Started"].append(self.format_parsed_datetime(proc_start))
            rows["Command"].append(str(proc_config.get("command") or ""))
            rows["Logfile"].append(
                format_html(
                    '<a href="{}">{}</a>',
                    self.log_url(proc_logfile.split("/")[-1].split(".")[0]),
                    proc_logfile,
                ),
            )
            rows["Exit Status"].append(str(proc_data.get("exitstatus") or ""))

        return TableContext(
            title="Running worker processes",
            table=rows,
        )

    def _worker_detail(self, request: HttpRequest, key: str, **kwargs) -> ItemContext:

        supervisor = self.supervisor()
        if supervisor is None:
            return ItemContext(
                slug="none",
                title=f"error: No running {self.manager} process.",
                data=[],
            )

        all_config: list[dict[str, object]] = []
        config_items = supervisor.getAllConfigInfo()
        if not isinstance(config_items, list):
            config_items = []
        for config_data in config_items:
            if isinstance(config_data, dict):
                all_config.append(config_data)

        if key == self.manager:
            relevant_config = self.config_file().read_text()
            supervisor_log = self.logs / Path(self.manager_log).name
            # Rotation can remove the startup entry while supervisord is still running.
            try:
                with supervisor_log.open("rb") as log_file:
                    startup_logs = log_file.read(LOG_DETAIL_TAIL_BYTES).decode("utf-8", errors="replace")
                relevant_logs = _read_text_tail(supervisor_log)
            except (FileNotFoundError, NotADirectoryError):
                startup_logs = relevant_logs = ""
            startup_lines = [line for line in startup_logs.split("\n") if self.startup_marker in line]
            start_ts = startup_lines[-1].split(",", 1)[0] if startup_lines else None
            start_dt = self.parse_date(start_ts)
            uptime = str(timezone.now() - start_dt).split(".")[0] if start_dt else ""
            supervisor_state = supervisor.getState()

            proc: dict[str, object] = {
                "name": self.manager,
                "pid": supervisor.getPID(),
                "statename": str(supervisor_state.get("statename") if isinstance(supervisor_state, dict) else ""),
                "start": start_ts,
                "stop": None,
                "exitstatus": "",
                "stdout_logfile": self.manager_log,
                "description": f"pid 000, uptime {uptime}",
            }
        else:
            worker_data = self.worker(supervisor, key)
            proc = worker_data if isinstance(worker_data, dict) else {}
            relevant_config = next((config for config in all_config if config.get("name") == key), {})
            log_result = supervisor.tailProcessStdoutLog(key, -LOG_DETAIL_TAIL_BYTES, LOG_DETAIL_TAIL_BYTES)
            relevant_logs = str(log_result[0] if isinstance(log_result, tuple) else log_result)

        section = cast(
            SectionData,
            {
                "name": key,
                "description": key,
                "fields": {
                    "Command": str(proc.get("name") or ""),
                    "PID": str(proc.get("pid") or ""),
                    "State": str(proc.get("statename") or ""),
                    "Started": self.format_parsed_datetime(proc.get("start")),
                    "Stopped": self.format_parsed_datetime(proc.get("stop")),
                    "Exit Status": str(proc.get("exitstatus") or ""),
                    "Logfile": str(proc.get("stdout_logfile") or ""),
                    "Uptime": str(str(proc.get("description") or "").split("uptime ", 1)[-1]),
                    "Config": obj_to_yaml(relevant_config) if isinstance(relevant_config, dict) else str(relevant_config),
                    "Recent Logs (last 100 KB)": relevant_logs,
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

        # Add a row for each worker process managed by supervisord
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
