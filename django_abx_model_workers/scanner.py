"""Bounded scans with atomic checkpoints and a single background worker."""

import json
import logging
import threading
import time
from collections.abc import Callable, Iterable, Mapping
from contextlib import AbstractContextManager, nullcontext, suppress
from pathlib import Path
from typing import Any, Protocol

from django.db import DatabaseError, connection, connections, transaction

from .resource_admission import ResourceAdmission


def read_checkpoint(path):
    """Load scan progress from JSON, returning an empty dictionary for a missing or invalid file."""
    try:
        data = json.loads(path.read_bytes())
        return data if isinstance(data, dict) else {}
    except (FileNotFoundError, ValueError):
        # Completed jobs and their outputs are sufficient to reconstruct progress.
        return {}


def save_checkpoint(path, completed):
    """Write scan progress atomically, or remove the checkpoint when the supplied dictionary is empty."""
    from atomicwrites import atomic_write

    if not completed:
        path.unlink(missing_ok=True)
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    with atomic_write(path, overwrite=True, encoding="utf-8") as stream:
        json.dump(completed, stream, separators=(",", ":"))


type Scan = Callable[[dict[str, Any], int, dict | None], int]


class RecentScan(Protocol):
    """Check recent changes before a full scan. Return the amount of the shared scan budget used."""

    def __call__(self, config: object, scanner: dict, history: dict | None = None, /) -> int: ...


class Scanner[Config = object]:
    """Create one scanner per checkpoint file. Each pass gives your scan functions the previous state and a shared work
    budget. They update the state and report how much work they did. The scanner saves the new state as JSON so the
    next pass can continue where it stopped.
    """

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
    ):
        self.checkpoint = checkpoint
        self.scans = scans
        self.interval = interval
        self.budget = budget
        self.settle_seconds = settle_seconds
        self.admission = admission
        self.target = target
        self.previous_jobs = previous_jobs
        self.exited = exited
        self.recent = recent
        self.recent_key = recent_key
        self.close = close
        self.operation = operation
        self.name = name
        self.logger = logger
        self.thread: threading.Thread | None = None
        self.listings = {}
        self._lock = threading.Lock()

    def start(self, config: Config | None = None, state=None, *, history=True):
        # A daemon can re-enter its loop after a database disconnect. Keep
        # ownership here so a stalled mount cannot accumulate scanner threads.
        """Start a background scan unless the previous one is still running."""
        with self._lock:
            if self.thread is not None and self.thread.is_alive():
                return

            def scan():
                # A scan can outlive the scheduler pass that starts it. Give
                # its database connection and queries their own operation.
                with self.operation(config):
                    self(self.listings, config=config, state=state, history=history)

            self.thread = threading.Thread(target=scan, name=self.name, daemon=True)
            self.thread.start()

    def __call__(self, listings: dict | None = None, *, config: Config | None = None, state=None, history=True) -> None:
        # Run a single scan in the calling thread and save progress for the next pass.
        checkpoint = self.checkpoint() if callable(self.checkpoint) else self.checkpoint
        logger = self.logger
        busy_timeout = None
        try:
            # Sample on this thread so admission itself cannot delay dispatch.
            if self.admission and (
                self.admission.resource_pressure()
                or not self.admission.memory_headroom(
                    minimum_free=self.admission.minimum_free(),
                    include_swap=False,
                    respect_high=True,
                )
            ):
                return
            # This connection belongs exclusively to this one background tick.
            # Don't wait for a writer or pool altered settings on another request.
            with connection.cursor() as cursor:
                if connection.vendor == "sqlite":
                    busy_timeout = cursor.execute("PRAGMA busy_timeout").fetchone()[0]
                    cursor.execute("PRAGMA busy_timeout = 0")
                else:
                    cursor.execute("SET lock_timeout = '100ms'")
                    cursor.execute("SET statement_timeout = '250ms'")
            scanner = state
            if scanner is not None and self.recent:
                # Recent indexing never polls the filesystem checkpoint.
                if not history or time.monotonic() < scanner.get("storage", 0):
                    self.recent(config, scanner)
                    return
                scanner["storage"] = time.monotonic() + self.interval
            state = read_checkpoint(checkpoint)
            now = time.time()
            if state.get("next", 0) > now:
                return
            # Don't queue duplicate jobs. A primary-key lookup avoids scanning
            # the entire Process history on every tick.
            if (jobs := state.pop("jobs", {})) and self.previous_jobs:
                with transaction.atomic():
                    previous = list(self.previous_jobs(jobs.values()))
                if any(job["status"] != self.exited for job in previous):
                    return
                if any(job["exit_code"] != 0 for job in previous):
                    state["since"] = state.get("previous_since", state.get("since", now - self.settle_seconds))
            # A continuation token belongs to one destination. Never send it
            # to another account after a storage configuration change.
            target = self.target() if self.target else None
            if target != state.get("target"):
                state.clear()
                state["target"] = target
                if listings is not None:
                    listings.clear()
            state["previous_since"] = state.get("since", now - self.settle_seconds)
            state["next"] = now + self.interval
            # Continuation tokens can expire. Reserve the interval first, but
            # restart from the root on the next tick if this page fails.
            save_checkpoint(checkpoint, {k: v for k, v in state.items() if k not in ("token", "offset", "edge")})
            used = 0
            if scanner is not None and self.recent:
                try:
                    used = self.recent(config, scanner, state.setdefault(self.recent_key, {}))
                except Exception:
                    logger.exception("Background %s scan failed", self.recent_key.rstrip("s"))
            # Multiple job types can share the same discovery pass.
            for scan in dict.fromkeys(self.scans()):
                used += scan(state, self.budget - used, listings)
            if scanner is not None and (jobs := state.get("jobs")):
                scanner.setdefault("pending", []).extend(jobs.values())
            save_checkpoint(checkpoint, state)
            logger.debug("Rescan used %d discovery operations", used)
        except Exception as error:
            # A failed enqueue must resume from the durable cursor, not from
            # the partially consumed in-memory directory names.
            if listings is not None:
                listings.clear()
            if isinstance(error, DatabaseError):
                logger.warning("Deferring %s: %s", self.name.replace("-", " "), error)
            else:
                logger.exception("Background %s failed", self.name.replace("-", " "))
        finally:
            # SQLite may return the raw handle to the orchestrator's idle pool.
            # Restore the caller's setting even when an insert lost a write race.
            try:
                if busy_timeout is not None and connection.connection is not None:
                    connection.connection.execute(f"PRAGMA busy_timeout={int(busy_timeout)}")
            finally:
                connections.close_all()
                if self.close:
                    with suppress(OSError):
                        self.close()
