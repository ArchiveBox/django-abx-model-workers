"""Database-backed leases for long-running worker processes."""

import logging
import os
import threading
from collections.abc import Callable, Generator
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import timedelta
from pathlib import Path
from typing import IO

from . import ACTIVE_STATE_LEASE_SECONDS


def _renew_claim(owner, stop, lost, process, read_only, interval):
    from django.db import connections
    from django.db.models.functions import Now

    # Installation, remote filesystem calls and teardown can block the event
    # loop. Renew independently using database time, never revive an expired
    # owner, and close this thread's connection before returning to the queue.
    try:
        while not stop.wait(interval):
            # No new work can be claimed while the migration owns the DB.
            # Stop the old worker if its lease expires before we can renew.
            if read_only and read_only():
                if not owner.filter(retry_at__gt=Now()).exists():
                    lost.set()
                    break
                continue
            # A batch can report its latest output on the same guarded
            # write. A worker that lost its claim cannot overwrite a new
            # attempt's progress, even if its last upload finally returns.
            renewed = owner.filter(retry_at__gt=Now()).update(
                retry_at=Now() + timedelta(seconds=ACTIVE_STATE_LEASE_SECONDS),
                modified_at=Now(),
                **({"stdout": process.stdout} if process is not None else {}),
            )
            if not renewed:
                lost.set()
                break
    except Exception:
        lost.set()
        logging.getLogger(__name__).exception("Could not renew process claim for %s", threading.current_thread().name)
    finally:
        connections.close_all()


@contextmanager
def renew_process_claim(owner, *, name, process=None, read_only=None, interval=10, lost_message=None):
    """Keep an existing reservation alive during a long job. Pass a queryset restricted to the owning
    process and attempt. A thread checks every `interval` seconds and extends an unexpired claim to 60 seconds
    from database time. Pass `process` to publish its latest `stdout` on the same write.

    The context yields a `threading.Event`. Stop work when it is set. A missing or expired claim or a database
    error stops renewal. While `read_only()` is true the thread checks expiry without writing. With
    `lost_message`, `claim_lost()` reports the loss and normal exit raises `RuntimeError` if the claim was lost.
    """
    stop = threading.Event()
    lost = threading.Event()
    worker = threading.Thread(target=_renew_claim, args=(owner, stop, lost, process, read_only, interval), name=name, daemon=True)
    try:
        worker.start()
        token = _claim_lost.set(lost) if lost_message else None
        try:
            yield lost
            if lost_message and lost.is_set():
                raise RuntimeError(lost_message)
        finally:
            if token is not None:
                _claim_lost.reset(token)
    finally:
        stop.set()
        if worker.ident is not None:
            worker.join()


class _LifecycleLockState:
    def __init__(self) -> None:
        self.thread_lock = threading.RLock()
        self.claim_key: str | None = None
        self.users = 0
        self.depth = 0
        self.file: IO[str] | None = None
        self.after_release: list[Callable[[], None]] = []


_registry_lock = threading.Lock()
_registry_pid = os.getpid()
_registry: dict[str, _LifecycleLockState] = {}
_held_locks: ContextVar[tuple[_LifecycleLockState, ...]] = ContextVar("django_abx_model_workers.lifecycle_locks", default=())


def lifecycle_locks_held() -> bool:
    """Check whether this thread is inside a `lifecycle_lock()` block."""
    return _registry_pid == os.getpid() and any(state.depth for state in _held_locks.get())


def after_lifecycle_locks(callback: Callable[[], None]) -> bool:
    """Arrange for a callback to run when the current operation releases its locks. Return `False` if there is no lock
    and the caller must run the callback itself.
    """
    with _registry_lock:
        if _registry_pid == os.getpid():
            for state in _held_locks.get():
                if state.depth:
                    state.after_release.append(callback)
                    return True
    return False


@contextmanager
def lifecycle_lock(key: str, lock_path: Path) -> Generator[None]:
    """Hold a local file lock while changing a job’s state. Nested calls with the same key reuse the lock."""
    import fcntl

    with _registry_lock:
        state = _registry.setdefault(key, _LifecycleLockState())
        state.users += 1

    state.thread_lock.acquire()
    context_token = _held_locks.set((*_held_locks.get(), state))
    callbacks: list[Callable[[], None]] = []
    try:
        if state.depth == 0:
            lock_path.parent.mkdir(parents=True, exist_ok=True)
            state.file = lock_path.open("a+", encoding="utf-8")
            try:
                fcntl.flock(state.file.fileno(), fcntl.LOCK_EX)
            except BaseException:
                state.file.close()
                state.file = None
                raise
        state.depth += 1
        try:
            yield
        finally:
            with _registry_lock:
                state.depth -= 1
                if state.depth == 0 and state.file is not None:
                    fcntl.flock(state.file.fileno(), fcntl.LOCK_UN)
                    state.file.close()
                    state.file = None
                    callbacks, state.after_release = state.after_release, []
    finally:
        state.thread_lock.release()
        _held_locks.reset(context_token)
        with _registry_lock:
            state.users -= 1
            if state.users == 0 and state.depth == 0 and _registry.get(key) is state:
                _registry.pop(key, None)
        # Requests and subprocesses may acquire the same lifecycle lock. Run
        # them only after both the file lock and owning thread lock are released.
        for callback in callbacks:
            callback()


_claim_lost: ContextVar[threading.Event | None] = ContextVar("django_abx_model_workers.claim_lost", default=None)


def _reset_after_fork() -> None:
    global _registry_pid, _registry_lock

    # A child inherits the context but neither the owner's heartbeat nor
    # the thread holding a registry mutex. It must acquire its own claim.
    _registry_lock = threading.Lock()
    for state in _registry.values():
        if state.file is not None:
            state.file.close()
    _registry.clear()
    _held_locks.set(())
    _claim_lost.set(None)
    _registry_pid = os.getpid()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_reset_after_fork)


def claim_lost() -> bool:
    """Check reservations tracked by `renew_process_claim()` with `lost_message` in the current context."""
    lost = _claim_lost.get()
    return lost is not None and lost.is_set()


def held_claims() -> list[str]:
    """Return the claim keys registered by the current context’s `claim_scope()` blocks."""
    return [state.claim_key for state in _held_locks.get() if state.depth and state.claim_key]


@contextmanager
def claim_scope(key: str) -> Generator[bool]:
    """Yield whether the current operation already owns this claim."""
    if key in held_claims():
        yield True
        return
    state = _LifecycleLockState()
    state.claim_key = key
    state.depth = 1
    context_token = _held_locks.set((*_held_locks.get(), state))
    try:
        yield False
    finally:
        with _registry_lock:
            state.depth = 0
        _held_locks.reset(context_token)
        for callback in state.after_release:
            callback()
