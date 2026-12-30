"""ASGI worker startup, resource sampling and graceful shutdown."""

import asyncio
import logging
import os
from abc import ABC, abstractmethod
from typing import Any

from .memory_observer import MemoryObserver
from .resource_admission import RESOURCE_RECHECK_SECONDS, ResourceAdmission


class WorkerApplication(ABC):
    """Subclass this for each server worker. At startup the server calls `load()` to create the application. The worker
    samples available resources and adjusts the application’s request limit while it runs. At shutdown it stops
    sampling and calls `shutdown()`.
    """

    observer = MemoryObserver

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
    def request_scope(scope):
        return scope

    def __init__(self):
        self.application = None
        self.workers = 1

    async def update_request_limit(self):
        resource_admission = self.admission()

        assert self.application is not None, "Worker startup has not completed"
        # Read local resource/cgroup measurements off the event loop, once per
        # sampling interval rather than adding filesystem work to each request.
        limit = await asyncio.to_thread(resource_admission.http_request_limit, self.workers, self.application.active)
        self.application.resource_sample = resource_admission.http_sample
        if limit != self.application.max_active:
            self.application.max_active = limit
            logging.getLogger("uvicorn.error").info("HTTP request limit: total=%s workers=%d", limit, self.workers)

    async def __call__(self, scope, receive, send):
        if scope["type"] != "lifespan":
            assert self.application is not None, "Worker startup has not completed"
            scope = self.request_scope(scope)
            return await self.application(scope, receive, send)

        message = await receive()
        assert message["type"] == "lifespan.startup"
        self.application = await asyncio.to_thread(self.load)
        self.workers = max(1, int(os.environ.get("WEB_CONCURRENCY", "1")))
        await self.update_request_limit()
        observer = self.observer().start()
        shutdown = asyncio.create_task(receive())
        try:
            await send({"type": "lifespan.startup.complete"})

            # Reuse the lifespan wait to refresh available capacity. Requests
            # never wait for a sample, and lower budgets don't cancel work that
            # was already admitted. No separate admission queue is created.
            while not shutdown.done():
                await asyncio.wait({shutdown}, timeout=RESOURCE_RECHECK_SECONDS)
                if not shutdown.done():
                    await self.update_request_limit()
            message = shutdown.result()
            assert message["type"] == "lifespan.shutdown"
        finally:
            shutdown.cancel()
            await asyncio.gather(shutdown, return_exceptions=True)
            stopped = await asyncio.to_thread(observer.stop)
            logging.getLogger("uvicorn.error").log(
                logging.INFO if stopped else logging.WARNING,
                "worker_memory_stopped" if stopped else "worker_memory_stop_pending",
            )
            await asyncio.to_thread(self.shutdown)
        await send({"type": "lifespan.shutdown.complete"})
