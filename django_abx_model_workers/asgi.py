"""ASGI worker startup, resource sampling and graceful shutdown."""

import asyncio
import logging
import os
from abc import ABC, abstractmethod
from typing import Any

from .resource_admission import RESOURCE_RECHECK_SECONDS, ResourceAdmission


class WorkerApplication(ABC):
    """Run one ASGI application per worker process. Implement `load()`, `admission()` and `shutdown()`
    as static methods and give the server an instance of the subclass. The server must send ASGI lifespan
    messages. [ArchiveBox’s HTTP worker](https://github.com/ArchiveBox/ArchiveBox/blob/dev/archivebox/workers/http_server.py)
    shows how to initialize Django after the worker process starts.

    On startup the worker reads `WEB_CONCURRENCY`, defaulting to one process, and sets the first
    request limit before accepting traffic. During shutdown it stops sampling before releasing resources.
    """

    @staticmethod
    @abstractmethod
    def load() -> Any:
        """Create the ASGI application in a worker thread during lifespan startup. The returned callable
        must expose the active request count as `active` and accept updates to `max_active` and `resource_sample`.
        """
        ...

    @staticmethod
    @abstractmethod
    def shutdown() -> None:
        """Close process-local resources in a worker thread before the server receives `lifespan.shutdown.complete`."""
        ...

    @staticmethod
    @abstractmethod
    def admission() -> ResourceAdmission:
        """Return the worker’s `ResourceAdmission` instance. Reuse it across samples to track changes in load."""
        ...

    @staticmethod
    def request_scope(scope):
        """Return the scope passed to the application. Override this to attach request metadata.
        The default passes the original scope through unchanged. Lifespan messages stay with the worker.
        """
        return scope

    def __init__(self):
        self.application = None
        self.workers = 1

    async def update_request_limit(self):
        """Sample capacity off the event loop and update the application’s request limit. The worker calls
        this at startup and periodically while serving. A lower limit leaves active requests running.
        """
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
            await asyncio.to_thread(self.shutdown)
        await send({"type": "lifespan.shutdown.complete"})
