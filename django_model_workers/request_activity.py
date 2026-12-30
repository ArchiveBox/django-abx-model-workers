"""Bounded aggregate ASGI activity, not attribution of process allocations."""

import re
import threading
from time import monotonic
from weakref import ref

_STAGES = ("pending", "response_started", "body_started", "finishing")
_REQUEST_SAMPLE_LIMIT = 64
_METHODS = {"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"}
_VIEW_NAME = re.compile(r"[A-Za-z0-9_.:-]{1,120}")


def _known_actor(attributes):
    for key in ("_cached_user", "_acached_user", "user"):
        user = attributes.get(key)
        if user is None:
            continue
        # Reading through SimpleLazyObject would trigger session auth. Inspect
        # only concrete in-memory values; no lazy attributes, sessions or tokens.
        try:
            value = object.__getattribute__(user, "__dict__").get("id")
        except AttributeError:
            continue
        if type(value) is int and 0 < value < 2**63:
            return value
    return None


class RequestActivity:
    """Wrap the server application with `observe()` at startup. As requests arrive, send responses and finish cleanup,
    the wrapper updates in-memory counts for each request group. Read `counts()` to see where requests are waiting.
    """

    def __init__(self, *, families, classify, key: str, timeout_key: str, exclude=(), fixed=()):
        self.key = key
        self.timeout_key = timeout_key
        self.classify = classify
        self.exclude = exclude
        self.fixed = fixed
        self.lock = threading.Lock()
        self.requests = {}
        # A disconnect can precede the final application cleanup.
        self.totals = {(family, stage): [0, 0] for family in families for stage in _STAGES}

    def counts(self):
        # Return the current number of requests in each group and response stage.
        with self.lock:
            return {f"{family}.{stage}": sum(counts) for (family, stage), counts in self.totals.items()}

    def disconnect_cleanup(self, now, families):
        # Report exact counts, with age from the existing bounded sample.
        with self.lock:
            count = sum(counts[1] for (family, _), counts in self.totals.items() if family in families)
            oldest = (
                min(
                    (entry.disconnected_at for entry in self.requests if entry.family in families and entry.disconnected_at is not None),
                    default=None,
                )
                if count
                else None
            )
        return {"count": count, "oldest_sample_ms": round(max(0, now - oldest) * 1000, 1) if oldest is not None else None}

    def bind(self, request):
        # Track a weak reference only; don't keep Django requests alive.
        activity = request.scope.get(self.key)
        if not isinstance(activity, _Activity):
            return
        with self.lock:
            if not activity.active or activity.family in self.exclude:
                return
            if len(self.requests) >= _REQUEST_SAMPLE_LIMIT:
                # Keep older pre-header requests when a burst arrives. A younger
                # request may replace one that has already started its response.
                replace = next((entry for entry in reversed(self.requests) if entry.stage != "pending"), None)
                if replace is None:
                    return
                del self.requests[replace]
            self.requests[activity] = ref(request)

    def sampled_requests(self):
        # Return bounded scalar route information for existing RSS warnings only.
        with self.lock:
            entries = [(weak_request, activity.family, activity.stage) for activity, weak_request in self.requests.items()]
        result = []
        for weak_request, family, stage in entries:
            request = weak_request()
            if request is None:
                continue
            attrs = vars(request)
            view = attrs.get("resolver_match")
            name = view.view_name if view is not None else ""
            method = attrs.get("method")
            result.append(
                {
                    "route": name if isinstance(name, str) and _VIEW_NAME.fullmatch(name) else family,
                    "method": method if method in _METHODS else "other",
                    "stage": stage,
                    "actor": _known_actor(attrs),
                },
            )
        return result

    def slow_pending_requests(self, now) -> int:
        # Count connected requests still waiting a second for their first headers.
        with self.lock:
            return sum(
                entry.stage == "pending" and entry.disconnected_at is None and now - entry.started_at >= 1.0 for entry in self.requests
            )

    def pending(self, now, classify):
        # Use the existing weak sample, never resolving a view or parsing its query.
        with self.lock:
            entries = [
                (weak_request, activity.family, activity.started_at)
                for activity, weak_request in self.requests.items()
                if activity.stage == "pending"
            ]
        rows = []
        for weak_request, family, started_at in entries:
            request = weak_request()
            if request is not None and (shape := classify(vars(request), family)) is not None:
                rows.append({"shape": shape, "elapsed_ms": round(max(0.0, now - started_at) * 1000, 1)})
        return rows

    def begin(self, family):
        return _Activity(self, family)

    def observe(self, application):
        # Wrap an ASGI application to track requests until the application finishes cleanup.
        return RequestActivityObserver(application, self)

    def mark(self, scope, family):
        activity = scope.get(self.key)
        if isinstance(activity, _Activity):
            activity.change(family=family)


class _Activity:
    # Only fixed labels; never retain a scope, request, task or body.

    def __init__(self, observer, family):
        self.observer = observer
        self.family = family
        self.stage = "pending"
        self.started_at = monotonic()
        self.disconnected_at = None
        self.active = True
        with self.observer.lock:
            self.observer.totals[self.family, self.stage][0] += 1

    def change(self, *, family=None, stage=None, disconnect=False):
        with self.observer.lock:
            if not self.active:
                return
            self.observer.totals[self.family, self.stage][self.disconnected_at is not None] -= 1
            # ASGI can also report http.disconnect after a finished response.
            # Only remember events observed before the final send has returned;
            # later body/finish messages must not erase that observation.
            if disconnect and self.disconnected_at is None and self.stage != "finishing":
                self.disconnected_at = monotonic()
            if (family, self.stage) in self.observer.totals and self.family not in self.observer.fixed:
                self.family = family
            if stage in _STAGES:
                self.stage = stage
            self.observer.totals[self.family, self.stage][self.disconnected_at is not None] += 1

    def close(self):
        with self.observer.lock:
            if self.active:
                self.observer.totals[self.family, self.stage][self.disconnected_at is not None] -= 1
                self.active = False
                self.observer.requests.pop(self, None)


class RequestActivityObserver:
    # Observe until application cleanup finishes, including suspended streams.
    #
    # No per-request logs, body inspection or extra receive calls. The memory
    # observer reads counters and a capped weak sample only when reporting growth.
    # Stages describe ASGI messages, not proof that bytes reached a client.

    def __init__(self, application, observer):
        self.observer = observer
        self.application = application

    async def __call__(self, scope, receive, send):
        if scope["type"] not in {"http", "websocket"}:
            return await self.application(scope, receive, send)
        activity = self.observer.begin(self.observer.classify(scope))
        timeout_at = scope.get(self.observer.timeout_key)
        scope = {**scope, self.observer.key: activity}

        async def observed_receive():
            message = await receive()
            # Admission can finish a 504 outside observed_send. An ASGI
            # disconnect after that timeout is not evidence of client abort.
            if message["type"] == "http.disconnect" and (timeout_at is None or timeout_at() is None):
                activity.change(disconnect=True)
            return message

        async def observed_send(message):
            kind = message["type"]
            if kind in {"http.response.start", "websocket.accept"}:
                activity.change(stage="response_started")
            elif kind in {"http.response.body", "websocket.send"}:
                if activity.stage != "body_started":
                    activity.change(stage="body_started")
            await send(message)
            if kind == "websocket.close" or (kind == "http.response.body" and not message.get("more_body", False)):
                activity.change(stage="finishing")

        try:
            return await self.application(scope, observed_receive if scope["type"] == "http" else receive, observed_send)
        finally:
            activity.close()
