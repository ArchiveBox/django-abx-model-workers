import inspect
import logging
from collections.abc import Callable, Iterable
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, cast

from django.db import models
from django.utils import timezone

from . import ACTIVE_STATE_LEASE_SECONDS, RETRY_AT_MAX

if TYPE_CHECKING:
    from django.utils.functional import Promise


class DefaultStatusChoices(models.TextChoices):
    """The four default states of `ModelWithQueue`. Use `ModelWithQueue.extend_choices()` to add application states."""

    QUEUED = "queued", "Queued"
    STARTED = "started", "Started"
    PAUSED = "paused", "Paused"
    COMPLETED = "completed", "Completed"


logger = logging.getLogger(__name__)


class ModelWithQueue(models.Model):
    """Inherit from this abstract Django model to turn each new row into a queued job.

    - `status` · `CharField` with `queued`, `started`, `paused` and `completed` by default.
    - `retry_at` · `DateTimeField` set to now on creation. A worker moves it forward to reserve the job.
    - `modified_at` · `DateTimeField` updated on save and when a worker claims the job.

    A worker picks a row with `get_queue()`, calls `claim_processing_lock()` and saves the result with
    `update_and_requeue()`. Your app can `pause()` or `resume()` a job between attempts.
    """

    StatusChoices = DefaultStatusChoices
    INITIAL_STATE: ClassVar[str] = DefaultStatusChoices.QUEUED
    ACTIVE_STATE: ClassVar[str] = DefaultStatusChoices.STARTED
    FINAL_STATES: ClassVar[tuple[str, ...]] = (DefaultStatusChoices.COMPLETED,)

    # Construct each field directly so its nullability survives on subclasses.
    @staticmethod
    def StatusField(
        *,
        choices: "type[models.TextChoices] | Iterable[tuple[str, str | Promise]]" = DefaultStatusChoices.choices,
        default: str = DefaultStatusChoices.QUEUED,
        max_length: int = 15,
    ) -> models.CharField:
        return models.CharField(choices=choices, max_length=max_length, default=default, null=False, blank=False, db_index=True)

    @staticmethod
    def RetryAtField(
        *,
        default: Callable[[], datetime] = timezone.now,
        help_text: str = "",
    ) -> "models.DateTimeField[str | date | None, datetime | None]":
        return models.DateTimeField(default=default, null=True, blank=True, db_index=True, help_text=help_text)

    status = StatusField()
    retry_at = RetryAtField()
    modified_at = models.DateTimeField(auto_now=True)

    class Meta:
        abstract = True

    FINAL_OR_ACTIVE_STATES: ClassVar[tuple[str, ...]] = (*FINAL_STATES, ACTIVE_STATE)

    @classmethod
    def status_counts(cls, queryset: models.QuerySet | None = None, statuses: Iterable[str] | None = None) -> dict[str, int]:
        """Count jobs by status. Pass a queryset to count only a subset, or provide the statuses you want to display."""
        qs = queryset if queryset is not None else cls.objects.all()
        return {status: qs.filter(status=status).count() for status in (statuses or cls.StatusChoices.values)}

    @property
    def RETRY_AT(self) -> datetime | None:
        return self.retry_at

    @RETRY_AT.setter
    def RETRY_AT(self, value: datetime | None) -> None:
        self.retry_at = value

    @property
    def STATE(self) -> str:
        return self.status

    @STATE.setter
    def STATE(self, value: str) -> None:
        self.status = value

    warn_on_save_outside_runner: ClassVar[bool] = False
    queue_logger: ClassVar[logging.Logger] = logger
    package_root: ClassVar[Path] = Path(__file__).resolve().parent

    @staticmethod
    def outside_runner() -> tuple[str, str | None] | None:
        return None

    def save(self, *args: Any, **kwargs: Any) -> None:
        if self.warn_on_save_outside_runner and not self._state.adding and (identity := self.outside_runner()):
            process_type, root_type = identity
            root = self.package_root
            caller = "<unknown>"
            frame = inspect.currentframe()
            frame = frame.f_back if frame is not None else None
            try:
                while frame is not None:
                    frame_path = Path(frame.f_code.co_filename).resolve()
                    if frame_path == Path(__file__).resolve():
                        frame = frame.f_back
                        continue
                    if frame_path.is_relative_to(root) and frame_path.name == "models.py" and frame.f_code.co_name == "save":
                        frame = frame.f_back
                        continue
                    if "site-packages" in frame_path.parts:
                        frame = frame.f_back
                        continue
                    try:
                        caller_path = frame_path.relative_to(root.parent)
                    except ValueError:
                        caller_path = frame_path
                    caller = f"{caller_path}:{frame.f_lineno}"
                    break
            finally:
                del frame
            self.queue_logger.warning(
                "%s.save() outside runner process: id=%s status=%s retry_at=%s process=%s root=%s caller=%s",
                type(self).__name__,
                self.pk,
                self.status,
                self.retry_at,
                process_type,
                root_type,
                caller,
            )
        super().save(*args, **kwargs)

    def bump_retry_at(self, seconds: int = 10) -> None:
        """Move this instance’s retry time forward from now by `seconds`. Save the change explicitly."""
        self.retry_at = timezone.now() + timedelta(seconds=seconds)

    @property
    def is_paused(self) -> bool:
        """Return whether the job currently has the paused status."""
        paused_state = getattr(self.StatusChoices, "PAUSED", None)
        return paused_state is not None and self.status == paused_state

    def safe_update(self, update_fields: dict[str, Any], *, refresh: bool = True, extra_filter: dict[str, Any] | None = None) -> bool:
        """Write fields in one update guarded by the primary key and any `extra_filter` conditions.
        The method sets `modified_at` unless supplied. By default it reloads the row even if the guard failed.
        A return value of `False` means the row was deleted or no longer matches.
        """
        values = dict(update_fields)
        values.setdefault("modified_at", timezone.now())
        queryset = type(self).objects.filter(pk=self.pk)
        if extra_filter:
            queryset = queryset.filter(**extra_filter)
        updated = queryset.update(**values)
        if updated != 1 and extra_filter:
            current = type(self).objects.filter(pk=self.pk).values("status").first()
            logger.info(
                "SafeUpdateGuardMiss: %s row %s extra_filter=%s current_status=%s loaded_status=%s update_fields=%s skipped",
                type(self).__name__,
                self.pk,
                extra_filter,
                current.get("status") if current else "<deleted>",
                self.status,
                sorted(values),
            )
        if refresh:
            try:
                self.refresh_from_db()
            except type(self).DoesNotExist:
                pass
        return updated == 1

    def pause(self, *, save: bool = True) -> bool:
        """Stop a job from becoming due until it is resumed. Return `False` if it cannot be paused. With `save=False`,
        change only the Python object.
        """
        paused_state = getattr(self.StatusChoices, "PAUSED", None)
        if paused_state is None or self.status in self.FINAL_STATES or self.is_paused:
            return False
        previous_status = self.status
        self.status = paused_state
        self.retry_at = RETRY_AT_MAX
        if save:
            return self.safe_update(
                {"status": paused_state, "retry_at": RETRY_AT_MAX},
                extra_filter={"status": previous_status},
            )
        return True

    def resume(self, *, when: datetime | None = None, save: bool = True) -> bool:
        """Put a paused job back in the queue for the given time, or immediately if `when` is omitted. Return whether the
        change succeeded.
        """
        paused_state = getattr(self.StatusChoices, "PAUSED", None)
        if paused_state is None or not self.is_paused:
            return False
        resume_at = when or timezone.now()
        self.status = self.StatusChoices.QUEUED
        self.retry_at = resume_at
        if save:
            return self.safe_update(
                {"status": self.StatusChoices.QUEUED, "retry_at": resume_at},
                extra_filter={"status": paused_state},
            )
        return True

    def update_and_requeue(self, *, refresh: bool = True, **kwargs: Any) -> bool:
        """Save changes only while the database still holds the loaded `retry_at`. A return value of `False`
        means this attempt could not publish its result. Stop writing and let the current owner proceed.

        Supply a future `retry_at` to schedule a retry, or `retry_at=None` to take the row out of the queue.
        Pass the new `status` in the same call when the job changes state.
        """
        return self.safe_update(dict(kwargs), refresh=refresh, extra_filter={"retry_at": self.retry_at})

    @classmethod
    def get_queue(cls):
        """Return rows whose retry time has arrived, earliest first. Selecting a row leaves it available to other workers."""
        return cls.objects.filter(retry_at__lte=timezone.now()).order_by("retry_at")

    @classmethod
    def claim_for_worker(cls, obj: "ModelWithQueue", lock_seconds: int = ACTIVE_STATE_LEASE_SECONDS) -> bool:
        """Reserve `obj` only if its stored deadline is due and still matches the loaded value. On success,
        update `retry_at` and `modified_at` in the database and on the instance. The status stays unchanged.
        """
        now = timezone.now()
        lock_until = now + timedelta(seconds=lock_seconds)
        updated = cls.objects.filter(pk=obj.pk, retry_at=obj.retry_at, retry_at__lte=now).update(
            retry_at=lock_until,
            modified_at=now,
        )
        if updated == 1:
            obj.retry_at = lock_until
            cast(Any, obj).modified_at = now
        return updated == 1

    def claim_processing_lock(self, lock_seconds: int = ACTIVE_STATE_LEASE_SECONDS, *, refresh: bool = False) -> bool:
        """Reserve a due job for 60 seconds by default. Start work only if this returns `True`. Another worker can retry
        after the deadline if the first one stops.
        """
        if self.status in self.FINAL_STATES or self.retry_at is None:
            return False
        if not type(self).claim_for_worker(self, lock_seconds=lock_seconds):
            return False
        if refresh:
            self.refresh_from_db()
        return True

    @classmethod
    def extend_choices(cls, base_choices: type[models.TextChoices]):
        """Decorate a Django `TextChoices` class to combine its states with the supplied base choices."""
        assert issubclass(base_choices, models.TextChoices)

        def wrapper(extra_choices: type[models.TextChoices]) -> type[models.TextChoices]:
            joined = {value: label for value, label in (*base_choices.choices, *extra_choices.choices)}
            choices = models.TextChoices("StatusChoices", joined)
            assert isinstance(choices, type)
            return choices

        return wrapper
