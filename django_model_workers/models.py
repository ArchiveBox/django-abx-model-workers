import logging
from collections.abc import Callable, Iterable
from datetime import date, datetime, timedelta
from typing import TYPE_CHECKING, Any, ClassVar, cast

from django.db import models
from django.utils import timezone

from . import ACTIVE_STATE_LEASE_SECONDS, RETRY_AT_MAX

if TYPE_CHECKING:
    from django.utils.functional import Promise


class DefaultStatusChoices(models.TextChoices):
    QUEUED = "queued", "Queued"
    STARTED = "started", "Started"
    PAUSED = "paused", "Paused"
    SEALED = "sealed", "Sealed"


logger = logging.getLogger(__name__)


class ModelWithQueue(models.Model):
    """Durable queue fields and atomic lease operations shared by work rows.

    Concrete models own lifecycle transitions. This mixin only owns the common
    database queue protocol: status, retry_at, pause/resume, and claims.
    """

    StatusChoices = DefaultStatusChoices
    INITIAL_STATE: ClassVar[str] = DefaultStatusChoices.QUEUED
    ACTIVE_STATE: ClassVar[str] = DefaultStatusChoices.STARTED
    FINAL_STATES: ClassVar[tuple[str, ...]] = (DefaultStatusChoices.SEALED,)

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

    def bump_retry_at(self, seconds: int = 10) -> None:
        self.retry_at = timezone.now() + timedelta(seconds=seconds)

    @property
    def is_paused(self) -> bool:
        paused_state = getattr(self.StatusChoices, "PAUSED", None)
        return paused_state is not None and self.status == paused_state

    def safe_update(self, update_fields: dict[str, Any], *, refresh: bool = True, extra_filter: dict[str, Any] | None = None) -> bool:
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
        return self.safe_update(dict(kwargs), refresh=refresh, extra_filter={"retry_at": self.retry_at})

    @classmethod
    def get_queue(cls):
        return cls.objects.filter(retry_at__lte=timezone.now()).order_by("retry_at")

    @classmethod
    def claim_for_worker(cls, obj: "ModelWithQueue", lock_seconds: int = ACTIVE_STATE_LEASE_SECONDS) -> bool:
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

    def claim_processing_lock(self, lock_seconds: int = ACTIVE_STATE_LEASE_SECONDS) -> bool:
        if self.status in self.FINAL_STATES or self.retry_at is None:
            return False
        return type(self).claim_for_worker(self, lock_seconds=lock_seconds)

    @classmethod
    def extend_choices(cls, base_choices: type[models.TextChoices]):
        assert issubclass(base_choices, models.TextChoices)

        def wrapper(extra_choices: type[models.TextChoices]) -> type[models.TextChoices]:
            joined = {value: label for value, label in (*base_choices.choices, *extra_choices.choices)}
            choices = models.TextChoices("StatusChoices", joined)
            assert isinstance(choices, type)
            return choices

        return wrapper
