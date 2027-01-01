from importlib.metadata import distribution, packages_distributions

from django.db import models

from django_abx_model_workers.models import ModelWithQueue
from django_abx_model_workers.scheduler import first_due_id


class Package(ModelWithQueue):
    name = models.CharField(max_length=200, unique=True)
    version = models.CharField(max_length=100, blank=True)
    files = models.PositiveIntegerField(default=0)


def find_packages(state, budget, listings):
    # Check the installed dependencies that provide the Django runtime and
    # worker functions. Preserve the position across bounded scans.
    installed = packages_distributions()
    names = sorted({name for module in ("django", "asgiref", "sqlparse", "psutil") for name in installed[module]})
    offset = state.get("offset", 0)
    page = names[offset : offset + budget]
    for name in page:
        Package.objects.get_or_create(name=name)
    state["offset"] = (offset + len(page)) % len(names)
    return len(page)


def run_next():
    pending = Package.objects.filter(status=Package.StatusChoices.QUEUED)
    pk = first_due_id(pending)
    if pk is None:
        return False
    row = pending.get(pk=pk)
    if not row.claim_processing_lock():
        return False
    package = distribution(row.name)
    return row.update_and_requeue(
        status=Package.StatusChoices.COMPLETED,
        retry_at=None,
        version=package.version,
        files=len(package.files),
    )


class PackageFile(ModelWithQueue):
    package = models.ForeignKey(Package, related_name="entries", on_delete=models.CASCADE)
    path = models.TextField()
