import io
import logging
import time

import pytest

from django_model_workers.memory_observer import MemoryObserver


@pytest.mark.parametrize("kwargs", [{"interval": 0}, {"growth_bytes": -1}, {"min_report_interval": 0}])
def test_observer_rejects_invalid_bounds(kwargs):
    with pytest.raises(ValueError, match="positive"):
        MemoryObserver(**kwargs)


def test_observer_idle_graceful_stop_and_single_start():
    output = io.StringIO()
    logger = logging.Logger("observer-lifecycle-test")
    logger.addHandler(logging.StreamHandler(output))
    observer = MemoryObserver(logger=logger)
    with observer:
        with pytest.raises(RuntimeError, match="already started"):
            observer.start()
    started = time.monotonic()
    assert observer.stop()
    assert time.monotonic() - started < 0.2
    assert observer._thread is not None and not observer._thread.is_alive()
    assert output.getvalue().count("worker_memory_baseline") == 1
    assert "growth" not in output.getvalue()
    assert "unavailable" not in output.getvalue()
    with pytest.raises(RuntimeError, match="already started"):
        observer.start()
