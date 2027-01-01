import os
import subprocess
import sys
from pathlib import Path

import pytest

from django_abx_model_workers import resource_admission as resources
from django_abx_model_workers.resource_admission import ResourceAdmission, disk_backed_swap_free_bytes


def test_idle_job_can_progress_during_http_io_without_admitting_parallel_work():
    # A busy http process shares io.pressure with the idle job worker.
    assert resources.task_pressure("io stalls", active=0, io_full_percent=54.72) is None
    assert resources.task_pressure("io stalls", active=1, io_full_percent=54.72) == "io stalls"
    assert resources.task_pressure("io stalls", active=0, io_full_percent=90) == "io stalls"
    for reason in ("memory stalls, io stalls", "cpu quota throttling", "memory headroom 0 bytes", "disk space"):
        assert resources.task_pressure(reason, active=0, io_full_percent=54.72) == reason


def test_cpu_waiting_allows_one_job_but_does_not_override_resource_limits():
    assert resources.task_pressure("cpu stalls", active=0, io_full_percent=0) is None
    assert resources.task_pressure("cpu stalls", active=1, io_full_percent=0) == "cpu stalls"
    for reason in ("cpu quota throttling", "memory stalls, cpu stalls", "cpu stalls, io stalls"):
        assert resources.task_pressure(reason, active=0, io_full_percent=0) == reason


def test_cpu_admission_respects_process_affinity():
    admission = ResourceAdmission()
    available = len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else os.cpu_count()
    assert available is not None and 1 <= admission.task_limit(100000) <= available
    assert admission.task_limit(1) == 1


def test_http_admission_requires_sustained_pressure_and_slow_requests():
    admission = ResourceAdmission()
    # A busy host, a burst of fresh thumbnails, and a single wedged read
    # must all leave ordinary HTTP traffic flowing.
    for now in range(0, 20, 2):
        assert admission.sustained_http_limit(7, slow=1, now=now) is None
    for now in range(20, 30, 2):
        assert admission.sustained_http_limit(7, slow=6, now=now) is None
    assert admission.sustained_http_limit(7, slow=6, now=30) == 7
    assert admission.sustained_http_limit(7, slow=0, now=32) is None
    assert admission.sustained_http_limit(7, slow=6, now=34) is None
    assert admission.sustained_http_limit(None, slow=6, now=36) is None
    assert admission.sustained_http_limit(7, slow=6, now=38) is None
    # Missing samples do not prove the pressure lasted through a gap.
    assert admission.sustained_http_limit(7, slow=6, now=52) is None


def test_http_cpu_utilization_requires_two_samples_and_respects_fractional_quota():
    admission = ResourceAdmission()
    assert admission.observe_http_cpu("quarter-core", 100, 0.25, 0) is None
    assert admission.observe_http_cpu("quarter-core", 100.4375, 0.25, 2) == 87.5
    assert admission.observe_http_cpu("quarter-core", 100.9375, 0.25, 4) == 100
    assert admission.observe_http_cpu("quarter-core", 100.9375, 0.25, 6) == 0
    assert admission.observe_http_cpu("quarter-core", 0, 0.25, 8) is None
    assert admission.observe_http_cpu("quarter-core", 1, 0.25, 8) is None
    assert admission.observe_http_cpu("host", 100, 4, 8) is None


def test_http_workers_respect_cpu_capacity():
    import math

    admission = ResourceAdmission()
    assert 1 <= admission.http_workers() <= max(1, math.ceil(admission.cpu_capacity()))


def test_cpu_quota_admission_uses_fresh_throttling_without_sticky_history():
    admission = ResourceAdmission()
    assert not admission.observe_cpu_throttling("job", 50, 0, 100_000)
    assert admission.observe_cpu_throttling("job", 70, 2, 100_000)
    assert not admission.observe_cpu_throttling("job", 70, 4, 100_000)
    assert not admission.observe_cpu_throttling("job", 0, 6, 100_000)
    assert admission.observe_cpu_throttling("job", 10, 8, 100_000)
    # Each ancestor has an independent quota/counter, including idle intervals.
    assert not admission.observe_cpu_throttling("parent", 10, 8, 100_000)
    assert admission.observe_cpu_throttling("parent", 30, 10, 100_000)
    assert not admission.observe_cpu_throttling("job", 10, 10, 100_000)
    assert not admission.observe_cpu_throttling("job", 10, 10, 100_000)
    # Non-default bandwidth periods must use their actual configured duration.
    assert not admission.observe_cpu_throttling("short-period", 0, 0, 10_000)
    assert admission.observe_cpu_throttling("short-period", 200, 2, 10_000)


def test_brief_cpu_quota_bursts_do_not_starve_admission():
    admission = ResourceAdmission()
    # Oct 28 12:52 UTC: two throttled periods consumed only 12,936us
    # over 2.00049s (0.65%), while CPU usage averaged 1.93 of its 3.5 cores.
    # Counting any throttled period as saturation repeatedly serialized work.
    assert not admission.observe_cpu_throttling("job", 1738, 546560.26710106, 100_000)
    assert not admission.observe_cpu_throttling("job", 1740, 546562.267593801, 100_000)
    # Real Linux burst reproduction: sixteen workers use 80ms CPU every two
    # seconds. The kernel reports 3/5 active periods throttled despite average
    # usage of only 0.64 cores of 3.5. Idle time must count toward available CPU.
    assert not admission.observe_cpu_throttling("bursts", 0, 0, 100_000)
    for index in range(1, 11):
        assert not admission.observe_cpu_throttling("bursts", index * 3, index * 2, 100_000)


def test_task_admission_stages_first_job_then_uses_measured_headroom():
    admission = ResourceAdmission()
    # Exercise the warmup policy with explicit headroom. The integration entry
    # point must also defer under real host PSI, including on busy CI runners.
    assert admission.slots_for_headroom(3, active=0, observed_cost=None, available=1_100_000_000) == 1
    assert admission.slots_for_headroom(3, active=1, observed_cost=None, available=1_100_000_000) == 0
    assert admission.slots_for_headroom(3, active=0, observed_cost=None, available=0) == 0
    assert admission.slots_for_headroom(0, active=0, observed_cost=None, available=1_100_000_000) == 0
    # One observed peak costs 500 MB; only measured space is reserved for
    # each additional in-flight task, with no fixed minimum RAM.
    assert admission.slots_for_headroom(3, active=0, observed_cost=500_000_000, available=1_100_000_000) == 2
    assert admission.slots_for_headroom(3, active=1, observed_cost=500_000_000, available=400_000_000) == 0
    assert admission.slots_for_headroom(3, active=1, observed_cost=500_000_000, available=900_000_000) == 0
    assert admission.slots_for_headroom(3, active=1, observed_cost=500_000_000, available=1_100_000_000) == 1
    # Idle is not permission to exceed an already measured job cost.
    assert admission.slots_for_headroom(3, active=0, observed_cost=500_000_000, available=0) == 0
    assert admission.slots_for_headroom(3, active=0, observed_cost=500_000_000, available=499_999_999) == 0
    assert admission.slots_for_headroom(3, active=0, observed_cost=500_000_000, available=500_000_000) == 1
    # Headroom from memory_headroom() also includes disk-backed free swap.
    assert admission.slots_for_headroom(3, active=0, observed_cost=500_000_000, available=2_000_000_000) == 3
    assert admission.slots_for_headroom(3, active=0, observed_cost=0, available=1_100_000_000) == 1
    assert admission.additional_task_slots(3, active=1, observed_cost=None) == 0


def test_memory_observation_tracks_a_real_child_process():
    admission = ResourceAdmission()
    before = admission.process_tree_memory()
    assert before is not None
    child = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "import sys; allocation = bytearray(64 * 1024 * 1024); allocation[0] = 1; print(len(allocation), flush=True); sys.stdin.read()",
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert child.stdout is not None
        assert child.stdout.readline().strip() == str(64 * 1024 * 1024)
        during = admission.process_tree_memory()
        assert during is not None
        assert during > before + 32 * 1024 * 1024
        growth = during - before
        # The child already occupies its measured peak. Free headroom of one
        # more peak can admit one more child; charging this allocation again
        # incorrectly serializes the workload.
        assert admission.slots_for_headroom(2, active=1, observed_cost=growth, available=growth, active_memory=growth) == 1
    finally:
        assert child.stdin is not None
        child.stdin.close()
        assert child.wait(timeout=10) == 0


def test_active_memory_credit_preserves_remaining_peak_reservation():
    admission = ResourceAdmission()
    # Only bytes measured above the isolated job's idle baseline count.
    # Already-free headroom must still cover its remaining growth and every
    # newly admitted job's entire peak.
    assert admission.slots_for_headroom(2, 1, 500, 800, active_memory=200) == 1
    assert admission.slots_for_headroom(2, 1, 500, 799, active_memory=200) == 0
    assert admission.slots_for_headroom(2, 1, 500, 500, active_memory=500) == 1
    assert admission.slots_for_headroom(2, 1, 500, 499, active_memory=500) == 0
    # Missing measurements (including overlapping jobs) keep the original
    # conservative reservation. Neither bad input nor retained idle memory
    # may create extra headroom for new work.
    assert admission.slots_for_headroom(2, 1, 500, 500, active_memory=None) == 0
    assert admission.slots_for_headroom(2, 1, 500, 999, active_memory=-1) == 0
    assert admission.slots_for_headroom(2, 1, 500, 499, active_memory=1000) == 0
    assert admission.slots_for_headroom(2, 0, 500, 499, active_memory=1000) == 0
    assert admission.slots_for_headroom(3, 2, 500, 1000, active_memory=None) == 0


@pytest.mark.parametrize("page_out", [False, True] if sys.platform.startswith("linux") else [False])
def test_memory_observation_counts_shared_pages_once_on_linux(page_out):
    admission = ResourceAdmission()
    before = admission.process_tree_memory()
    assert before is not None
    size = 128 * 1024 * 1024
    child = subprocess.Popen(
        [
            sys.executable,
            "-c",
            """
import mmap
import os
import sys
size = 128 * 1024 * 1024
if sys.argv[1] == "True":
    # Ask Linux to page out this private allocation before fork. With
    # swap disabled the same pages remain resident and still count once.
    allocation = mmap.mmap(-1, size, flags=mmap.MAP_PRIVATE | mmap.MAP_ANONYMOUS)
    for offset in range(0, size, mmap.PAGESIZE):
        allocation[offset] = 1
    allocation.madvise(21)  # Linux MADV_PAGEOUT
else:
    allocation = bytearray(size)
children = []
for _ in range(2):
    pid = os.fork()
    if pid == 0:
        sys.stdin.read()
        os._exit(0)
    children.append(pid)
print(len(allocation), flush=True)
sys.stdin.read()
for pid in children:
    os.waitpid(pid, 0)
""",
            str(page_out),
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert child.stdout is not None
        assert child.stdout.readline().strip() == str(size)
        during = admission.process_tree_memory()
        assert during is not None
        growth = during - before
        assert growth > size // 2
        if sys.platform.startswith("linux"):
            # These three real processes share one allocation. Linux PSS and
            # summing RSS differ by two copies, including inside a cgroup.
            assert growth < size * 2, f"Shared allocation counted repeatedly: {growth}"
    finally:
        assert child.stdin is not None
        child.stdin.close()
        assert child.wait(timeout=10) == 0


def test_disk_backed_swap_headroom_excludes_zram_but_keeps_backing_swap():
    swaps = """Filename Type Size Used Priority
/dev/zram0 partition 1000 100 100
/swapfile file 2000 500 -2
/dev/disk-swap partition 4000 1000 -3
"""

    assert disk_backed_swap_free_bytes(swaps, {"zram0", "254:0"}) == 4_500 * 1024


def test_disk_backed_swap_headroom_excludes_zram_device_alias():
    swaps = """Filename Type Size Used Priority
/dev/block/254:0 partition 800 200 100
/swapfile file 500 100 -2
"""

    assert disk_backed_swap_free_bytes(swaps, {"zram0", "254:0"}) == 400 * 1024


def test_idle_task_counts_only_reclaimable_zfs_data():
    # Simultaneous Linux meminfo and OpenZFS samples on two job hosts.
    # On the first, MemAvailable alone kept an idle worker waiting for minutes.
    memory = {
        "MemTotal": 15_616_960 * 1024,
        "Active(file)": 186_588 * 1024,
        "Inactive(file)": 557_992 * 1024,
        "KReclaimable": 1_401_436 * 1024,
        "SReclaimable": 1_401_436 * 1024,
    }
    arc = {
        "memory_all_bytes": 15_991_767_040,
        "size": 4_440_311_440,
        "c_min": 499_742_720,
        "c_max": 14_918_025_216,
        "mru_evictable_data": 884_140_544,
        "mfu_evictable_data": 1_324_226_048,
    }
    extra = resources.zfs_arc_reclaimable_bytes(memory, arc, 300)
    assert extra == 2_152_961_740
    headroom = (2_041_692 - 524_288) * 1024
    cost = 1_959_986_176
    assert ResourceAdmission.slots_for_headroom(4, 0, cost, headroom) == 0
    assert ResourceAdmission.slots_for_headroom(4, 0, cost, headroom + extra) == 1

    # The page cache on the second host protects its entire ARC from reclaim.
    assert (
        resources.zfs_arc_reclaimable_bytes(
            {
                "MemTotal": 15_729_664 * 1024,
                "Active(file)": 279_512 * 1024,
                "Inactive(file)": 314_008 * 1024,
                "KReclaimable": 711_084 * 1024,
                "SReclaimable": 711_084 * 1024,
            },
            {
                "memory_all_bytes": 16_107_175_936,
                "size": 1_723_620_320,
                "c_min": 503_349_248,
                "c_max": 15_033_434_112,
                "mru_evictable_data": 286_316_544,
                "mfu_evictable_data": 756_054_528,
            },
            300,
        )
        == 0
    )
    assert resources.zfs_arc_reclaimable_bytes(memory, arc, 0) == 884_140_544 + 1_324_226_048
    assert resources.zfs_arc_reclaimable_bytes(memory, arc | {"c_min": arc["size"]}, 0) == 0
    assert resources.zfs_arc_reclaimable_bytes(memory | {"MemTotal": 1024**3}, arc, 300) == 0
    assert resources.zfs_arc_reclaimable_bytes(memory | {"KReclaimable": memory["SReclaimable"] + extra}, arc, 300) == 0


def test_memory_stall_counter_recovers_without_resetting_monitor():
    # Real kernel PSI units: cumulative microseconds and ten-second average.
    # Decision samples exercise the policy, not simulated workers/processes.
    admission = ResourceAdmission()
    assert admission.observe_stalls("host", 100, 0.0, 0.0, 10.0) is False
    assert admission.observe_stalls("host", 400100, 20.0, 2.0, 10.0) is True
    assert admission.observe_stalls("host", 400100, 20.0, 4.0, 10.0) is False
    assert admission.observe_stalls("new-cgroup", 900, 20.0, 0.0, 10.0) is True
    assert admission.observe_stalls("new-cgroup", 900, 20.0, 2.0, 10.0) is False


def test_transient_and_low_memory_stalls_do_not_starve_admission():
    admission = ResourceAdmission()
    for sample in range(20):
        assert admission.observe_stalls("host", sample * 2600, 0.13, sample * 2.0, 10.0) is False
    # One large interval alone is not sustained pressure; the rolling average
    # must agree before deferring work.
    assert admission.observe_stalls("host", 1_000_000, 0.13, 40.0, 10.0) is False


def test_cpu_and_io_pressure_counters_recover_independently():
    admission = ResourceAdmission()
    # Observed CPU samples (Oct 12 02:26 UTC). Memory PSI was zero;
    # the old admission check missed this sustained runnable CPU contention.
    assert admission.observe_stalls("cpu", 71414359784, 61.46, 0.0, 50.0)
    assert admission.observe_stalls("cpu", 71415840067, 63.19, 2.02, 50.0)
    assert admission.observe_stalls("cpu", 71417391396, 65.69, 4.03, 50.0)
    assert not admission.observe_stalls("memory", 8062503, 0.0, 4.03, 10.0)
    assert admission.observe_stalls("io", 11813206354, 11.49, 4.03, 10.0)
    # A stale rolling average must not hold admission after current stalls stop.
    assert not admission.observe_stalls("cpu", 71417391396, 65.69, 6.03, 50.0)
    assert not admission.observe_stalls("io", 11813206354, 11.49, 6.03, 10.0)
    # Distinct cgroups have independent counters; reset counters are not load.
    assert not admission.observe_stalls("cpu", 1, 65.69, 8.03, 50.0)
    assert not admission.observe_stalls("other-cpu", 42, 49.0, 8.03, 50.0)


def test_auto_admission_grows_gradually_and_backs_off_without_canceling_work():
    admission = ResourceAdmission()
    assert admission.task_limit(0) == admission.task_limit(100000)
    assert admission.concurrency_limit(4, pressure=False, now=0) == 2
    assert admission.concurrency_limit(4, pressure=False, now=5) == 2
    assert admission.concurrency_limit(4, pressure=False, now=10) == 3
    assert admission.concurrency_limit(4, pressure=True, now=11) == 1
    assert admission.concurrency_limit(4, pressure=False, now=15) == 1
    assert admission.concurrency_limit(4, pressure=False, now=21) == 2
    assert admission.concurrency_limit(1, pressure=False, now=40) == 1


def test_smaller_task_set_does_not_throttle_other_task_sets_on_the_same_runner():
    admission = ResourceAdmission()
    # A real stall on the CI host must block all parallel starts. Test how
    # two task sets share the learned limit when both fit in available memory.
    cost = 1024 * 1024
    available = 8 * cost
    slots = admission.slots_for_headroom(8, active=1, observed_cost=cost, available=available)
    assert admission.refill_slots(8, 1, slots, now=0, initial=8) == (8, 7)
    slots = admission.slots_for_headroom(4, active=4, observed_cost=cost, available=available)
    assert admission.refill_slots(4, 4, slots, now=1) == (4, 0)
    slots = admission.slots_for_headroom(8, active=4, observed_cost=cost, available=available)
    assert admission.refill_slots(8, 4, slots, now=2) == (8, 4)


def test_memory_limited_refills_do_not_accumulate_parallel_starts():
    import psutil

    admission = ResourceAdmission()
    # Reserve the entire host for the running job. A refill must not
    # learn that parallel work fits when no second job can start.
    cost = psutil.virtual_memory().total + psutil.swap_memory().total
    assert admission.additional_task_slots(3, active=1, observed_cost=cost) == 0
    assert admission._concurrency == 1

    # A limit learned before the job grew must also come back down.
    admission = ResourceAdmission()
    assert admission.concurrency_limit(3, pressure=False, now=0) == 2
    assert admission.concurrency_limit(3, pressure=False, now=10) == 3
    assert admission.additional_task_slots(3, active=1, observed_cost=cost) == 0
    assert admission._concurrency == 1


def test_growth_clock_advances_only_when_the_limit_grows():
    admission = ResourceAdmission()
    # A busy job can leave room for only itself across many refills.
    # As soon as memory returns, try one more before growing again.
    for now in range(0, 60, 2):
        assert admission.concurrency_limit(1, pressure=False, now=now) == 1
    assert admission.concurrency_limit(3, pressure=False, now=59) == 2
    assert admission.concurrency_limit(3, pressure=False, now=60) == 2
    assert admission.concurrency_limit(3, pressure=False, now=69) == 3


def test_first_io_stall_prevents_initial_worker_burst():
    admission = ResourceAdmission()
    assert admission.concurrency_limit(6, pressure=True, partial_pressure=True, now=0, initial=12) == 1
    assert admission.concurrency_limit(6, pressure=False, now=10, initial=12) == 2


def test_worker_concurrency_respects_task_ceiling_and_pressure():
    admission = ResourceAdmission()
    assert admission.concurrency_limit(6, pressure=False, now=0, initial=12) == 6
    assert admission.concurrency_limit(6, pressure=True, now=1, initial=12) == 3
    assert admission.concurrency_limit(6, pressure=False, now=2, initial=12) == 3
    assert admission.concurrency_limit(6, pressure=False, now=11, initial=12) == 4


def test_memory_observation_ignores_reclaimable_page_cache_of_written_files(tmp_path):
    # Workers write hundreds of MB of output files. Their page cache is
    # reclaimable, so it must not be charged as per-task memory cost.
    admission = ResourceAdmission()
    before = admission.process_tree_memory()
    assert before is not None
    output = tmp_path / "job-output.bin"
    with output.open("wb") as file:
        for _ in range(256):
            file.write(os.urandom(1024 * 1024))
        file.flush()
        os.fsync(file.fileno())
    during = admission.process_tree_memory()
    assert during is not None
    assert output.stat().st_size == 256 * 1024 * 1024
    assert during - before < 128 * 1024 * 1024, f"Page cache counted as job memory: {during - before}"


def test_admission_rejects_an_explicit_requirement_larger_than_total_memory():
    import psutil

    admission = ResourceAdmission()
    # This requirement exceeds the actual machine's entire RAM and swap;
    # no allocation, fake pressure source, or modified host limit is needed.
    cost = psutil.virtual_memory().total + psutil.swap_memory().total + 1
    assert "memory headroom" in (admission.resource_pressure(required_memory=cost) or "")


def test_task_admission_preserves_the_real_worker_memory_reserve():
    import psutil

    admission = ResourceAdmission()
    # The guard requires physical RAM even if swap is available.
    reserve = psutil.virtual_memory().total + 1
    # The same configured reserve must reject warmup and measured parallel
    # work. No allocation or synthetic memory readings are needed to prove it.
    assert admission.memory_headroom(minimum_free=reserve) == 0
    assert admission.memory_headroom(minimum_free=reserve, required_memory=1024**3) == 0
    assert admission.additional_task_slots(2, active=0, observed_cost=None, minimum_free=reserve) == 0
    assert admission.additional_task_slots(2, active=1, observed_cost=1, minimum_free=reserve) == 0
    assert "memory headroom" in (admission.resource_pressure(required_memory=0, minimum_free=reserve) or "")


def test_partial_io_stalls_block_parallel_starts_without_restarting_recovery():
    admission = ResourceAdmission()
    assert admission.concurrency_limit(4, pressure=False, now=0) == 2
    assert admission.concurrency_limit(4, pressure=False, now=10) == 3
    # Repeated checks during a long stall still allow at most one job.
    for now in range(12, 32, 2):
        assert admission.concurrency_limit(4, pressure=True, partial_pressure=True, now=now) == 1
    assert admission.concurrency_limit(4, pressure=False, now=32) == 2
    assert admission.concurrency_limit(4, pressure=False, now=34) == 2
    # A subsequent partial stall must not erase the full-pressure cooldown.
    assert admission.concurrency_limit(4, pressure=True, now=35) == 1
    assert admission.concurrency_limit(4, pressure=True, partial_pressure=True, now=37) == 1
    assert admission.concurrency_limit(4, pressure=False, now=39) == 1
    assert admission.concurrency_limit(4, pressure=False, now=45) == 2


@pytest.mark.parametrize(
    ("stat", "expected"),
    [
        ("active_file 216002560\ninactive_file 1555210240\n", 1962287104),
        ("active_file 216002560\ninactive_file 1555210240\nfile_dirty 104857600\nfile_writeback 52428800\n", 1805000704),
        ("active_file 0\ninactive_file 0\n", 191074304),
        ("active_file 10\nfile_dirty 20\n", 191074304),
        ("active_file 9999999999\n", 2147483648),
        ("active_file invalid\n", 191074304),
        ("malformed line with extra fields\n", 191074304),
        (None, 191074304),
    ],
)
def test_startup_cgroup_clean_cache_credit(tmp_path: Path, stat: str | None, expected: int):
    for name, value in {"memory.max": 2147483648, "memory.current": 1956409344, "memory.swap.max": 0, "memory.swap.current": 0}.items():
        (tmp_path / name).write_text(str(value))
    if stat is not None:
        (tmp_path / "memory.stat").write_text(stat)
    assert resources._cgroup_available_memory_bytes(tmp_path, host_swap_free=500) == expected


def test_startup_cgroup_swap_and_unknown_limits(tmp_path: Path):
    assert resources._cgroup_available_memory_bytes(tmp_path, host_swap_free=500) is None
    (tmp_path / "memory.max").write_text("max")
    (tmp_path / "memory.current").write_text("100")
    assert resources._cgroup_available_memory_bytes(tmp_path, host_swap_free=500) is None
    (tmp_path / "memory.max").write_text("1000")
    assert resources._cgroup_available_memory_bytes(tmp_path, host_swap_free=500) == 900
    (tmp_path / "memory.swap.max").write_text("500")
    (tmp_path / "memory.swap.current").write_text("200")
    assert resources._cgroup_available_memory_bytes(tmp_path, host_swap_free=500) == 1200
    assert resources._cgroup_available_memory_bytes(tmp_path, host_swap_free=100) == 1000
    (tmp_path / "memory.swap.max").write_text("max")
    assert resources._cgroup_available_memory_bytes(tmp_path, host_swap_free=0) == 900
    assert resources._cgroup_available_memory_bytes(tmp_path, host_swap_free=100) == 1000
