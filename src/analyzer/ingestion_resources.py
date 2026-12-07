"""Linux disk and memory guards for an isolated ingestion subprocess."""

import os
import shutil
import signal
from collections.abc import Callable
from pathlib import Path
from subprocess import Popen
from time import monotonic, sleep

import psutil

from analyzer.validation import disk_bytes

_POLL_SECONDS = 0.5
_STOP_GRACE_SECONDS = 8


def _cgroup_directory() -> Path | None:
    try:
        membership = Path("/proc/self/cgroup").read_text(encoding="utf-8")
    except OSError:
        return None
    for line in membership.splitlines():
        if line.startswith("0::"):
            group = Path(line[3:].lstrip("/"))
            if ".." not in group.parts:
                return Path("/sys/fs/cgroup") / group
    return None


def _read_memory_file(directory: Path, name: str) -> str:
    try:
        return (directory / name).read_text(encoding="ascii").strip()
    except OSError:
        # The v2 memory controller need not be available for a manual run.
        return ""


def _memory_bytes(directory: Path, name: str) -> int | None:
    value = _read_memory_file(directory, name)
    return int(value) if value.isdecimal() else None


def _cgroup_fields(directory: Path, name: str) -> dict[str, int]:
    return {
        key: int(value)
        for key, value in (
            line.split() for line in _read_memory_file(directory, name).splitlines()
        )
    }


def _tree_memory(process: psutil.Process) -> tuple[int, int]:
    pss = rss = 0
    try:
        children = process.children(recursive=True)
    except psutil.AccessDenied:
        children = ()
    except psutil.NoSuchProcess:
        return 0, 0
    for child in (process, *children):
        try:
            usage = child.memory_full_info()
        except psutil.AccessDenied:
            try:
                rss += child.memory_info().rss
            except psutil.NoSuchProcess, psutil.AccessDenied:
                pass
        except psutil.NoSuchProcess:
            continue
        else:
            pss += usage.pss
            rss += usage.rss
    return pss, rss


def _exited(process: Popen) -> bool:
    # Keep the PID reserved until we have stopped any remaining group members.
    return (
        os.waitid(os.P_PID, process.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT)
        is not None
    )


def _signal_group(process: Popen, sig: signal.Signals) -> None:
    try:
        os.killpg(process.pid, sig)
    except ProcessLookupError:
        pass


def _reap(process: Popen) -> int:
    if not _exited(process):
        _signal_group(process, signal.SIGTERM)
        deadline = monotonic() + _STOP_GRACE_SECONDS
        while not _exited(process) and monotonic() < deadline:
            sleep(0.1)
    # If the coordinator already exited, surviving workers must not overlap its retry.
    _signal_group(process, signal.SIGKILL)
    return process.wait(timeout=2)


def supervise_ingestion(
    root: Path,
    command: list[str],
    *,
    lock_fd: int,
    disk_limit: int,
    memory_limit: int,
    disk_reserve: int,
    stopping: Callable[[], bool],
    on_sample: Callable[[dict], None] | None = None,
) -> dict:
    """Run ingestion with inherited workspace locking and sampled resource bounds.

    Cgroup OOM counters identify kills in a dedicated service cgroup, not individual
    PIDs. A raw SIGKILL or an allocation-pressure event is not proof of an OOM kill.
    """
    start = monotonic()
    cgroup = _cgroup_directory()
    baseline = _cgroup_fields(cgroup, "memory.events") if cgroup is not None else {}
    events_delta: dict[str, int] = {}
    stats = {
        "peak_pss_bytes": 0,
        "peak_rss_sum_bytes": 0,
        "peak_cgroup_bytes": None,
        "cgroup_memory_max_bytes": None,
        "cgroup_memory_events_delta": events_delta,
        "oom_killed": False,
        "returncode": None,
    }

    def sample_cgroup() -> int | None:
        if cgroup is None:
            return None
        current = _memory_bytes(cgroup, "memory.current")
        if current is not None:
            stats["peak_cgroup_bytes"] = max(stats["peak_cgroup_bytes"] or 0, current)
        stats["cgroup_memory_max_bytes"] = _memory_bytes(cgroup, "memory.max")
        for key, value in _cgroup_fields(cgroup, "memory.events").items():
            if key in baseline:
                events_delta[key] = max(0, value - baseline[key])
        stats["oom_killed"] = bool(
            events_delta.get("oom_kill") or events_delta.get("oom_group_kill")
        )
        return current

    def guard(
        used: int, free: int, current: int | None, pss: int = 0
    ) -> tuple[str | None, str | None]:
        if stats["oom_killed"]:
            return "memory", "cgroup memory.events recorded an OOM kill"
        if stopping():
            return "shutdown", "shutdown requested"
        if used > disk_limit:
            return (
                "disk",
                f"workspace disk budget reached ({used} > {disk_limit} bytes)",
            )
        if free < disk_reserve:
            return (
                "disk",
                f"host disk reserve reached ({free} < {disk_reserve} bytes free)",
            )
        if pss > memory_limit:
            return (
                "memory",
                f"process-tree PSS budget reached ({pss} > {memory_limit} bytes)",
            )
        maximum = stats["cgroup_memory_max_bytes"]
        limit = min(memory_limit, maximum) if maximum is not None else memory_limit
        if cgroup is not None and current is not None and current >= limit:
            # Clean inactive file cache can be reclaimed by the memory controller.
            fields = _cgroup_fields(cgroup, "memory.stat")
            reclaimable = max(
                0,
                fields.get("inactive_file", 0)
                - fields.get("file_dirty", 0)
                - fields.get("file_writeback", 0),
            )
            charged = current - reclaimable
            if charged >= limit:
                return (
                    "memory",
                    (
                        f"cgroup memory usage guard reached ({charged} >= {limit} bytes "
                        "excluding reclaimable file cache)"
                    ),
                )
        return None, None

    used = initial = peak_disk = disk_bytes(root)
    free = shutil.disk_usage(root).free
    kind, blocked = guard(used, free, sample_cgroup())
    if kind is None:
        process = Popen(command, start_new_session=True, pass_fds=(lock_fd,))
        try:
            measured = psutil.Process(process.pid)
            while not _exited(process):
                current = sample_cgroup()
                pss, rss = _tree_memory(measured)
                used = disk_bytes(root)
                free = shutil.disk_usage(root).free
                peak_disk = max(peak_disk, used)
                stats["peak_pss_bytes"] = max(stats["peak_pss_bytes"], pss)
                stats["peak_rss_sum_bytes"] = max(stats["peak_rss_sum_bytes"], rss)
                kind, blocked = guard(used, free, current, pss)
                if on_sample is not None:
                    on_sample(
                        {
                            "pss_bytes": pss,
                            "rss_sum_bytes": rss,
                            "cgroup_bytes": current,
                            "cgroup_memory_max_bytes": stats["cgroup_memory_max_bytes"],
                            "disk_free_bytes": free,
                        }
                    )
                if kind is not None:
                    break
                sleep(_POLL_SECONDS)
        finally:
            stats["returncode"] = _reap(process)

        # The kernel can update its counters as the child exits, between samples.
        # Capture that evidence even if the child exited before the first sample.
        sample_cgroup()
        used = disk_bytes(root)
        free = shutil.disk_usage(root).free
        peak_disk = max(peak_disk, used)
        if kind is None or stats["oom_killed"]:
            kind, blocked = guard(used, free, None)

    return {
        **stats,
        "initial_study_bytes": initial,
        "final_study_bytes": used,
        "peak_study_bytes": peak_disk,
        "disk_free_bytes": free,
        "seconds": monotonic() - start,
        "blocked": blocked,
        "blocked_kind": kind,
    }
