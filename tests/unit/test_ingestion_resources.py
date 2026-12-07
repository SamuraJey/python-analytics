import os
import signal
import sys
from fcntl import LOCK_EX, LOCK_NB, flock

import pytest

from analyzer import ingestion_resources as resources


@pytest.fixture
def workspace(tmp_path, monkeypatch):
    root = tmp_path / "workspace"
    root.mkdir()
    cgroup = tmp_path / "cgroup"
    cgroup.mkdir()
    (cgroup / "memory.current").write_text("4096\n")
    (cgroup / "memory.max").write_text("1073741824\n")
    (cgroup / "memory.events").write_text("max 17\noom 9\noom_kill 7\n")
    monkeypatch.setattr(resources, "_cgroup_directory", lambda: cgroup)
    return root, cgroup


@pytest.fixture
def exit_before_first_sample(monkeypatch):
    spawn = resources.Popen

    def spawn_and_wait(*args, **kwargs):
        child = spawn(*args, **kwargs)
        os.waitid(os.P_PID, child.pid, os.WEXITED | os.WNOWAIT)
        return child

    monkeypatch.setattr(resources, "Popen", spawn_and_wait)


def _run(root, script, *args, **limits):
    options = {
        "disk_limit": 1 << 30,
        "memory_limit": 1 << 30,
        "disk_reserve": 0,
        "stopping": lambda: False,
    } | limits
    with (root / ".lock").open("wb") as lock:
        flock(lock, LOCK_EX | LOCK_NB)
        return resources.supervise_ingestion(
            root,
            [sys.executable, "-c", script, str(lock.fileno()), *map(str, args)],
            lock_fd=lock.fileno(),
            **options,
        )


@pytest.mark.parametrize("oom_kills", [0, 1])
def test_sigkill_needs_fresh_cgroup_evidence(
    workspace, exit_before_first_sample, oom_kills
):
    root, cgroup = workspace
    script = """\
import os, signal, sys
from pathlib import Path
kills = int(sys.argv[3])
Path(sys.argv[2]).write_text(f'max 19\\noom 10\\noom_kill {7 + kills}\\n')
os.kill(os.getpid(), signal.SIGKILL)
"""
    stats = _run(root, script, cgroup / "memory.events", oom_kills)
    assert stats["returncode"] == -signal.SIGKILL
    assert stats["oom_killed"] is bool(oom_kills)
    assert stats["blocked_kind"] == ("memory" if oom_kills else None)
    assert stats["cgroup_memory_events_delta"]["oom_kill"] == oom_kills


def test_final_disk_guard_and_child_workspace_lock(workspace, exit_before_first_sample):
    root, _ = workspace
    script = """\
import os, sys
from pathlib import Path
workspace = Path(sys.argv[2])
assert os.fstat(int(sys.argv[1])).st_ino == (workspace / '.lock').stat().st_ino
(workspace / 'output').write_bytes(os.urandom(262144))
"""
    stats = _run(root, script, root, disk_limit=64 << 10)
    assert stats["returncode"] == 0
    assert stats["blocked_kind"] == "disk"
    assert stats["peak_study_bytes"] == stats["final_study_bytes"] >= 256 << 10


def test_low_disk_reserve_prevents_launch(workspace):
    root, _ = workspace
    output = root / "output"
    stats = _run(
        root,
        "from pathlib import Path; import sys; Path(sys.argv[2]).touch()",
        output,
        disk_reserve=1 << 60,
    )
    assert stats["returncode"] is None
    assert stats["blocked_kind"] == "disk"
    assert not output.exists()


@pytest.mark.parametrize("dirty_bytes", [0, 512])
def test_cgroup_guard_excludes_clean_inactive_cache(workspace, dirty_bytes):
    root, cgroup = workspace
    (cgroup / "memory.current").write_text("1152\n")
    (cgroup / "memory.max").write_text("1024\n")
    (cgroup / "memory.stat").write_text(
        f"inactive_file 512\nfile_dirty {dirty_bytes}\n"
    )
    stats = _run(root, "pass")
    assert stats["blocked_kind"] == ("memory" if dirty_bytes else None)
    assert stats["returncode"] == (None if dirty_bytes else 0)
    assert stats["peak_cgroup_bytes"] == 1152
    assert stats["cgroup_memory_max_bytes"] == 1024
    assert not stats["oom_killed"]


def test_descendant_pss_can_stop_coordinator(workspace):
    root, _ = workspace
    script = """\
import os, signal
pid = os.fork()
if pid:
    os.waitpid(pid, 0)
else:
    payload = b'x' * (32 << 20)
    signal.alarm(5)
    signal.pause()
"""
    stats = _run(root, script, memory_limit=24 << 20)
    assert stats["blocked_kind"] == "memory"
    assert stats["peak_pss_bytes"] > 24 << 20
    assert stats["peak_rss_sum_bytes"] > 24 << 20
    assert not stats["oom_killed"]


def test_shutdown_gives_child_time_to_handle_sigterm(workspace):
    root, _ = workspace
    ready = root / "ready"
    stopped = root / "stopped"
    requested = False

    def sample(fields):
        nonlocal requested
        if ready.exists():
            assert fields["cgroup_bytes"] == 4096
            assert fields["rss_sum_bytes"] > 0
            requested = True

    script = """\
import signal, sys
from pathlib import Path
def stop(*_):
    Path(sys.argv[3]).write_text('stopped')
    raise SystemExit(0)
signal.signal(signal.SIGTERM, stop)
signal.alarm(5)
Path(sys.argv[2]).touch()
signal.pause()
"""
    stats = _run(
        root, script, ready, stopped, stopping=lambda: requested, on_sample=sample
    )
    assert stats["blocked_kind"] == "shutdown"
    assert stats["returncode"] == 0
    assert stopped.read_text() == "stopped"
