import errno
import json
import os
import re
from collections.abc import Callable
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory

from analyzer.analytics.queries import REPORT_NAMES
from analyzer.storage.state import ensure_directory, sync_directory

AGGREGATION_VERSION = "repository-reports-v2"


def report_directory(analytics_dir: Path) -> Path:
    """Pin one published generation; never consult the mutable pointer again."""
    generation_id = (analytics_dir / "CURRENT").read_text(encoding="ascii").strip()
    if not re.fullmatch(r"[0-9a-f]{64}", generation_id):
        raise ValueError(f"Invalid report generation in {analytics_dir / 'CURRENT'}")
    directory = analytics_dir / "generations" / generation_id
    if not (directory / "metadata.json").is_file():
        raise ValueError(f"Incomplete published report generation: {directory}")
    return directory


def diagnostic_directory(analytics_dir: Path, pinned_report_dir: Path) -> Path:
    return analytics_dir / "diagnostics" / pinned_report_dir.name


def _sync_file(path: Path) -> None:
    with path.open("rb") as stream:
        os.fsync(stream.fileno())


def _publish_current(analytics_dir: Path, generation_id: str) -> None:
    pointer = analytics_dir / "CURRENT"
    try:
        current = pointer.read_bytes()
    except FileNotFoundError:
        current = b""
    payload = f"{generation_id}\n".encode("ascii")
    if current != payload:
        with NamedTemporaryFile(
            prefix=".current-", dir=analytics_dir, delete=False
        ) as stream:
            temporary = Path(stream.name)
            try:
                stream.write(payload)
                stream.flush()
                os.fsync(stream.fileno())
                temporary.replace(pointer)
            finally:
                temporary.unlink(missing_ok=True)
    sync_directory(analytics_dir)


def publish_generation(
    analytics_dir: Path, metadata: dict, build_reports: Callable[[Path], None]
) -> Path:
    """Commit a complete, content-addressed report generation before switching CURRENT."""
    metadata = {**metadata, "reports": list(REPORT_NAMES)}
    identity = json.dumps(metadata, sort_keys=True, separators=(",", ":"))
    generation_id = sha256(identity.encode()).hexdigest()
    generations = analytics_dir / "generations"
    ensure_directory(generations)
    result = generations / generation_id
    if not result.is_dir():
        with TemporaryDirectory(prefix=".generation-", dir=generations) as temporary:
            staging = Path(temporary)
            build_reports(staging)
            (staging / "metadata.json").write_text(
                json.dumps({**metadata, "generation_id": generation_id}, indent=2)
                + "\n",
                encoding="utf-8",
            )
            for name in REPORT_NAMES:
                _sync_file(staging / f"{name}.parquet")
            _sync_file(staging / "metadata.json")
            sync_directory(staging)
            try:
                staging.rename(result)
            except OSError as exc:
                # Another publisher of this exact generation won the rename.
                if (
                    exc.errno not in (errno.EEXIST, errno.ENOTEMPTY)
                    or not result.is_dir()
                ):
                    raise
    sync_directory(generations)
    _publish_current(analytics_dir, generation_id)
    return result
