import errno
from datetime import UTC, datetime
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

from analyzer.config import Config, Dataset
from analyzer.dataset.discovery import discover
from analyzer.dataset.downloader import (
    DownloadError,
    _copy_chunks,
    _retry_after,
    download,
)
from analyzer.models import Shard


class DownloaderTests(TestCase):
    def test_rejects_oversized_chunk_before_writing_it(self):
        output = BytesIO()
        with self.assertRaisesRegex(DownloadError, "exceeds"):
            _copy_chunks(iter((b"ab", b"cdef")), output, 4)
        self.assertEqual(output.getvalue(), b"ab")

    def test_retry_after_supports_seconds_and_http_dates(self):
        now = datetime(2026, 12, 6, 12, tzinfo=UTC)
        for header, delay in (
            (" 120 ", 120),
            ("Sun, 06 Dec 2026 12:01:30 GMT", 90),
            ("Sun, 06 Dec 2026 11:59:00 GMT", 0),
            ("unknown", 0),
        ):
            with self.subTest(header=header):
                self.assertEqual(_retry_after(header, now), delay)

    def test_same_size_local_replacement_changes_version_but_not_identity(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "contents" / "language=Python" / "nested" / "part.parquet"
            source.parent.mkdir(parents=True)
            source.write_bytes(b"abc")
            config = Config(dataset=Dataset(local_dir=root, languages=["Python"]))
            (original,) = discover(config)
            replacement = root / "replacement"
            replacement.write_bytes(b"def")
            replacement.replace(source)
            (current,) = discover(config)
            self.assertEqual(current.shard_id, original.shard_id)
            self.assertNotEqual(current.source_version, original.source_version)
            retry = Mock()
            target = root / "target.parquet"
            with self.assertRaisesRegex(DownloadError, "changed after discovery"):
                download(config, original, target, retry)
            self.assertFalse(target.exists())
            self.assertFalse(target.with_suffix(".parquet.part").exists())
            retry.assert_not_called()

    def test_versionless_remote_shard_is_neither_discovered_nor_downloaded(self):
        path = "contents/language=Python/source.parquet"
        config = Config(dataset=Dataset(languages=["Python"]))
        listing = [
            SimpleNamespace(type="file", path=path, size=12, xet_hash=" "),
        ]
        with (
            patch("analyzer.dataset.discovery.list_bucket_tree", return_value=listing),
            self.assertRaisesRegex(
                RuntimeError, "source.parquet has no source version"
            ),
        ):
            discover(config)
        with TemporaryDirectory() as directory:
            target = Path(directory) / "target.parquet"
            shard = Shard("test", path, "Python", 12, None)
            with (
                patch("analyzer.dataset.downloader._copy_remote") as transfer,
                self.assertRaisesRegex(
                    DownloadError, "source.parquet has no source version"
                ),
            ):
                download(config, shard, target, Mock())
            transfer.assert_not_called()
            self.assertEqual(list(target.parent.iterdir()), [])

    def test_enospc_keeps_errno_cleans_partial_and_is_not_retried(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            target = root / "target.parquet"
            config = Config(dataset=Dataset(local_dir=root))
            shard = Shard("test", "source.parquet", "Python", 5, None)
            retry = Mock()

            def full_disk(source, shard, output):
                output.write(b"ab")
                raise OSError(errno.ENOSPC, "no space")

            with (
                patch("analyzer.dataset.downloader._copy_local", full_disk),
                self.assertRaises(OSError) as error,
            ):
                download(config, shard, target, retry)
            self.assertEqual(error.exception.errno, errno.ENOSPC)
            self.assertFalse(target.exists())
            self.assertFalse(target.with_suffix(".parquet.part").exists())
            retry.assert_not_called()
