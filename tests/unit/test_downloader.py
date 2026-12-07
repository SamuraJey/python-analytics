import errno
from datetime import UTC, datetime
from functools import partial
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, call, patch

import httpx

from analyzer.config import Config, Dataset, Download, Storage
from analyzer.dataset.discovery import discover
from analyzer.dataset.downloader import (
    DownloadError,
    _copy_chunks,
    _retry_after,
    download,
)
from analyzer.failures import FailureKind, ShardFailure
from analyzer.models import Shard
from analyzer.pipeline.metrics import RunStats
from analyzer.pipeline.scheduler import Prefetch
from analyzer.storage.state import State


class DownloaderTests(TestCase):
    def test_rejects_oversized_chunk_before_writing_it(self):
        output = BytesIO()
        with self.assertRaisesRegex(DownloadError, "exceeds") as error:
            _copy_chunks(iter((b"ab", b"cdef")), output, 4)
        self.assertEqual(error.exception.kind, FailureKind.INTEGRITY)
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
            with self.assertRaisesRegex(
                DownloadError, "changed after discovery"
            ) as error:
                download(config, original, target, retry)
            self.assertEqual(error.exception.kind, FailureKind.SOURCE_CHANGED)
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

    def test_rate_limit_leaves_automatic_retry_to_scheduler_but_manual_retries(self):
        config = Config(download=Download(max_retries=2))
        shard = Shard("test", "source.parquet", "Python", 12, "original")
        for automatic, requests in ((True, 1), (False, 3)):
            with self.subTest(automatic=automatic), TemporaryDirectory() as directory:
                target = Path(directory) / "target.parquet"
                handler = Mock(
                    side_effect=lambda _: httpx.Response(
                        429, headers={"Retry-After": "120"}
                    )
                )
                transport = httpx.MockTransport(handler)
                retry = Mock()
                with (
                    patch(
                        "analyzer.dataset.downloader.httpx.Client",
                        side_effect=partial(httpx.Client, transport=transport),
                    ),
                    patch("analyzer.dataset.downloader.time.sleep") as sleep,
                    self.assertRaises(ShardFailure) as error,
                ):
                    if automatic:
                        download(config, shard, target, retry, automatic=True)
                    else:
                        download(config, shard, target, retry)
                self.assertIsInstance(error.exception, DownloadError)
                self.assertEqual(error.exception.kind, FailureKind.RATE_LIMITED)
                self.assertEqual(error.exception.retry_after, 120)
                self.assertEqual(handler.call_count, requests)
                self.assertEqual(retry.call_count, requests - 1)
                self.assertEqual(sleep.call_args_list, [call(120)] * (requests - 1))
                self.assertEqual(list(target.parent.iterdir()), [])

    def test_automatic_metadata_fallback_propagates_first_temporary_failure(self):
        config = Config()
        shard = Shard("test", "source.parquet", "Python", 12, "original")
        methods = []

        def handler(request):
            methods.append(request.method)
            if request.method == "GET":
                return httpx.Response(200, stream=httpx.ByteStream(b""))
            return httpx.Response(503)

        client = httpx.Client(transport=httpx.MockTransport(handler))
        with TemporaryDirectory() as directory:
            target = Path(directory) / "target.parquet"
            with (
                patch("analyzer.dataset.downloader.httpx.Client", return_value=client),
                patch(
                    "analyzer.dataset.downloader.get_bucket_paths_info",
                    side_effect=AssertionError("automatic download used SDK backoff"),
                ),
                self.assertRaises(DownloadError) as error,
            ):
                download(config, shard, target, Mock(), automatic=True)
            self.assertEqual(error.exception.kind, FailureKind.HTTP_TEMPORARY)
            self.assertEqual(methods, ["GET", "POST"])
            self.assertEqual(list(target.parent.iterdir()), [])

    def test_automatic_metadata_fallback_rejects_version_change_during_transfer(self):
        config = Config()
        shard = Shard("test", "source.parquet", "Python", 4, "original")
        versions = iter(("original", "replacement"))

        def handler(request):
            if request.method == "GET":
                return httpx.Response(200, stream=httpx.ByteStream(b"data"))
            return httpx.Response(
                200,
                json=[
                    {
                        "type": "file",
                        "path": shard.remote_path,
                        "size": shard.size_bytes,
                        "xetHash": next(versions),
                    }
                ],
            )

        client = httpx.Client(transport=httpx.MockTransport(handler))
        with TemporaryDirectory() as directory:
            target = Path(directory) / "target.parquet"
            with (
                patch("analyzer.dataset.downloader.httpx.Client", return_value=client),
                self.assertRaises(DownloadError) as error,
            ):
                download(config, shard, target, Mock(), automatic=True)
            self.assertEqual(error.exception.kind, FailureKind.SOURCE_CHANGED)
            self.assertEqual(list(target.parent.iterdir()), [])

    def test_automatic_prefetch_counts_attempt_only_after_cache_reservation(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            config = Config(
                dataset=Dataset(local_dir=root, languages=["Python"]),
                storage=Storage(
                    state_db=root / "state.sqlite",
                    cache_dir=root / "cache",
                    min_free_bytes=1,
                ),
            )
            source = root / "contents" / "language=Python" / "source.parquet"
            source.parent.mkdir(parents=True)
            source.write_bytes(b"x")
            with (
                State(config) as state,
                patch(
                    "analyzer.pipeline.buffer.disk_usage",
                    return_value=SimpleNamespace(free=0),
                ) as disk_usage,
            ):
                state.register(discover(config), ["Python"])
                rows = state.status()
                prefetch = Prefetch(
                    config, state, RunStats(), rows, rows, None, automatic=True
                )
                try:
                    prefetch.fill()
                    self.assertEqual(state.status()[0]["automatic_attempts"], 0)
                    disk_usage.return_value.free = 2
                    prefetch.fill()
                    self.assertEqual(prefetch.queued, 1)
                    job = prefetch.take(lambda: None)
                    assert job is not None
                    with self.assertRaises(DownloadError) as error:
                        prefetch.ready(job)
                    self.assertEqual(error.exception.kind, FailureKind.INTEGRITY)
                    self.assertEqual(state.status()[0]["automatic_attempts"], 1)
                finally:
                    prefetch.close()
