from __future__ import annotations

import faulthandler
import multiprocessing as mp
import signal
from concurrent.futures import ProcessPoolExecutor
from concurrent.futures.process import BrokenProcessPool
from time import monotonic_ns
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from concurrent.futures import Future


ParseResult = tuple[str, str | None, list[dict], list[dict]]


class ParserDeadline(BrokenProcessPool):
    def __init__(self, expired: list[tuple[int, int]]) -> None:
        self.expired = expired
        super().__init__("A parser did not return after its deadline")


class _ParseTimeout(BaseException):
    """Not caught by a parser's ordinary exception handling."""


def _raise_timeout(_signum, _frame) -> None:
    raise _ParseTimeout


def _initialize_worker(deadlines, next_slot) -> None:
    from analyzer.parsers import parse_source

    global _deadline_slots, _slot, _parse_source
    _parse_source = parse_source
    _deadline_slots = deadlines
    with next_slot.get_lock():
        _slot = next_slot.value
        next_slot.value += 1
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    signal.signal(signal.SIGALRM, _raise_timeout)
    faulthandler.enable()


def _parse_batch(
    language: str, sources: list[str | None], timeout: float, job: int, offset: int
) -> list[ParseResult | None]:
    results = []
    timeout_ns = int(timeout * 1_000_000_000)
    slot = 3 * _slot
    for index, source in enumerate(sources, offset):
        if source is None:
            results.append(None)
            continue
        _deadline_slots[slot + 1] = job
        _deadline_slots[slot + 2] = index
        _deadline_slots[slot] = monotonic_ns() + timeout_ns
        try:
            try:
                signal.setitimer(signal.ITIMER_REAL, timeout)
                result = _parse_source(language, source)
            finally:
                signal.setitimer(signal.ITIMER_REAL, 0)
        except _ParseTimeout:
            result = ("timeout", None, [], [])
        except Exception:  # noqa: BLE001 — untrusted source must not cross IPC via exceptions
            # Never ship exception arguments, traceback frames, or raw inputs.
            result = ("error", None, [], [])
        finally:
            _deadline_slots[slot] = 0
        results.append(result)
    return results


class ParserPool:
    def __init__(self, workers: int, timeout: float) -> None:
        self._context = mp.get_context("spawn")
        self._workers = workers
        self._timeout = timeout
        self._start()

    def _start(self) -> None:
        context = self._context
        # Deadline, job sequence, and row index. One worker owns each slot.
        self._deadlines = context.RawArray("q", 3 * self._workers)
        self._executor = ProcessPoolExecutor(
            max_workers=self._workers,
            mp_context=context,
            initializer=_initialize_worker,
            initargs=(self._deadlines, context.Value("i", 0)),
        )

    def restart(self) -> None:
        self.close(abort=True)
        self._start()

    def has_started(self, job: int | None = None) -> bool:
        return any(
            value > 0 if job is None else value == job
            for value in self._deadlines[1::3]
        )

    @property
    def active_workers(self) -> int:
        return sum(deadline != 0 for deadline in self._deadlines[::3])

    def check_deadlines(self) -> None:
        # Python can only dispatch the signal handler after native code yields.
        # The parent checks independently and tears down a genuinely stuck pool.
        cutoff = monotonic_ns() - 1_000_000_000
        expired = []
        for slot in range(0, len(self._deadlines), 3):
            deadline = self._deadlines[slot]
            if 0 < deadline < cutoff:
                pair = (self._deadlines[slot + 1], self._deadlines[slot + 2])
                if self._deadlines[slot] == deadline:
                    expired.append(pair)
        if expired:
            raise ParserDeadline(expired)

    def submit(
        self, language: str, sources: list[str | None], job: int, offset: int = 0
    ) -> Future[list[ParseResult | None]]:
        return self._executor.submit(
            _parse_batch, language, sources, self._timeout, job, offset
        )

    def close(self, *, abort: bool) -> None:
        if abort:
            self._executor.kill_workers()
        else:
            self._executor.shutdown()
