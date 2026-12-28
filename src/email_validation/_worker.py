"""A daemon thread that runs a synchronous transport's blocking calls, so the caller waits at most a bound for each."""

from __future__ import annotations

import contextvars
import queue
import threading
from collections.abc import Callable
from typing import Any, TypeVar

T = TypeVar("T")


class Stalled(Exception):
    """The worker's call did not finish within the timeout."""


def _close_quietly(value: object) -> None:
    close = getattr(value, "close", None)
    if callable(close):
        try:
            close()
        except Exception:
            pass


class _Job:
    """One call and its answer."""

    __slots__ = ("run", "box", "given_up")

    def __init__(self, run: Callable[[], Any]) -> None:
        self.run = run
        self.box: queue.SimpleQueue[tuple[bool, Any]] = queue.SimpleQueue()
        self.given_up = False

    def release(self) -> None:
        """Closes the answer, if it is there and nobody took it."""
        try:
            ok, value = self.box.get_nowait()
        except queue.Empty:
            return
        if ok:
            _close_quietly(value)


class Worker:
    """Runs blocking calls one at a time on a daemon thread; ``call`` waits at most ``timeout`` for each.

    A caller that stops waiting ends the worker: the thread finishes that call, releases what it returned (``close()``)
    and exits. The caller sets ``given_up`` and then looks into the box, the thread fills the box and then looks at
    ``given_up``: so one of them releases an answer nobody waits for. No lock is held on the caller's side."""

    def __init__(self) -> None:
        self._jobs: queue.SimpleQueue[_Job | None] = queue.SimpleQueue()
        self._free = True
        threading.Thread(target=self._run, name="email-validation-worker", daemon=True).start()

    @property
    def free(self) -> bool:
        """Ready for the next call."""
        return self._free

    def _run(self) -> None:
        while True:
            job = self._jobs.get()
            if job is None:
                return
            try:
                answer = True, job.run()
            except BaseException as exc:  # handed to the caller's thread
                answer = False, exc
            job.box.put(answer)
            del answer
            if job.given_up:
                job.release()
                return
            del job

    def call(self, fn: Callable[[], T], timeout: float) -> T:
        if not self._free:
            raise Stalled()
        context = contextvars.copy_context()  # the caller's context (e.g. tracing) also holds on the worker thread
        job = _Job(lambda: context.run(fn))
        ok, value = False, None
        self._free = False
        try:
            self._jobs.put(job)
            try:
                ok, value = job.box.get(timeout=max(0.0, timeout))
            except queue.Empty:
                try:  # handed over as the timeout ended: a finished answer is never thrown away
                    ok, value = job.box.get_nowait()
                except queue.Empty:
                    raise Stalled() from None
            self._free = True
        finally:
            if not self._free:
                job.given_up = True
                self._jobs.put(None)
                job.release()
                if ok:
                    _close_quietly(value)
        if ok:
            return value  # type: ignore[no-any-return]
        raise value

    def stop(self) -> None:
        self._jobs.put(None)
