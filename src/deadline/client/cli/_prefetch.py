# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

"""Runs a slow iterator, such as API pagination, ahead of the code consuming it."""

from __future__ import annotations

import queue
import threading
from typing import Generator, Iterable, TypeVar

_T = TypeVar("_T")

_DONE = object()
_POLL_SECONDS = 0.1


class _Raised:
    def __init__(self, error: BaseException):
        self.error = error


def prefetch(iterable: Iterable[_T], depth: int = 2) -> Generator[_T, None, None]:
    """Iterates over ``iterable`` on a background thread, keeping up to ``depth`` items ready,
    so fetching the next item overlaps with the caller's work on the current one.

    Items arrive in order. An exception from ``iterable`` is raised where the caller would have
    received the item. If the caller stops early, the thread stops after its current item.
    """
    items: queue.Queue = queue.Queue(maxsize=depth)
    stop = threading.Event()

    def put(item: object) -> bool:
        while not stop.is_set():
            try:
                items.put(item, timeout=_POLL_SECONDS)
                return True
            except queue.Full:
                continue
        return False

    def produce() -> None:
        # Always leave a final item, so the consumer never waits on a thread that has stopped.
        end: object = _Raised(RuntimeError("The prefetch thread stopped before finishing."))
        try:
            for item in iterable:
                if not put(item):
                    return
            end = _DONE
        except Exception as e:
            end = _Raised(e)
        finally:
            put(end)

    thread = threading.Thread(target=produce, name="prefetch", daemon=True)
    thread.start()
    try:
        while True:
            try:
                # A timed wait keeps Ctrl-C responsive on platforms where a blocking wait isn't.
                item = items.get(timeout=_POLL_SECONDS)
            except queue.Empty:
                continue
            if item is _DONE:
                return
            if isinstance(item, _Raised):
                raise item.error
            yield item
    finally:
        stop.set()
