# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

from __future__ import annotations

import threading
import time

import pytest

from deadline.client.cli._prefetch import prefetch


def test_items_arrive_in_order():
    assert list(prefetch(iter(range(50)))) == list(range(50))


def test_an_error_is_raised_after_the_items_before_it():
    def pages():
        yield 1
        yield 2
        raise RuntimeError("page 3 failed")

    items = prefetch(pages())
    assert next(items) == 1
    assert next(items) == 2
    with pytest.raises(RuntimeError, match="page 3 failed"):
        next(items)


def test_fetching_the_next_item_overlaps_with_the_caller():
    fetch_started = threading.Event()

    def pages():
        yield "first"
        fetch_started.set()
        yield "second"

    items = prefetch(pages())
    assert next(items) == "first"
    # The second page is fetched while the caller still works on the first.
    assert fetch_started.wait(timeout=5)
    assert next(items) == "second"


def _prefetch_threads() -> list[threading.Thread]:
    return [t for t in threading.enumerate() if t.name == "prefetch"]


def test_stopping_early_stops_the_thread():
    def pages():
        yield from range(1000)

    items = prefetch(pages(), depth=2)
    assert next(items) == 0
    items.close()
    deadline = time.monotonic() + 5
    while _prefetch_threads() and time.monotonic() < deadline:
        time.sleep(0.05)
    assert _prefetch_threads() == []


def test_an_error_that_is_not_an_exception_does_not_hang_the_caller():
    def pages():
        yield 1
        raise SystemExit

    items = prefetch(pages())
    assert next(items) == 1
    with pytest.raises(RuntimeError, match="stopped before finishing"):
        next(items)
