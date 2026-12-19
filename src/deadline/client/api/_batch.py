# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

"""Sends single-item Deadline Cloud requests through the batch APIs. See
[deadline_batch][deadline.client.api.deadline_batch]."""

from __future__ import annotations

import copy
import time
from collections import Counter
from dataclasses import dataclass
from typing import Any, Hashable, Iterator, Mapping, Optional, TypeVar

from botocore.exceptions import BotoCoreError, ClientError
from botocore.model import ServiceModel
from botocore.validate import ParamValidationDecorator, validate_parameters
from typing_extensions import Self

_MAX_BATCH_SIZE = 100
_TRANSIENT_CODES = frozenset({"InternalServerErrorException", "ThrottlingException"})
_MAX_LISTED_ERRORS = 10

MISSING_FROM_RESPONSE = "MissingFromResponse"
"""Error code for an item that is in neither the items nor the errors of a batch response."""


def _backoff_seconds(attempt: int) -> float:
    return 0.5 * (2**attempt)


def _sleep(seconds: float) -> None:
    time.sleep(seconds)


@dataclass(frozen=True)
class _Operation:
    api_name: str
    method: str
    request_field: str
    id_fields: tuple[str, ...]
    # Name of the item list in the response. Updates return only errors.
    items_field: Optional[str] = None
    # Identifier fields a batch item has that the single-item Get* response doesn't.
    strip_fields: tuple[str, ...] = ()

    @property
    def is_update(self) -> bool:
        return self.items_field is None


_GET_JOB = _Operation(
    "BatchGetJob",
    "batch_get_job",
    "identifiers",
    ("farmId", "queueId", "jobId"),
    items_field="jobs",
    strip_fields=("farmId", "queueId"),
)
_GET_STEP = _Operation(
    "BatchGetStep",
    "batch_get_step",
    "identifiers",
    ("farmId", "queueId", "jobId", "stepId"),
    items_field="steps",
    strip_fields=("farmId", "queueId", "jobId"),
)
_GET_TASK = _Operation(
    "BatchGetTask",
    "batch_get_task",
    "identifiers",
    ("farmId", "queueId", "jobId", "stepId", "taskId"),
    items_field="tasks",
    strip_fields=("farmId", "queueId", "jobId", "stepId"),
)
_GET_SESSION = _Operation(
    "BatchGetSession",
    "batch_get_session",
    "identifiers",
    ("farmId", "queueId", "jobId", "sessionId"),
    items_field="sessions",
    strip_fields=("farmId", "queueId", "jobId"),
)
_GET_SESSION_ACTION = _Operation(
    "BatchGetSessionAction",
    "batch_get_session_action",
    "identifiers",
    ("farmId", "queueId", "jobId", "sessionActionId"),
    items_field="sessionActions",
    strip_fields=("farmId", "queueId", "jobId"),
)
_GET_WORKER = _Operation(
    "BatchGetWorker",
    "batch_get_worker",
    "identifiers",
    ("farmId", "fleetId", "workerId"),
    items_field="workers",
)
_UPDATE_JOB = _Operation(
    "BatchUpdateJob",
    "batch_update_job",
    "jobs",
    ("farmId", "queueId", "jobId"),
)
_UPDATE_TASK = _Operation(
    "BatchUpdateTask",
    "batch_update_task",
    "tasks",
    ("farmId", "queueId", "jobId", "stepId", "taskId"),
)


class BatchCancelledError(Exception):
    """The request didn't complete, because its ``deadline_batch`` block raised.

    A request that was in flight when the block was interrupted, for example by Ctrl-C, may
    have been applied."""


class BatchErrors(Exception):
    """Updates that failed and whose futures were never checked."""

    def __init__(self, failures: list[tuple[BatchFuture, BaseException]]):
        self.failures = failures
        lines = [f"{len(failures)} batched update(s) failed:"]
        lines.extend(f"  {future}: {error}" for future, error in failures[:_MAX_LISTED_ERRORS])
        if len(failures) > _MAX_LISTED_ERRORS:
            lines.append(f"  ... and {len(failures) - _MAX_LISTED_ERRORS} more.")
        super().__init__("\n".join(lines))


class BatchFuture:
    """The pending result of one request queued on a ``DeadlineBatch``."""

    __slots__ = (
        "_batch",
        "_call_failed",
        "_checked",
        "_done",
        "_error",
        "_key",
        "_operation",
        "_request",
        "_value",
    )

    def __init__(self, batch: DeadlineBatch, operation: _Operation, request: dict[str, Any]):
        self._batch = batch
        self._operation = operation
        self._request = request
        self._key = tuple(request[field] for field in operation.id_fields)
        self._done = False
        self._value: Any = None
        self._error: Optional[BaseException] = None
        self._checked = False
        self._call_failed = False

    def __repr__(self) -> str:
        ids = ", ".join(f"{field}={self._request[field]}" for field in self._operation.id_fields)
        return f"{self._operation.api_name}({ids})"

    def done(self) -> bool:
        return self._done

    @property
    def call_failed(self) -> bool:
        """Whether the error is from a batch call that failed as a whole, so it isn't specific
        to this item. For example, a missing permission or a throttle that outlasted botocore's
        retries."""
        return self._call_failed

    def result(self) -> Any:
        """Returns the item, or raises the error for this request. Sends pending requests first."""
        error = self.exception()
        if error is not None:
            raise error
        return self._value

    def exception(self) -> Optional[BaseException]:
        """Returns the error for this request, or ``None``. Sends pending requests first."""
        self._checked = True
        if not self._done:
            self._batch._send_all()
        return self._error

    def _finish(self, value: Any = None, error: Optional[BaseException] = None) -> None:
        self._done = True
        self._value = value
        self._error = error


_K = TypeVar("_K", bound=Hashable)


def gather_batch_results(
    futures: Mapping[_K, BatchFuture],
) -> tuple[dict[_K, Any], dict[_K, BaseException]]:
    """Resolves ``futures`` and splits them into ``(results, errors)`` with the same keys."""
    results: dict[_K, Any] = {}
    errors: dict[_K, BaseException] = {}
    for key, future in futures.items():
        error = future.exception()
        if error is None:
            results[key] = future._value
        else:
            errors[key] = error
    return results, errors


def error_code(error: BaseException) -> str:
    """The error code of a ``ClientError``, or the class name of any other error."""
    if isinstance(error, ClientError):
        return error.response.get("Error", {}).get("Code", "")
    return type(error).__name__


def error_message(error: BaseException) -> str:
    """The error message of a ``ClientError``, or ``str(error)`` for any other error."""
    if isinstance(error, ClientError):
        return error.response.get("Error", {}).get("Message", "")
    return str(error)


def _copy_error(error: BaseException) -> BaseException:
    """A copy of ``error`` of the same class, so futures that share a call failure don't share
    one instance."""
    try:
        if isinstance(error, ClientError):
            # copy.copy would give a plain ClientError, because ClientError.__reduce__ names the
            # base class rather than the modeled subclass.
            copied: BaseException = type(error)(error.response, error.operation_name)
        else:
            copied = copy.copy(error)
    except Exception:
        return error
    return copied.with_traceback(error.__traceback__)


def _chunks(items: list, size: int) -> Iterator[list]:
    for i in range(0, len(items), size):
        yield items[i : i + size]


class DeadlineBatch:
    """Queues Deadline Cloud requests and sends them through the batch APIs.

    Create one with [deadline_batch][deadline.client.api.deadline_batch], which describes the
    contract. Constructing this class directly isn't supported.
    """

    def __init__(
        self,
        deadline: Any,
        *,
        farm_id: str,
        queue_id: Optional[str] = None,
        max_attempts: int = 3,
    ):
        self._deadline = deadline
        self._farm_id = farm_id
        self._queue_id = queue_id
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least 1.")
        self._max_attempts = max_attempts
        self._pending: dict[_Operation, dict[tuple, BatchFuture]] = {}
        self._updates: list[BatchFuture] = []
        self._calls: Counter[str] = Counter()
        self._state = "new"

    @property
    def calls(self) -> dict[str, int]:
        """Number of calls made to each batch API, for example ``{"BatchGetJob": 16}``."""
        return dict(self._calls)

    def __enter__(self) -> Self:
        if self._state != "new":
            raise RuntimeError("A deadline_batch context can only be entered once.")
        self._state = "open"
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self._state = "closed"
        if exc_type is not None:
            self._cancel_pending()
            return
        try:
            self._send_all()
        except BaseException:
            self._cancel_pending()
            raise
        unchecked_failures = [
            (future, future._error)
            for future in self._updates
            if not future._checked and future._error is not None
        ]
        self._updates = []
        if unchecked_failures:
            raise BatchErrors(unchecked_failures)  # type: ignore[arg-type]

    # Reads

    def get_job(self, job_id: str) -> BatchFuture:
        return self._queue(_GET_JOB, {**self._queue_ids(), "jobId": job_id})

    def get_step(self, job_id: str, step_id: str) -> BatchFuture:
        return self._queue(_GET_STEP, {**self._queue_ids(), "jobId": job_id, "stepId": step_id})

    def get_task(self, job_id: str, step_id: str, task_id: str) -> BatchFuture:
        return self._queue(
            _GET_TASK,
            {**self._queue_ids(), "jobId": job_id, "stepId": step_id, "taskId": task_id},
        )

    def get_session(self, job_id: str, session_id: str) -> BatchFuture:
        return self._queue(
            _GET_SESSION, {**self._queue_ids(), "jobId": job_id, "sessionId": session_id}
        )

    def get_session_action(self, job_id: str, session_action_id: str) -> BatchFuture:
        return self._queue(
            _GET_SESSION_ACTION,
            {**self._queue_ids(), "jobId": job_id, "sessionActionId": session_action_id},
        )

    def get_worker(self, fleet_id: str, worker_id: str) -> BatchFuture:
        return self._queue(
            _GET_WORKER, {"farmId": self._farm_id, "fleetId": fleet_id, "workerId": worker_id}
        )

    # Updates. Fields use the API's names, for example ``targetRunStatus="PENDING"``, and can't
    # include id fields.

    def update_job(self, job_id: str, **fields: Any) -> BatchFuture:
        _check_no_id_fields(_UPDATE_JOB, fields)
        return self._queue(_UPDATE_JOB, {**self._queue_ids(), "jobId": job_id, **fields})

    def update_task(self, job_id: str, step_id: str, task_id: str, **fields: Any) -> BatchFuture:
        _check_no_id_fields(_UPDATE_TASK, fields)
        return self._queue(
            _UPDATE_TASK,
            {
                **self._queue_ids(),
                "jobId": job_id,
                "stepId": step_id,
                "taskId": task_id,
                **fields,
            },
        )

    def _queue_ids(self) -> dict[str, str]:
        if self._queue_id is None:
            raise ValueError("This request needs a queue_id on the deadline_batch.")
        return {"farmId": self._farm_id, "queueId": self._queue_id}

    def _queue(self, operation: _Operation, request: dict[str, Any]) -> BatchFuture:
        if self._state != "open":
            raise RuntimeError("Requests can only be queued inside the deadline_batch block.")
        self._validate(operation, request)
        future = BatchFuture(self, operation, request)
        pending = self._pending.setdefault(operation, {})
        existing = pending.get(future._key)
        if existing is not None:
            if operation.is_update:
                raise ValueError(
                    f"{future} already has an unsent update. Resolve it with result() before"
                    " queueing another."
                )
            return existing
        pending[future._key] = future
        if operation.is_update:
            self._updates.append(future)
        if len(pending) >= _MAX_BATCH_SIZE:
            self._send(operation)
        return future

    def _validate(self, operation: _Operation, request: dict[str, Any]) -> None:
        """Raises botocore's ``ParamValidationError`` for a bad request, as the single-item call
        would, so it doesn't fail every other request in its batch call."""
        # botocore wraps the serializer in ParamValidationDecorator only when the client's
        # parameter_validation setting is on, and doesn't record the setting anywhere else.
        if not isinstance(getattr(self._deadline, "_serializer", None), ParamValidationDecorator):
            return
        service_model = getattr(getattr(self._deadline, "meta", None), "service_model", None)
        if not isinstance(service_model, ServiceModel):
            return
        input_shape = service_model.operation_model(operation.api_name).input_shape
        validate_parameters({operation.request_field: [request]}, input_shape)

    def _send_all(self) -> None:
        for operation in list(self._pending):
            self._send(operation)

    def _send(self, operation: _Operation) -> None:
        futures = list(self._pending.pop(operation, {}).values())
        if not futures:
            return
        try:
            self._send_with_retries(operation, futures)
        except BaseException:
            for future in futures:
                if not future._done:
                    future._finish(
                        error=BatchCancelledError(
                            f"{future} was interrupted and may have been applied."
                        )
                    )
            raise

    def _send_with_retries(self, operation: _Operation, futures: list[BatchFuture]) -> None:
        remaining = futures
        for attempt in range(self._max_attempts):
            retries: list[tuple[BatchFuture, dict]] = []
            for chunk in _chunks(remaining, _MAX_BATCH_SIZE):
                retries.extend(self._call(operation, chunk))
            if not retries:
                return
            if attempt + 1 < self._max_attempts:
                _sleep(_backoff_seconds(attempt))
                remaining = [future for future, _ in retries]
        for future, error in retries:
            future._finish(error=self._client_error(operation, error, future))

    def _call(
        self, operation: _Operation, chunk: list[BatchFuture]
    ) -> list[tuple[BatchFuture, dict]]:
        """Makes one batch call and finishes its futures. Returns the transient failures."""
        self._calls[operation.api_name] += 1
        by_key = {future._key: future for future in chunk}
        try:
            response = getattr(self._deadline, operation.method)(
                **{operation.request_field: [future._request for future in chunk]}
            )
        except (ClientError, BotoCoreError) as e:
            for future in chunk:
                future._finish(error=_copy_error(e))
                future._call_failed = True
            return []

        for item in response.get(operation.items_field, []) if operation.items_field else []:
            item_future = by_key.pop(tuple(item.get(field) for field in operation.id_fields), None)
            if item_future is not None:
                value = {k: v for k, v in item.items() if k not in operation.strip_fields}
                item_future._finish(value=value)

        transient: list[tuple[BatchFuture, dict]] = []
        for error in response.get("errors", []):
            error_future = by_key.pop(
                tuple(error.get(field) for field in operation.id_fields), None
            )
            if error_future is None:
                continue
            if error.get("code") in _TRANSIENT_CODES:
                transient.append((error_future, error))
            else:
                error_future._finish(error=self._client_error(operation, error, error_future))

        for future in by_key.values():
            if operation.is_update:
                future._finish(value=None)
            else:
                future._finish(
                    error=self._client_error(
                        operation,
                        {
                            "code": MISSING_FROM_RESPONSE,
                            "message": f"{future} is not in the response",
                        },
                        future,
                    )
                )
        return transient

    def _client_error(self, operation: _Operation, error: dict, future: BatchFuture) -> ClientError:
        code = error.get("code", "")
        message = error.get("message") or str(future)
        error_class = self._deadline.exceptions.from_code(code)
        if not (isinstance(error_class, type) and issubclass(error_class, ClientError)):
            error_class = ClientError
        return error_class({"Error": {"Code": code, "Message": message}}, operation.api_name)

    def _cancel_pending(self) -> None:
        for futures in self._pending.values():
            for future in futures.values():
                future._finish(error=BatchCancelledError(f"{future} was not sent."))
        self._pending = {}
        self._updates = []


def _check_no_id_fields(operation: _Operation, fields: Mapping[str, Any]) -> None:
    ids = sorted(set(fields) & set(operation.id_fields))
    if ids:
        raise ValueError(
            f"{', '.join(ids)} can't be passed as fields. Requests use the ids of the"
            " deadline_batch and the method's arguments."
        )


def deadline_batch(
    deadline: Any,
    *,
    farm_id: str,
    queue_id: Optional[str] = None,
    max_attempts: int = 3,
) -> DeadlineBatch:
    """Returns a context that queues single-item Deadline Cloud requests and sends them through
    the batch APIs, such as [deadline:BatchGetJob] and [deadline:BatchUpdateTask], up to 100
    per call.

    ```python
    from deadline.client import api

    deadline = api.get_boto3_client("deadline")
    with api.deadline_batch(deadline, farm_id=farm_id, queue_id=queue_id) as batch:
        jobs = {job_id: batch.get_job(job_id) for job_id in job_ids}
        for job_id, step_id, task_id in failed_tasks:
            batch.update_task(job_id, step_id, task_id, targetRunStatus="PENDING")
    for job_id, job in jobs.items():
        print(job.result()["name"])
    ```

    Each request returns a [BatchFuture][deadline.client.api.BatchFuture]. Its `result()`
    matches the single-item API: the item in the Get* response shape, `None` for an update, or
    a `ClientError` of the same modeled exception class and error code the single-item call
    raises. Its `operation_name` is the batch API's, for example `BatchGetJob`. An item that is
    in neither the items nor the errors of a response raises a `ClientError` with the code
    [MISSING_FROM_RESPONSE][deadline.client.api.MISSING_FROM_RESPONSE]. Use
    [error_code][deadline.client.api.error_code] and
    [error_message][deadline.client.api.error_message] to read an error.

    Update fields use the API's names, for example `targetRunStatus="PENDING"`. Each request is
    validated against the API model when it's queued, so a bad request raises botocore's
    `ParamValidationError` from the `get_*` or `update_*` call. Passing an id field such as
    `farmId` as a field raises `ValueError`.

    An operation takes effect at some point between when it is queued and when its `result()`
    returns. To order two operations, resolve the first before queueing the second.

    Requests are sent:

    * when 100 are pending for one operation,
    * when `result()` or `exception()` is called on an unsent future, which sends every
      pending request,
    * when the `with` block exits normally.

    So queueing the 100th request of an operation can block on a call and its retries, and
    calling `result()` inside the block sends what is pending. Queue every request before
    resolving any of them:

    ```python
    # One call per job:
    with api.deadline_batch(deadline, farm_id=farm_id, queue_id=queue_id) as batch:
        names = [batch.get_job(job_id).result()["name"] for job_id in job_ids]

    # One call per 100 jobs:
    with api.deadline_batch(deadline, farm_id=farm_id, queue_id=queue_id) as batch:
        futures = [batch.get_job(job_id) for job_id in job_ids]
    names = [future.result()["name"] for future in futures]
    ```

    Queueing two updates to the same item while the first is unsent raises `ValueError`.
    Queueing a get for an item that already has an unsent get returns the same future.

    If the block raises, unsent requests are dropped and their futures raise
    [BatchCancelledError][deadline.client.api.BatchCancelledError]. If it exits normally,
    failed updates whose future was never checked are raised together as
    [BatchErrors][deadline.client.api.BatchErrors].

    Per-item throttling and internal errors are retried with backoff while sending, so
    resolving one future can wait on retries for other items. If a whole call fails, every
    request in that call gets its own copy of the exception and `call_failed` is `True`. A
    request that was in flight when the block was interrupted may have been applied. A context
    is not thread-safe.

    [deadline:BatchGetJob]: https://docs.aws.amazon.com/deadline-cloud/latest/APIReference/API_BatchGetJob.html
    [deadline:BatchUpdateTask]: https://docs.aws.amazon.com/deadline-cloud/latest/APIReference/API_BatchUpdateTask.html

    Args:
        deadline: boto3 deadline client, for example from
            [get_boto3_client][deadline.client.api.get_boto3_client].
        farm_id: Farm for every request.
        queue_id: Queue for job, step, task, session and session action requests. Worker
            requests don't need it.
        max_attempts: Attempts per item for throttling and internal errors, including the first.
    """
    return DeadlineBatch(deadline, farm_id=farm_id, queue_id=queue_id, max_attempts=max_attempts)
