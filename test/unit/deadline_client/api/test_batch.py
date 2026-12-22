# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

"""Tests for the public ``deadline_batch`` context."""

from __future__ import annotations

from unittest.mock import MagicMock

import boto3
import pytest
from botocore.exceptions import ClientError, EndpointConnectionError, ParamValidationError

from deadline.client.api._batch import (
    MISSING_FROM_RESPONSE,
    BatchCancelledError,
    BatchErrors,
    deadline_batch,
    error_code,
    error_message,
    gather_batch_results,
)

from ..shared_constants import MOCK_FARM_ID, MOCK_FLEET_ID, MOCK_QUEUE_ID, MOCK_WORKER_ID

JOB_IDS = [f"job-{i:032x}" for i in range(250)]
STEP_ID = "step-0123456789abcdefabcdefabcdefabcd"
TASK_ID = "task-0123456789abcdefabcdefabcdefabcd-0"


def _echo_jobs(identifiers):
    return {"jobs": [{**i, "name": i["jobId"]} for i in identifiers], "errors": []}


def _client() -> MagicMock:
    client = MagicMock()
    client.batch_get_job.side_effect = _echo_jobs
    client.batch_get_step.side_effect = lambda identifiers: {
        "steps": [dict(i) for i in identifiers],
        "errors": [],
    }
    client.batch_update_task.return_value = {"errors": []}
    client.batch_update_job.return_value = {"errors": []}
    return client


@pytest.fixture(autouse=True)
def sleeps(monkeypatch) -> list[float]:
    recorded: list[float] = []
    monkeypatch.setattr("deadline.client.api._batch._sleep", recorded.append)
    return recorded


def _batch(client, **kwargs):
    return deadline_batch(client, farm_id=MOCK_FARM_ID, queue_id=MOCK_QUEUE_ID, **kwargs)


def _job_ids(job_id: str) -> dict:
    return {"farmId": MOCK_FARM_ID, "queueId": MOCK_QUEUE_ID, "jobId": job_id}


def _batch_sizes(method) -> list[int]:
    return [len(next(iter(c.kwargs.values()))) for c in method.call_args_list]


def test_get_returns_the_single_get_shape():
    client = _client()
    with _batch(client) as batch:
        job = batch.get_job(JOB_IDS[0])
        step = batch.get_step(JOB_IDS[0], STEP_ID)
    assert job.result() == {"jobId": JOB_IDS[0], "name": JOB_IDS[0]}
    assert step.result() == {"stepId": STEP_ID}


def test_requests_wait_until_100_are_pending():
    client = _client()
    with _batch(client) as batch:
        for job_id in JOB_IDS[:99]:
            batch.get_job(job_id)
        assert client.batch_get_job.call_count == 0
        batch.get_job(JOB_IDS[99])
        assert _batch_sizes(client.batch_get_job) == [100]


def test_exit_sends_the_rest_in_batches_of_100():
    client = _client()
    with _batch(client) as batch:
        futures = {job_id: batch.get_job(job_id) for job_id in JOB_IDS}
    assert _batch_sizes(client.batch_get_job) == [100, 100, 50]
    assert {job_id: f.result()["jobId"] for job_id, f in futures.items()} == {
        job_id: job_id for job_id in JOB_IDS
    }
    assert batch.calls == {"BatchGetJob": 3}


def test_first_result_sends_every_pending_request():
    client = _client()
    with _batch(client) as batch:
        job = batch.get_job(JOB_IDS[0])
        step = batch.get_step(JOB_IDS[0], STEP_ID)
        update = batch.update_task(JOB_IDS[0], STEP_ID, TASK_ID, targetRunStatus="PENDING")
        job.result()
        assert step.done() and update.done()
        assert client.batch_get_step.call_count == 1
        assert client.batch_update_task.call_count == 1


def test_resolving_an_update_orders_it_before_a_later_get():
    client = _client()
    events: list[str] = []

    def batch_update_task(tasks):
        events.append("update")
        return {"errors": []}

    def batch_get_job(identifiers):
        events.append("get")
        return _echo_jobs(identifiers)

    client.batch_update_task.side_effect = batch_update_task
    client.batch_get_job.side_effect = batch_get_job
    with _batch(client) as batch:
        batch.update_task(JOB_IDS[0], STEP_ID, TASK_ID, targetRunStatus="PENDING").result()
        batch.get_job(JOB_IDS[0]).result()
    assert events == ["update", "get"]


def test_duplicate_unsent_get_returns_the_same_future():
    client = _client()
    with _batch(client) as batch:
        first = batch.get_job(JOB_IDS[0])
        assert batch.get_job(JOB_IDS[0]) is first
        first.result()
        assert batch.get_job(JOB_IDS[0]) is not first
    assert _batch_sizes(client.batch_get_job) == [1, 1]


def test_duplicate_unsent_update_raises():
    client = _client()
    with _batch(client) as batch:
        first = batch.update_task(JOB_IDS[0], STEP_ID, TASK_ID, targetRunStatus="PENDING")
        with pytest.raises(ValueError, match="already has an unsent update"):
            batch.update_task(JOB_IDS[0], STEP_ID, TASK_ID, targetRunStatus="SUSPENDED")
        first.result()
        batch.update_task(JOB_IDS[0], STEP_ID, TASK_ID, targetRunStatus="SUSPENDED")
    assert [
        c.kwargs["tasks"][0]["targetRunStatus"] for c in client.batch_update_task.call_args_list
    ] == [
        "PENDING",
        "SUSPENDED",
    ]


def test_update_sends_fields_and_resolves_to_none():
    client = _client()
    with _batch(client) as batch:
        update = batch.update_job(JOB_IDS[0], priority=10)
    assert update.result() is None
    assert client.batch_update_job.call_args.kwargs == {
        "jobs": [
            {"farmId": MOCK_FARM_ID, "queueId": MOCK_QUEUE_ID, "jobId": JOB_IDS[0], "priority": 10}
        ]
    }


def test_item_error_raises_the_modeled_exception():
    client = boto3.client("deadline", region_name="us-west-2")
    client.batch_get_job = MagicMock(
        side_effect=lambda identifiers: {
            "jobs": [],
            "errors": [
                {**i, "code": "ResourceNotFoundException", "message": "gone"} for i in identifiers
            ],
        }
    )
    with _batch(client) as batch:
        job = batch.get_job(JOB_IDS[0])
    with pytest.raises(client.exceptions.ResourceNotFoundException, match="gone"):
        job.result()
    assert not job.call_failed


def test_item_missing_from_the_response_raises():
    client = _client()
    client.batch_get_job.side_effect = None
    client.batch_get_job.return_value = {"jobs": [], "errors": []}
    with _batch(client) as batch:
        job = batch.get_job(JOB_IDS[0])
    assert error_code(job.exception()) == MISSING_FROM_RESPONSE
    with pytest.raises(ClientError):
        job.result()


def test_transient_item_errors_are_retried(sleeps):
    client = _client()
    responses = iter(
        [
            {
                "jobs": [],
                "errors": [
                    {
                        "farmId": MOCK_FARM_ID,
                        "queueId": MOCK_QUEUE_ID,
                        "jobId": JOB_IDS[0],
                        "code": "ThrottlingException",
                    }
                ],
            },
            None,
        ]
    )

    def batch_get_job(identifiers):
        return next(responses) or _echo_jobs(identifiers)

    client.batch_get_job.side_effect = batch_get_job
    with _batch(client) as batch:
        job = batch.get_job(JOB_IDS[0])
    assert job.result()["jobId"] == JOB_IDS[0]
    assert sleeps == [0.5]
    assert client.batch_get_job.call_count == 2


def test_transient_item_error_that_outlasts_the_retries_is_raised(sleeps):
    client = _client()
    client.batch_get_job.side_effect = lambda identifiers: {
        "jobs": [],
        "errors": [{**i, "code": "ThrottlingException", "message": "slow"} for i in identifiers],
    }
    with _batch(client, max_attempts=3) as batch:
        job = batch.get_job(JOB_IDS[0])
    assert error_code(job.exception()) == "ThrottlingException"
    assert client.batch_get_job.call_count == 3
    assert sleeps == [0.5, 1.0]


@pytest.mark.parametrize("code", ["ThrottlingException", "InternalServerErrorException"])
def test_each_transient_code_is_retried(code):
    client = _client()
    responses = iter([{"jobs": [], "errors": [{**_job_ids(JOB_IDS[0]), "code": code}]}, None])
    client.batch_get_job.side_effect = lambda identifiers: (
        next(responses) or _echo_jobs(identifiers)
    )
    with _batch(client) as batch:
        job = batch.get_job(JOB_IDS[0])
    assert job.result()["jobId"] == JOB_IDS[0]
    assert client.batch_get_job.call_count == 2


def test_retry_resends_only_the_transient_items():
    client = _client()
    ok, throttled, gone = JOB_IDS[:3]

    def batch_get_job(identifiers):
        job_ids = {i["jobId"] for i in identifiers}
        if job_ids == {ok, throttled, gone}:
            return {
                "jobs": [{**_job_ids(ok), "name": ok}],
                "errors": [
                    {**_job_ids(throttled), "code": "ThrottlingException"},
                    {**_job_ids(gone), "code": "ResourceNotFoundException"},
                ],
            }
        if job_ids == {throttled}:
            return _echo_jobs(identifiers)
        raise AssertionError(f"Unexpected request for {job_ids}")

    client.batch_get_job.side_effect = batch_get_job
    with _batch(client) as batch:
        futures = {job_id: batch.get_job(job_id) for job_id in (ok, throttled, gone)}
    results, errors = gather_batch_results(futures)
    assert set(results) == {ok, throttled}
    assert error_code(errors[gone]) == "ResourceNotFoundException"
    assert client.batch_get_job.call_count == 2


@pytest.mark.parametrize(
    "error",
    [
        ClientError({"Error": {"Code": "AccessDeniedException", "Message": "no"}}, "BatchGetJob"),
        EndpointConnectionError(endpoint_url="https://deadline.example"),
    ],
)
def test_whole_call_error_goes_to_every_future_in_the_call(error):
    client = _client()
    client.batch_get_job.side_effect = error
    with _batch(client) as batch:
        # Queueing the 100th request sends the batch, and queueing must not raise.
        futures = [batch.get_job(job_id) for job_id in JOB_IDS[:100]]
        assert all(f.done() for f in futures)
    assert all(type(f.exception()) is type(error) and f.call_failed for f in futures)
    assert all(str(f.exception()) == str(error) for f in futures)
    # Each future gets its own copy, so re-raising one doesn't grow another's traceback.
    assert len({id(f.exception()) for f in futures}) == len(futures)


def test_exception_in_the_block_drops_unsent_requests():
    client = _client()
    batch = _batch(client).__enter__()
    update = batch.update_task(JOB_IDS[0], STEP_ID, TASK_ID, targetRunStatus="PENDING")
    error = RuntimeError("boom")
    batch.__exit__(RuntimeError, error, None)
    assert client.batch_update_task.call_count == 0
    with pytest.raises(BatchCancelledError):
        update.result()


def test_interrupt_while_sending_cancels_the_requests_in_flight():
    client = _client()
    client.batch_update_task.side_effect = KeyboardInterrupt
    with pytest.raises(KeyboardInterrupt):
        with _batch(client) as batch:
            update = batch.update_task(JOB_IDS[0], STEP_ID, TASK_ID, targetRunStatus="PENDING")
            job = batch.get_job(JOB_IDS[0])
    assert isinstance(update.exception(), BatchCancelledError)
    assert isinstance(job.exception(), BatchCancelledError)


def test_unchecked_update_failures_are_raised_on_exit():
    client = _client()
    client.batch_update_task.side_effect = lambda tasks: {
        "errors": [{**t, "code": "ConflictException", "message": "locked"} for t in tasks]
    }
    with pytest.raises(BatchErrors, match="1 batched update") as raised:
        with _batch(client) as batch:
            batch.update_task(JOB_IDS[0], STEP_ID, TASK_ID, targetRunStatus="PENDING")
    assert len(raised.value.failures) == 1


def test_checked_update_failures_are_not_raised_on_exit():
    client = _client()
    client.batch_update_task.side_effect = lambda tasks: {
        "errors": [{**t, "code": "ConflictException", "message": "locked"} for t in tasks]
    }
    with _batch(client) as batch:
        update = batch.update_task(JOB_IDS[0], STEP_ID, TASK_ID, targetRunStatus="PENDING")
        assert error_code(update.exception()) == "ConflictException"


def test_unchecked_get_failures_are_not_raised_on_exit():
    client = _client()
    client.batch_get_job.side_effect = None
    client.batch_get_job.return_value = {"jobs": [], "errors": []}
    with _batch(client) as batch:
        batch.get_job(JOB_IDS[0])


def test_batch_errors_lists_at_most_10_failures():
    client = _client()
    client.batch_update_job.side_effect = lambda jobs: {
        "errors": [{**j, "code": "ConflictException", "message": "locked"} for j in jobs]
    }
    with pytest.raises(BatchErrors) as raised:
        with _batch(client) as batch:
            for job_id in JOB_IDS[:25]:
                batch.update_job(job_id, priority=1)
    assert len(raised.value.failures) == 25
    assert "... and 15 more." in str(raised.value)


def test_queueing_after_exit_raises():
    client = _client()
    with _batch(client) as batch:
        pass
    with pytest.raises(RuntimeError):
        batch.get_job(JOB_IDS[0])
    with pytest.raises(RuntimeError):
        with batch:
            pass


def test_queue_scoped_requests_need_a_queue_id():
    client = _client()
    client.batch_get_worker.return_value = {
        "workers": [{"farmId": MOCK_FARM_ID, "fleetId": MOCK_FLEET_ID, "workerId": MOCK_WORKER_ID}],
        "errors": [],
    }
    with deadline_batch(client, farm_id=MOCK_FARM_ID) as batch:
        with pytest.raises(ValueError, match="queue_id"):
            batch.get_job(JOB_IDS[0])
        worker = batch.get_worker(MOCK_FLEET_ID, MOCK_WORKER_ID)
    assert worker.result()["workerId"] == MOCK_WORKER_ID


def test_gather_splits_results_and_errors():
    client = _client()
    client.batch_get_job.side_effect = lambda identifiers: {
        "jobs": [dict(identifiers[0])],
        "errors": [{**i, "code": "ResourceNotFoundException"} for i in identifiers[1:]],
    }
    with _batch(client) as batch:
        futures = {job_id: batch.get_job(job_id) for job_id in JOB_IDS[:2]}
        results, errors = gather_batch_results(futures)
    assert list(results) == [JOB_IDS[0]]
    assert error_code(errors[JOB_IDS[1]]) == "ResourceNotFoundException"


def test_item_error_without_a_message_names_the_item():
    client = _client()
    client.batch_get_job.side_effect = lambda identifiers: {
        "jobs": [],
        "errors": [{**i, "code": "ResourceNotFoundException"} for i in identifiers],
    }
    with _batch(client) as batch:
        job = batch.get_job(JOB_IDS[0])
    assert JOB_IDS[0] in str(job.exception())


def test_max_attempts_must_be_positive():
    with pytest.raises(ValueError):
        _batch(_client(), max_attempts=0)


def _real_client():
    client = boto3.client("deadline", region_name="us-west-2")
    client.batch_update_task = MagicMock(return_value={"errors": []})
    return client


def test_invalid_request_raises_when_queued_and_others_still_send():
    client = _real_client()
    with _batch(client) as batch:
        good = batch.update_task(JOB_IDS[0], STEP_ID, TASK_ID, targetRunStatus="PENDING")
        with pytest.raises(ParamValidationError, match="targetRunStatu"):
            batch.update_task(JOB_IDS[1], STEP_ID, TASK_ID, targetRunStatu="PENDING")
    assert good.result() is None
    assert [len(c.kwargs["tasks"]) for c in client.batch_update_task.call_args_list] == [1]


@pytest.mark.parametrize("field", ["farmId", "queueId", "jobId", "taskId"])
def test_update_fields_cannot_override_ids(field):
    with _batch(_client()) as batch:
        with pytest.raises(ValueError, match=field):
            batch.update_task(
                JOB_IDS[0], STEP_ID, TASK_ID, targetRunStatus="PENDING", **{field: "other"}
            )
        with pytest.raises(ValueError, match="farmId"):
            batch.update_job(JOB_IDS[0], priority=1, farmId="farm-other")


def test_whole_call_modeled_error_keeps_its_class_in_each_copy():
    client = boto3.client("deadline", region_name="us-west-2")
    denied = client.exceptions.AccessDeniedException(
        {"Error": {"Code": "AccessDeniedException", "Message": "no"}}, "BatchGetJob"
    )
    client.batch_get_job = MagicMock(side_effect=denied)
    with _batch(client) as batch:
        futures = [batch.get_job(job_id) for job_id in JOB_IDS[:2]]
    for future in futures:
        with pytest.raises(client.exceptions.AccessDeniedException, match="no"):
            future.result()
    assert futures[0].exception() is not futures[1].exception()


def test_validation_follows_the_client_parameter_validation_setting():
    from botocore.config import Config

    client = boto3.client(
        "deadline", region_name="us-west-2", config=Config(parameter_validation=False)
    )
    client.batch_update_task = MagicMock(return_value={"errors": []})
    with _batch(client) as batch:
        update = batch.update_task(JOB_IDS[0], STEP_ID, TASK_ID, newerField="x")
    assert update.result() is None


def test_error_message_reads_client_errors_and_others():
    client_error = ClientError({"Error": {"Code": "X", "Message": "why"}}, "BatchGetJob")
    assert error_message(client_error) == "why"
    assert error_message(ValueError("plain")) == "plain"


def test_public_names_are_exported_from_api():
    from deadline.client import api

    assert api.deadline_batch is deadline_batch
    assert api.gather_batch_results is gather_batch_results
    assert api.error_code is error_code
    assert api.error_message is error_message
    assert api.MISSING_FROM_RESPONSE == MISSING_FROM_RESPONSE
    for name in ("BatchFuture", "BatchErrors", "BatchCancelledError"):
        assert name in api.__all__
    assert "DeadlineBatch" not in api.__all__
