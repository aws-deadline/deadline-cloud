# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
from __future__ import annotations

__all__ = ["CategorizedJobIds", "_incremental_output_download"]

from dataclasses import dataclass, asdict, field
from enum import Enum
from datetime import datetime, timedelta, timezone
import difflib
import errno
import json
import os
import re
import tempfile
import threading
from typing import Optional
from configparser import ConfigParser
from typing import Any, Callable
import time
import textwrap
import concurrent.futures

from .. import api
from ..exceptions import DeadlineOperationError
import boto3
from botocore.client import BaseClient  # type: ignore[import]
from botocore.exceptions import BotoCoreError, ClientError  # type: ignore[import]
from ..api._list_jobs_by_filter_expression import _list_jobs_by_filter_expression
from ..api._session import (
    get_session_client,
    _resolve_region,
    _ADAPTIVE_RETRIES_CLIENT_CONFIG,
)
from ...job_attachments.api import summarize_path_list, human_readable_file_size
from ...job_attachments._aws.aws_clients import get_s3_client as _get_s3_client
from ...job_attachments._incremental_downloads.incremental_download_state import (
    IncrementalDownloadState,
    IncrementalDownloadJob,
    _datetimes_to_str,
)
from ...job_attachments._incremental_downloads._manifest_s3_downloads import (
    _add_output_manifests_from_s3,
    _download_all_manifests_with_absolute_paths,
    _download_manifest_paths,
    _SkippedManifest,
)
from ...job_attachments.exceptions import (
    AssetSyncCancelledError,
    JobAttachmentsS3ClientError,
    JobAttachmentS3BotoCoreError,
)
from ...job_attachments._path_mapping import (
    _generate_path_mapping_rules,
    _PathMappingRuleApplier,
)
from ...job_attachments.asset_manifests import (
    BaseManifestPath,
)
from ...job_attachments.asset_manifests import (
    HashAlgorithm,
)
from ...job_attachments.models import (
    FileConflictResolution,
    PathFormat,
    StorageProfileOperatingSystemFamily,
)
from ...job_attachments.progress_tracker import (
    ProgressReportMetadata,
)
from ._common import _cli_object_repr, sigint_handler
from ._groups._batch_get import batch_get
from ._sync_output_format import (
    _ENTRY_DETAIL_INDENT,
    _SyncOutputFormatter,
    _SyncOutputWriter,
    _format_duration,
    _format_interval,
    _format_path,
    _format_timestamp,
    _plural,
)

SESSIONS_API_MAX_CONCURRENCY = 3

_JOB_NOT_FOUND_CODE = "ResourceNotFoundException"

# Per-item throttles come back inside a 200 response, so botocore's adaptive retries never see
# them. Six attempts back off for about 15 seconds in total.
_BATCH_GET_JOB_MAX_ATTEMPTS = 6


def _classify_single_error(e: BaseException) -> Optional[str]:
    """Classifies one exception from its own structured signals, or None if it has none."""
    # job_attachments surfaces S3 failures as JobAttachmentsS3ClientError with an HTTP
    # status code, and botocore transport failures as JobAttachmentS3BotoCoreError.
    if isinstance(e, JobAttachmentsS3ClientError):
        if e.status_code == 403:
            return "PERMISSION_DENIED"
        if e.status_code == 404:
            return "PATH_NOT_FOUND"
    if isinstance(e, JobAttachmentS3BotoCoreError):
        return "NETWORK_ERROR"

    if isinstance(e, PermissionError):
        return "PERMISSION_DENIED"
    if isinstance(e, OSError) and e.errno == errno.ENOSPC:
        return "DISK_FULL"
    if isinstance(e, FileNotFoundError):
        return "PATH_NOT_FOUND"
    if isinstance(e, (ConnectionError, TimeoutError)):
        return "NETWORK_ERROR"

    if isinstance(e, ClientError):
        error_code = e.response.get("Error", {}).get("Code", "")
        if error_code in ("AccessDenied", "AccessDeniedException", "403", "Forbidden"):
            return "PERMISSION_DENIED"
        if error_code in ("NoSuchKey", "NoSuchBucket", "404", "NotFound"):
            return "PATH_NOT_FOUND"
        if error_code in ("RequestTimeout", "RequestTimeTooSkewed"):
            return "NETWORK_ERROR"

    return None


def _classify_error(e: BaseException) -> str:
    """Classifies a download exception into a standard error code.

    Uses only structured signals — exception type, errno, S3 HTTP status codes, and
    boto error codes — which are reliable. Message-substring matching is intentionally
    avoided: wrapped S3 errors carry verbose guidance text that produces confidently
    wrong codes. job_attachments wraps low-level failures (e.g. an OSError or a botocore
    ClientError) inside its own exception types, so we also walk the exception chain to
    reach the structured signal underneath. Anything without such a signal is UNKNOWN.
    """
    # Walk the chain iteratively, tracking visited exceptions by identity so a cyclic chain
    # (A raised `from` B and B raised `from` A) can't cause infinite recursion.
    #
    # __cause__ (explicit `raise ... from`) is preferred, but fall back to __context__: much of
    # job_attachments re-raises inside an `except` block without `from`, which records the
    # original only as __context__. Following __cause__ alone reports UNKNOWN for those.
    # __suppress_context__ (`raise ... from None`) means the author declared the inner error
    # irrelevant, so honor it and stop rather than attaching a misleading code.
    current: Optional[BaseException] = e
    seen: set[int] = set()
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        code = _classify_single_error(current)
        if code is not None:
            return code
        if current.__cause__ is not None:
            current = current.__cause__
        elif current.__suppress_context__:
            break
        else:
            current = current.__context__

    return "UNKNOWN"


# Paths that carry no step-/task- segment are collected under a synthetic "" job id, which
# has neither a display name nor an id worth printing.
_UNATTRIBUTED_LABEL = "(unattributed paths)"


def _missing_manifest_reasons(skipped_manifests: list[_SkippedManifest]) -> dict[str, str]:
    """Maps each job with a skipped output manifest to the reason, for its warning and status.

    Job attachments only skips manifests that return 404 or 403 and raises any other error. A 403
    can also mean a missing key (S3 returns 403 when the caller can't list the bucket), so it is
    reported as "not found or access denied". A 404 for any of the job's manifests wins.
    """
    reasons: dict[str, str] = {}
    for skipped in skipped_manifests:
        if skipped.status_code == 404:
            reasons[skipped.job_id] = "an output manifest was not found"
        elif skipped.status_code == 403:
            reasons.setdefault(
                skipped.job_id, "an output manifest was not found or access to it was denied"
            )
    return reasons


def _job_label(
    job_id: str,
    download_candidate_jobs: dict[str, dict[str, Any]],
    *,
    with_id: bool = True,
) -> str:
    """Names a job for display, including the synthetic bucket that belongs to no job.

    The id is worth repeating on a warning or error, which may be read on its own. Progress
    lines leave it out, since the job entry above them already carries it.
    """
    if not job_id:
        return _UNATTRIBUTED_LABEL
    name = download_candidate_jobs.get(job_id, {}).get("name")
    if not name:
        return job_id
    return f"{name} ({job_id})" if with_id else name


_MAX_FAILED_JOB_RETRIES = 5


class _FailedJobsTracker:
    """Persists per-job download failure counts so the global timestamp can advance freely.

    When a job fails to download, it is tracked here instead of freezing the checkpoint
    timestamp. On the next run, failed jobs are fetched with BatchGetJob and merged
    into the download candidates. After _MAX_FAILED_JOB_RETRIES attempts, the job is
    abandoned and a warning is logged.
    """

    def __init__(self, file_path: str) -> None:
        self._file_path = file_path
        self._counts: dict[str, int] = {}
        self._load()

    def _load(self) -> None:
        try:
            if os.path.exists(self._file_path):
                with open(self._file_path, "r") as f:
                    self._counts = json.load(f)
        except (json.JSONDecodeError, OSError):
            self._counts = {}

    def save(self) -> None:
        dir_path = os.path.dirname(self._file_path)
        tmp_path: Optional[str] = None
        try:
            os.makedirs(dir_path, exist_ok=True)
            fd, tmp_path = tempfile.mkstemp(dir=dir_path, suffix=".tmp")
            with os.fdopen(fd, "w") as f:
                json.dump(self._counts, f)
            os.replace(tmp_path, self._file_path)
            tmp_path = None  # Rename succeeded — no cleanup needed
        except OSError:
            pass  # Best-effort write — if the checkpoint dir is unwritable, skip silently
        finally:
            if tmp_path is not None:
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass  # Best-effort cleanup of temp file

    def get_tracked_job_ids(self) -> set[str]:
        """Returns job IDs that should be retried (below the retry cap)."""
        return {job_id for job_id, count in self._counts.items() if count < _MAX_FAILED_JOB_RETRIES}

    def is_abandoned(self, job_id: str) -> bool:
        """Returns True if the job has hit the retry cap and should not be retried."""
        return self._counts.get(job_id, 0) >= _MAX_FAILED_JOB_RETRIES

    def record_failures(
        self, failed_job_ids: set[str], print_function_callback: Callable[[Any], None]
    ) -> None:
        for job_id in failed_job_ids:
            self._counts[job_id] = self._counts.get(job_id, 0) + 1
            if self._counts[job_id] >= _MAX_FAILED_JOB_RETRIES:
                _SyncOutputFormatter(print_function_callback).warning(
                    f"job {job_id} failed to download {_MAX_FAILED_JOB_RETRIES} times and will"
                    " no longer be retried automatically"
                )
                # Keep in _counts at the cap value so subsequent timestamp-window rediscoveries
                # are suppressed — do NOT delete here.

    def record_successes(self, succeeded_job_ids: set[str]) -> None:
        for job_id in succeeded_job_ids:
            self._counts.pop(job_id, None)


# Anchor to the step-<id>/task-<id>/ layout rather than the first "task-" hit: the key is
# prefixed with the queue's customer-controlled rootPrefix, so a prefix like "my-task-outputs/"
# would otherwise be misread as the task id.
_TASK_ID_RE = re.compile(r"step-[^/]+/(task-[^/]+)/")


def _extract_task_id_from_s3_key(manifest_s3_key: str) -> Optional[str]:
    """Extracts the task ID from an S3 manifest key path.

    S3 manifest keys follow the pattern:
    .../step-<id>/task-<id>/<timestamp>_<sessionActionId>/<hash>_output
    """
    match = _TASK_ID_RE.search(manifest_s3_key)
    return match.group(1) if match else None


@dataclass
class IncrementalOutputDownloadLatencies:
    """Dataclass for tracking latencies of operations in this command"""

    _get_download_candidate_jobs: int = 0
    _categorize_jobs_in_checkpoint: int = 0
    _get_job_sessions: int = 0
    _update_checkpoint_jobs_list: int = 0
    _download_all_manifests_with_absolute_paths: int = 0
    download: Optional[int] = None
    path_mapping: Optional[int] = None


def _get_download_candidate_jobs(
    boto3_session: boto3.Session,
    farm_id: str,
    queue_id: str,
    starting_timestamp: datetime,
    print_function_callback: Callable[[Any], None] = lambda msg: None,
    region: Optional[str] = None,
) -> dict[str, dict[str, Any]]:
    """
    Uses deadline:SearchJobs queries to get a dict {job_id: job} of download candidates for the queue.
    This is a superset of all the jobs that have produced any output for download since
    the provided starting_timestamp.

    Args:
        boto3_session: The boto3.Session for accessing AWS.
        farm_id: The farm id for the operation.
        queue_id: The queue id for the operation.
        starting_timestamp: The point in time from which to look for new download outputs.
        print_function_callback: Callback for printing output to the terminal or log.
        region: The AWS region to scope the deadline client to. When None, the session's
            default region is used.

    Returns:
        A dictionary mapping job id to the job as returned by the deadline.search_jobs API.
    """
    fmt = _SyncOutputFormatter(print_function_callback)
    start_time = datetime.now(tz=timezone.utc)

    # Construct the full set of jobs that may have new available downloads.
    # - Any active job (job with taskRunStatus in READY, ASSIGNED,
    #   STARTING, SCHEDULED, or RUNNING), that has at least one SUCCEEDED task.
    # Use stringListFilter with ANY_EQUALS to query all statuses in a single API call
    download_candidate_jobs = {
        job["jobId"]: job
        for job in _list_jobs_by_filter_expression(
            boto3_session,
            farm_id,
            queue_id,
            filter_expression={
                "filters": [
                    {
                        "stringListFilter": {
                            "name": "TASK_RUN_STATUS",
                            "operator": "ANY_EQUALS",
                            "values": [
                                "READY",
                                "ASSIGNED",
                                "STARTING",
                                "SCHEDULED",
                                "RUNNING",
                            ],
                        },
                    }
                ],
                "operator": "OR",
            },
            region=region,
        )
    }
    download_candidate_jobs = {
        job_id: _datetimes_to_str(job)
        for job_id, job in download_candidate_jobs.items()
        if job["taskRunStatusCounts"]["SUCCEEDED"] > 0
    }
    active_job_count = len(download_candidate_jobs)
    active_job_ids = set(download_candidate_jobs)

    # - Any recently ended job (job went from active to terminal with a taskRunStatus
    #   in SUSPENDED, CANCELED, FAILED, SUCCEEDED, NOT_COMPATIBLE), that has at least
    #   one SUCCEEDED task. The endedAt timestamp field gets updated when that occurs.
    recently_ended_jobs = _list_jobs_by_filter_expression(
        boto3_session,
        farm_id,
        queue_id,
        filter_expression={
            "filters": [
                {
                    "dateTimeFilter": {
                        "name": "ENDED_AT",
                        "dateTime": starting_timestamp,
                        "operator": "GREATER_THAN_EQUAL_TO",
                    }
                }
            ],
            "operator": "AND",
        },
        region=region,
    )
    # Filter to jobs where the count of SUCCEEDED tasks is positive.
    recently_ended_jobs = [
        job for job in recently_ended_jobs if job["taskRunStatusCounts"]["SUCCEEDED"] > 0
    ]
    download_candidate_jobs.update(
        {job["jobId"]: _datetimes_to_str(job) for job in recently_ended_jobs}
    )

    duration = datetime.now(tz=timezone.utc) - start_time
    if download_candidate_jobs:
        newly_ended_count = len({job["jobId"] for job in recently_ended_jobs} - active_job_ids)
        fmt.line(
            f"{_plural(len(download_candidate_jobs), 'candidate job')}"
            f" ({active_job_count} active, {newly_ended_count} recently ended)",
            duration,
        )
    else:
        fmt.line("no candidate jobs", duration)

    return download_candidate_jobs


class CategorizedJobIds:
    """
    Takes jobs loaded from a loaded checkpoint and a query to get download candidate jobs,
    analyzes all the jobs by looking at fields like task run status counds to categorize them.

    Job categories:
        added: The job was created or requeued so it now can produce new downloads.
        updated: The job changed since the previous incremental download operation.
        unchanged: The job did not change since the previous incremental download operation.
        completed: The job finished running so all output is available for download.
        inactive: The job can no longer have any new downloads unless it is requeued. Minimal
            metadata is tracked to detect if it is requeued.
        missing_storage_profile: The job has no storage profile, but the operation requires one.
            If incremental download was called with local_storage_profile_id=None, this set
            will always be empty.
        attachments_free: The job has no job attachments associated that can produce
            outputs for download.
    """

    added: set[str] = set()
    updated: set[str] = set()
    unchanged: set[str] = set()
    completed: set[str] = set()
    inactive: set[str] = set()
    missing_storage_profile: set[str] = set()
    attachments_free: set[str] = set()


def _batch_get_jobs(
    deadline: BaseClient,
    farm_id: str,
    queue_id: str,
    job_ids: list[str],
    sleep: Optional[Callable[[float], None]] = None,
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    """Fetches jobs with deadline:BatchGetJob, 100 per call, retrying throttled items.

    Returns ``(jobs, errors)``, both keyed by job id. Jobs have the deadline:GetJob shape, and
    ``errors`` holds the per-job error dicts that retrying did not resolve.
    """
    jobs, errors = batch_get(
        deadline=deadline,
        operation="batch_get_job",
        identifiers=[
            {"farmId": farm_id, "queueId": queue_id, "jobId": job_id} for job_id in job_ids
        ],
        key_fn=lambda item: item["jobId"],
        items_field="jobs",
        id_fields=("farmId", "queueId", "jobId"),
        max_attempts=_BATCH_GET_JOB_MAX_ATTEMPTS,
        sleep=sleep or time.sleep,
    )
    for job in jobs.values():
        job.pop("farmId", None)
        job.pop("queueId", None)
    return jobs, {error["jobId"]: error for error in errors if "jobId" in error}


def _fetch_job_attachments(
    deadline: BaseClient, farm_id: str, queue_id: str, jobs: list[dict[str, Any]]
) -> set[str]:
    """Adds "attachments" and "storageProfileId" to each job dict that lacks them.

    Returns the ids of jobs that no longer exist. Any other per-job error fails the run, because
    skipping the job could leave its output undownloaded.
    """
    jobs_to_fetch = {job["jobId"]: job for job in jobs if "attachments" not in job}
    if not jobs_to_fetch:
        return set()

    fetched, errors = _batch_get_jobs(deadline, farm_id, queue_id, sorted(jobs_to_fetch))
    deleted_job_ids = {
        job_id for job_id, error in errors.items() if error.get("code") == _JOB_NOT_FOUND_CODE
    }
    failed = {job_id: error for job_id, error in errors.items() if job_id not in deleted_job_ids}
    for job_id in jobs_to_fetch.keys() - fetched.keys() - errors.keys():
        failed[job_id] = {"code": "MissingFromResponse", "message": "not in jobs or errors"}
    if failed:
        job_id, error = next(iter(sorted(failed.items())))
        raise DeadlineOperationError(
            f"BatchGetJob could not get {_plural(len(failed), 'job')}, for example"
            f" {job_id}: {error.get('code')}: {error.get('message') or 'still failing after retries'}"
        )

    for job_id, job in jobs_to_fetch.items():
        if job_id in fetched:
            job["attachments"] = fetched[job_id].get("attachments")
            job["storageProfileId"] = fetched[job_id].get("storageProfileId")
    return deleted_job_ids


def _categorize_jobs_in_checkpoint(
    boto3_session: boto3.Session,
    farm_id: str,
    queue_id: str,
    checkpoint: IncrementalDownloadState,
    download_candidate_jobs: dict[str, dict[str, Any]],
    new_completed_timestamp: datetime,
    print_function_callback: Callable[[Any], None] = lambda msg: None,
    region: Optional[str] = None,
) -> CategorizedJobIds:
    """
    Categorizes the provided download candidate jobs by id into a CategorizedJobIds object,
    updating the jobs within download_candidate_jobs where necessary.

    * Calls deadline:BatchGetJob to get job attachments manifest information and storage profile id if it is not stored yet.
      A new job that no longer exists is dropped from download_candidate_jobs.

    Args:
        boto3_session: The boto3.Session for accessing AWS.
        farm_id: The farm id for the operation.
        queue_id: The queue id for the operation.
        checkpoint: The checkpoint for the incremental download.
        download_candidate_jobs: The result of a _get_download_candidate_jobs call, {job_id: job} where
            job is a result from a deadline.search_jobs() or deadline.get_job() call.
        new_completed_timestamp: This is the timestamp value that will be placed in
            checkpoint.downloads_completed_timestamp when saving the checkpoint.
        print_function_callback: Callback for printing output to the terminal or log.
        region: The AWS region to scope the deadline client to. When None, the session's
            default region is used.
    """
    deadline = get_session_client(
        boto3_session, "deadline", region=region, client_config=_ADAPTIVE_RETRIES_CLIENT_CONFIG
    )
    checkpoint_jobs = {job.job_id: job.job for job in checkpoint.jobs}
    checkpoint_job_ids = set(checkpoint_jobs.keys())

    download_candidate_job_ids = set(download_candidate_jobs.keys())

    fmt = _SyncOutputFormatter(print_function_callback)
    # Per-job lines are buffered so the summary step (which needs the elapsed time) can be
    # printed above the jobs it describes.
    buffered_lines: list[Any] = []
    entries_writer = _SyncOutputWriter(buffered_lines.append)
    entries = _SyncOutputFormatter(entries_writer)
    start_time = datetime.now(tz=timezone.utc)

    finished_tracking_job_ids = checkpoint_job_ids.difference(download_candidate_job_ids)
    updated_job_ids = checkpoint_job_ids.intersection(download_candidate_job_ids)
    new_job_ids = download_candidate_job_ids.difference(checkpoint_job_ids)
    # The following sets get populated while analyzing the jobs
    unchanged_job_ids = set()
    attachments_free_job_ids = set()
    missing_storage_profile = set()
    completed_job_ids = set()

    # Copy the job attachments manifest data and storage profile id from the checkpoint to the new job objects. This data
    # is not returned by deadline:SearchJobs, so it is fetched with deadline:BatchGetJob once per job. It doesn't change,
    # so the checkpoint caches it indefinitely.
    for job_id in updated_job_ids:
        ip_job = checkpoint_jobs[job_id]
        dc_job = download_candidate_jobs[job_id]

        if set(ip_job.keys()) == {"jobId"}:
            # If the job has a minimal placeholder, move the job id to the new job ids
            new_job_ids.add(job_id)
        elif ip_job["attachments"] is None:
            # Carry over the minimal placeholder identifying the job as not using job attachments
            download_candidate_jobs[job_id] = ip_job
            attachments_free_job_ids.add(job_id)
        elif ip_job["storageProfileId"] is None and checkpoint.local_storage_profile_id is not None:
            # Carry over the minimal placeholder identifying the job as missing a storage profile
            download_candidate_jobs[job_id] = ip_job
            missing_storage_profile.add(job_id)
        else:
            # Copy the attachments manifest metadata as it is not returned by deadline:SearchJobs
            dc_job["attachments"] = ip_job["attachments"]
            dc_job["storageProfileId"] = ip_job["storageProfileId"]

    updated_job_ids.difference_update(attachments_free_job_ids)
    updated_job_ids.difference_update(new_job_ids)
    updated_job_ids.difference_update(missing_storage_profile)

    # Prune jobs that we are (almost) certain have no changes by looking at its task status counts. We treat a job as unchanged if its
    # value job["taskRunStatusCounts"]["SUCCEEDED"] stayed the same and its timestamp job["endedAt"] stayed the same.
    #
    # The case this misses (and causes a delay in task output download) is the following sequence: 1/ User requeues one or more steps/tasks.
    # 2/ Tasks succeed in the correct number to equal the previous value 3/ The incremental output download command sees an equal count
    # and miscategorizes it as unchanged. If that count is all the tasks, the job["endedAt"] timestamp will catch it, and if the count
    # is less, the next time a task completes the succeeded count will be different.
    #
    # Because of this potential delay, the checkpoint needs to keep tracking all of the sessions it has seen, and cannot assume
    # that a session ending before the downloads completed timestamp was already processed.
    for job_id in updated_job_ids:
        ip_job = checkpoint_jobs[job_id]
        dc_job = download_candidate_jobs[job_id]

        if ip_job["taskRunStatusCounts"]["SUCCEEDED"] == dc_job["taskRunStatusCounts"][
            "SUCCEEDED"
        ] and ip_job.get("endedAt") == dc_job.get("endedAt"):
            entries.entry("UNCHANGED", dc_job["name"])
            entries.entry_detail(job_id)
            unchanged_job_ids.add(job_id)
    updated_job_ids.difference_update(unchanged_job_ids)

    # First make note of any jobs that were dropped from tracking, for example if they were canceled or they failed
    for job_id in finished_tracking_job_ids:
        ip_job = checkpoint_jobs[job_id]
        if "taskRunStatusCounts" in ip_job:
            ip_succeeded_task_count = ip_job["taskRunStatusCounts"]["SUCCEEDED"]
            ip_total_task_count = sum(value for _, value in ip_job["taskRunStatusCounts"].items())
        else:
            ip_succeeded_task_count = 0
            ip_total_task_count = -1

        # Print something only if the job is more than a minimal "jobId" tracker
        if set(ip_job.keys()) != {"jobId"}:
            if ip_job["attachments"] is None:
                reason = "no job attachments, no longer active"
            elif ip_succeeded_task_count == ip_total_task_count:
                reason = "job succeeded"
            else:
                reason = "no longer a download candidate (likely suspended, canceled or failed)"
            entries.entry("RETIRED", ip_job["name"])
            entries.entry_detail(job_id)
            entries.entry_detail(reason)

    # Process all the jobs that have updates
    for job_id in updated_job_ids:
        ip_job = checkpoint_jobs[job_id]
        dc_job = download_candidate_jobs[job_id]
        ip_succeeded_task_count = ip_job["taskRunStatusCounts"]["SUCCEEDED"]
        ip_total_task_count = sum(value for _, value in ip_job["taskRunStatusCounts"].items())
        dc_succeeded_task_count = dc_job["taskRunStatusCounts"]["SUCCEEDED"]
        dc_total_task_count = sum(value for _, value in dc_job["taskRunStatusCounts"].items())

        entries.entry(
            "UPDATED",
            ip_job["name"],
            f"({ip_succeeded_task_count} -> {dc_succeeded_task_count}"
            f"/{dc_total_task_count} tasks succeeded)",
        )
        entries.entry_detail(job_id)

        # Use the CLI output format to produce a diff of the changes
        ip_job_repr: list[str] = _cli_object_repr(ip_job).splitlines()
        dc_job_repr: list[str] = _cli_object_repr(dc_job).splitlines()

        for line in difflib.unified_diff(
            ip_job_repr,
            dc_job_repr,
            fromfile="Previous update",
            tofile="Current update",
            lineterm="",
        ):
            entries.entry_detail(line)

        if (
            dc_succeeded_task_count == dc_total_task_count
            and "endedAt" in dc_job
            and datetime.fromisoformat(dc_job["endedAt"]) < new_completed_timestamp
        ):
            completed_job_ids.add(job_id)
    updated_job_ids.difference_update(completed_job_ids)

    # SearchJobs doesn't return attachments, so fetch them for new jobs. Retried failed jobs
    # were already fetched upstream and carry them.
    deleted_job_ids = _fetch_job_attachments(
        deadline,
        farm_id,
        queue_id,
        [download_candidate_jobs[job_id] for job_id in sorted(new_job_ids)],
    )
    for job_id in sorted(deleted_job_ids):
        new_job_ids.discard(job_id)
        entries.entry("RETIRED", download_candidate_jobs.pop(job_id).get("name", job_id))
        entries.entry_detail(job_id)
        entries.entry_detail("job no longer exists")

    # Process all the jobs that are new
    for job_id in new_job_ids:
        dc_job = download_candidate_jobs[job_id]
        dc_succeeded_task_count = dc_job["taskRunStatusCounts"]["SUCCEEDED"]
        dc_total_task_count = sum(value for _, value in dc_job["taskRunStatusCounts"].items())

        if (
            dc_job["attachments"] is not None
            and dc_job["storageProfileId"] is None
            and checkpoint.local_storage_profile_id is not None
        ):
            entries.entry("NEW", dc_job["name"])
            entries.entry_detail(job_id)
            entries.warning(
                "no storage profile, this job's output will not be downloaded",
                indent=_ENTRY_DETAIL_INDENT,
            )
            missing_storage_profile.add(job_id)
            continue

        entries.entry(
            "NEW",
            dc_job["name"],
            f"({dc_succeeded_task_count}/{dc_total_task_count} tasks succeeded)",
        )
        entries.entry_detail(job_id)
        if dc_job["attachments"] is None:
            # If the job does not use job attachments, save a minimal placeholder so it is
            # not fetched again.
            download_candidate_jobs[job_id] = dc_job = {
                "jobId": job_id,
                "name": dc_job["name"],
                "attachments": None,
            }
            attachments_free_job_ids.add(job_id)
            entries.entry_detail("does not use job attachments")
        else:
            for manifest in dc_job["attachments"]["manifests"]:
                entries.entry_detail(
                    "output root:"
                    f" {_format_path(manifest['rootPath'])} ({manifest['rootPathFormat']})"
                )

        if (
            dc_succeeded_task_count == dc_total_task_count
            and "endedAt" in dc_job
            and datetime.fromisoformat(dc_job["endedAt"]) < new_completed_timestamp
        ):
            completed_job_ids.add(job_id)
    new_job_ids.difference_update(attachments_free_job_ids)
    new_job_ids.difference_update(completed_job_ids)
    new_job_ids.difference_update(missing_storage_profile)

    result = CategorizedJobIds()
    result.attachments_free = attachments_free_job_ids
    result.missing_storage_profile = missing_storage_profile
    result.completed = completed_job_ids
    result.inactive = finished_tracking_job_ids
    result.added = new_job_ids
    result.unchanged = unchanged_job_ids
    result.updated = updated_job_ids

    duration = datetime.now(tz=timezone.utc) - start_time
    fmt.line(
        f"categorized {_plural(len(download_candidate_jobs), 'job')}"
        f" ({len(checkpoint_jobs)} in checkpoint)",
        duration,
    )
    for line in buffered_lines:
        print_function_callback(line)
    if entries_writer.had_problem:
        fmt.mark_problem()

    return result


def _retrieve_sessions_for_job(
    deadline_client: BaseClient,
    farm_id: str,
    queue_id: str,
    job_id: str,
    session_ended_threshold: datetime,
    output_job_sessions: dict[str, list],
):
    """
    Uses deadline.list_sessions to get all sessions of the specified job that are still running or
    that ended after session_ended_threshold.

    Places the output into output_job_sessions[job_id]

    Args:
        deadline_client: A boto3 client for accessing Deadline.
        farm_id: The farm id for the operation.
        queue_id: The queue id for the operation.
        job_id: The job id to process.
        session_ended_threshold: The timestamp threshold to filter out older sessions based on the endedAt field.
        output_job_sessions: A dictionary {job_id: session_list} to populate for the provided job id.
    """
    sessions_paginator = deadline_client.get_paginator("list_sessions")

    session_list: list[dict[str, Any]] = []
    for sessions_page in sessions_paginator.paginate(
        farmId=farm_id, queueId=queue_id, jobId=job_id
    ):
        for session in sessions_page.get("sessions", []):
            if "endedAt" not in session or session["endedAt"] >= session_ended_threshold:
                session_list.append(session)
    if session_list:
        output_job_sessions[job_id] = session_list


def _retrieve_session_actions_for_session(
    deadline_client: BaseClient,
    checkpoint_job_session_completed_indexes: dict[str, dict[str, int]],
    farm_id: str,
    queue_id: str,
    job_id: str,
    output_session: dict[str, Any],
    output_farm_failed_task_ids: Optional[set[str]] = None,
    output_succeeded_action_task_ids: Optional[set[str]] = None,
):
    """
    Args:
        deadline_client: A boto3 client for accessing Deadline.
        checkpoint_job_session_completed_indexes: All the jobs' session action indexes loaded from the checkpoint.
            The value checkpoint_job_session_completed_indexes[job_id][session_id] is the session action index of
            the latest session action that is completed download.
        farm_id: The farm id for the operation.
        queue_id: The queue id for the operation.
        job_id: The job id to process.
        output_session: The session to populate with a sessionActions field.
        output_farm_failed_task_ids: Optional set populated with task IDs of taskRun actions that
            FAILED on the farm. These produce no output to download and are recorded separately.
        output_succeeded_action_task_ids: Optional set populated with task IDs of taskRun
            actions that SUCCEEDED. The task itself may still be running or may have failed
            since, so the caller checks the task before using this to clear stale farm_failed
            entries.
    """
    session_actions_paginator = deadline_client.get_paginator("list_session_actions")

    session_action_list: list[dict[str, Any]] = []
    for session_actions_page in session_actions_paginator.paginate(
        farmId=farm_id,
        queueId=queue_id,
        jobId=job_id,
        sessionId=output_session["sessionId"],
    ):
        for session_action in session_actions_page.get("sessionActions", []):
            definition = session_action.get("definition", {})
            if "taskRun" not in definition:
                continue
            status = session_action.get("status")
            if status == "SUCCEEDED":
                # Succeeded taskRun — has output to download.
                session_action_list.append(session_action)
                if output_succeeded_action_task_ids is not None:
                    task_id = definition["taskRun"].get("taskId")
                    if task_id:
                        output_succeeded_action_task_ids.add(task_id)
            elif status == "FAILED" and output_farm_failed_task_ids is not None:
                # Failed on the farm — produced no output. Record the task id separately so the
                # status file can show a stable "farm_failed" entry; never add it to
                # session_action_list (that list drives manifest downloads).
                task_id = definition["taskRun"].get("taskId")
                if task_id:
                    output_farm_failed_task_ids.add(task_id)

    if session_action_list:
        # Extract the session action indexes from the ids
        for session_action in session_action_list:
            # Session action IDs look like "sessionaction-abc123-12" for index 12
            session_action_index = int(session_action["sessionActionId"].rsplit("-", 1)[-1])
            session_action["sessionActionIndex"] = session_action_index
        # Include only session action indexes newer than latest downloaded ones from the checkpoint
        session_completed_index: Optional[int] = checkpoint_job_session_completed_indexes.get(
            job_id, {}
        ).get(output_session["sessionId"])
        if session_completed_index is not None:
            # Filter out older session actions that were already downloaded
            session_action_list = [
                session_action
                for session_action in session_action_list
                if session_action["sessionActionIndex"] > session_completed_index
            ]
        if session_action_list:
            output_session["sessionActions"] = session_action_list


_TASK_RUN_STATUSES_FINISHED_WITHOUT_OUTPUT = frozenset(
    {"FAILED", "CANCELED", "SUSPENDED", "NOT_COMPATIBLE"}
)


class _SessionActionDecision(Enum):
    """What to do with a taskRun session action, given its task's run status."""

    DOWNLOAD = "download"
    SKIP = "skip"
    HOLD = "hold"


def _decide_session_action(run_status: Optional[str]) -> _SessionActionDecision:
    """Decides what to do with a taskRun session action from its task's run status: DOWNLOAD
    when the task succeeded, SKIP when it finished without succeeding, and HOLD when it has not
    finished or its status is unknown.
    """
    if run_status == "SUCCEEDED":
        return _SessionActionDecision.DOWNLOAD
    if run_status in _TASK_RUN_STATUSES_FINISHED_WITHOUT_OUTPUT:
        return _SessionActionDecision.SKIP
    return _SessionActionDecision.HOLD


@dataclass
class _TaskRunHolds:
    """What _hold_sessions_with_unfinished_tasks removed from job_sessions."""

    held_session_count: int = 0
    # job_id -> earliest endedAt among the job's held sessions
    held_session_ended_timestamps: dict[str, datetime] = field(default_factory=dict)
    # Jobs with a task whose run status could not be read. Nothing forces such a job to be
    # looked at again, so the caller retries it like a failed download.
    unreadable_status_job_ids: set[str] = field(default_factory=set)
    # job_id -> task IDs not known to have SUCCEEDED
    not_succeeded_task_ids: dict[str, set[str]] = field(default_factory=dict)
    # job_id -> task IDs that FAILED after a taskRun action of theirs SUCCEEDED, for example
    # when their outputs never reached the queue's bucket. Reported like a farm failure.
    failed_task_ids: dict[str, set[str]] = field(default_factory=dict)


def _hold_sessions_with_unfinished_tasks(
    deadline_client: BaseClient,
    farm_id: str,
    queue_id: str,
    job_sessions: dict[str, list],
) -> _TaskRunHolds:
    """Holds back each session's taskRun actions from the first one whose task has not
    finished, since a session action can succeed before its task does. The checkpoint stores
    one completed index per session, so a session is handled up to its first held action and
    that action and the ones after it are listed again next run. Actions whose task finished
    without succeeding are dropped, and so are earlier attempts of a task that succeeded,
    whose output the latest attempt replaces and which may never have been uploaded. Actions
    that name no task can't be checked and are downloaded as before.

    Each session that is kept gets a "completedSessionActionIndex": the index of its last
    action before the first held one, counting dropped actions, so the checkpoint moves past
    them and they aren't checked again.
    """
    result = _TaskRunHolds()
    task_refs = {
        (job_id, task_run["stepId"], task_run["taskId"])
        for job_id, session_list in job_sessions.items()
        for session in session_list
        for session_action in session.get("sessionActions", [])
        if (task_run := session_action["definition"]["taskRun"]).get("taskId")
    }
    if not task_refs:
        return result

    def missing_permission(service_message: str) -> DeadlineOperationError:
        # The CLI prints only this message, so keep the service's reason (for example an
        # explicit deny) alongside the hint.
        return DeadlineOperationError(
            "sync-output needs the deadline:GetTask permission to check that tasks have"
            " finished before downloading their output. Add it to the credentials used for"
            f" this queue and run again.\n{service_message}"
        )

    # Tasks that come back with an error are absent here, so they hold their session.
    try:
        tasks, task_errors = batch_get(
            deadline=deadline_client,
            operation="batch_get_task",
            identifiers=[
                {
                    "farmId": farm_id,
                    "queueId": queue_id,
                    "jobId": job_id,
                    "stepId": step_id,
                    "taskId": task_id,
                }
                for job_id, step_id, task_id in sorted(task_refs)
            ],
            key_fn=lambda item: (item["jobId"], item["taskId"]),
            items_field="tasks",
            id_fields=("farmId", "queueId", "jobId", "stepId", "taskId"),
        )
    except ClientError as e:
        if e.response.get("Error", {}).get("Code") == "AccessDeniedException":
            raise missing_permission(str(e)) from e
        raise

    # Retrying wouldn't help without the permission, and every job would hit the retry cap.
    denied = next((e for e in task_errors if e.get("code") == "AccessDeniedException"), None)
    if denied is not None:
        raise missing_permission(f"BatchGetTask: {denied.get('message', '')}")

    for job_id, _, task_id in task_refs:
        task = tasks.get((job_id, task_id))
        if task is None or task.get("runStatus") != "SUCCEEDED":
            result.not_succeeded_task_ids.setdefault(job_id, set()).add(task_id)

    for job_id in list(job_sessions):
        kept_sessions = []
        for session in job_sessions[job_id]:
            session_actions = sorted(
                session.get("sessionActions", []), key=lambda action: action["sessionActionIndex"]
            )
            decisions: list[_SessionActionDecision] = []
            for session_action in session_actions:
                task_id = session_action["definition"]["taskRun"].get("taskId")
                if not task_id:
                    decision = _SessionActionDecision.DOWNLOAD
                elif (job_id, task_id) not in tasks:
                    result.unreadable_status_job_ids.add(job_id)
                    decision = _SessionActionDecision.HOLD
                else:
                    task = tasks[(job_id, task_id)]
                    decision = _decide_session_action(task.get("runStatus"))
                    latest = task.get("latestSessionActionId")
                    if (
                        decision == _SessionActionDecision.DOWNLOAD
                        and latest
                        and session_action["sessionActionId"] != latest
                    ):
                        decision = _SessionActionDecision.SKIP
                if decision == _SessionActionDecision.HOLD:
                    break
                decisions.append(decision)

            # Only the actions before the first held one are handled this run.
            handled = session_actions[: len(decisions)]
            if len(handled) < len(session_actions):
                result.held_session_count += 1
                if "endedAt" in session:
                    held = result.held_session_ended_timestamps
                    held[job_id] = min(held.get(job_id, session["endedAt"]), session["endedAt"])
            if not handled:
                continue

            for session_action in handled:
                task_id = session_action["definition"]["taskRun"].get("taskId")
                task = tasks.get((job_id, task_id)) if task_id else None
                if task is not None and task.get("runStatus") == "FAILED":
                    result.failed_task_ids.setdefault(job_id, set()).add(task_id)

            session["completedSessionActionIndex"] = handled[-1]["sessionActionIndex"]
            downloads = [
                session_action
                for session_action, decision in zip(handled, decisions)
                if decision == _SessionActionDecision.DOWNLOAD
            ]
            if downloads:
                session["sessionActions"] = downloads
            else:
                session.pop("sessionActions", None)
            kept_sessions.append(session)
        if kept_sessions:
            job_sessions[job_id] = kept_sessions
        else:
            del job_sessions[job_id]

    return result


def _get_job_sessions(
    boto3_session: boto3.Session,
    boto3_session_for_s3: boto3.Session,
    farm_id: str,
    queue: dict[str, Any],
    checkpoint_job_session_completed_indexes: dict[str, dict[str, int]],
    categorized_job_ids: CategorizedJobIds,
    checkpoint: IncrementalDownloadState,
    download_candidate_jobs: dict[str, dict[str, Any]],
    print_function_callback: Callable[[Any], None] = lambda msg: None,
    region: Optional[str] = None,
) -> tuple[dict[str, list], dict[str, set[str]], dict[str, set[str]], _TaskRunHolds]:
    """
    This function gets all the job sessions and session actions from the completed, added, and updated jobs.
    It uses the checkpoint's session_completed_indexes to filter out older session actions that are already downloaded.
    Sessions with a task that has not finished are left out; see _hold_sessions_with_unfinished_tasks.

    Returns a tuple of (job_sessions, farm_failed_task_ids, succeeded_task_ids, holds), where
    farm_failed_task_ids maps job_id -> set of task IDs that FAILED on the farm (produced no
    output to download), succeeded_task_ids maps job_id -> set of task IDs that SUCCEEDED
    (used to clear stale farm_failed entries written by a prior run), and holds describes the
    sessions left out because a task had not finished.

    Args:
        boto3_session: The boto3.Session for accessing AWS.
        boto3_session_for_s3: The boto3.Session to use for accessing S3.
        farm_id: The farm id for the operation.
        queue: The queue as returned by boto3 deadline.get_queue().
        checkpoint_job_session_completed_indexes: All the jobs' session action indexes loaded from the checkpoint.
            The value checkpoint_job_session_completed_indexes[job_id][session_id] is the session action index of
            the latest session action that is completed download.
        categorized_job_ids: The categorized job ids as returned by _categorize_jobs_in_checkpoint().
        checkpoint: The checkpoint for the incremental download.
        download_candidate_jobs: The result of a _get_download_candidate_jobs call, {job_id: job} where
            job is a result from a deadline.search_jobs() or deadline.get_job() call.
        print_function_callback: Callback for printing output to the terminal or log.
        region: The AWS region to scope the deadline client to. When None, the session's
            default region is used.

    Returns:
        Access a session action in the returned job_sessions with
            job_sessions[job_id][session_index]["sessionActions"][session_action_index]
        The returned structure looks like this:
        {
            "<job_id>": [
                {
                    "sessionId": "<session_id>",
                    ...,
                    "sessionActions": [
                        {
                            "sessionActionId": "<session_action_id>",
                            ...
                        },
                        ...
                    ]
                },
                ...
            ],
            ...
        }
    """
    fmt = _SyncOutputFormatter(print_function_callback)
    job_ids = categorized_job_ids.completed.union(categorized_job_ids.added).union(
        categorized_job_ids.updated
    )
    start_time = datetime.now(tz=timezone.utc)

    # The max timestamp of a downloaded session's endedAt provides a lower bound to filter sessions by.
    # This is tracked in the checkpoint.
    job_session_ended_timestamp: dict[str, datetime] = {
        job.job_id: job.session_ended_timestamp
        for job in checkpoint.jobs
        if job.session_ended_timestamp is not None
    }

    deadline = get_session_client(
        boto3_session, "deadline", region=region, client_config=_ADAPTIVE_RETRIES_CLIENT_CONFIG
    )
    job_sessions: dict[str, list] = {}

    # Retrieve all the sessions with some parallelism
    max_workers = SESSIONS_API_MAX_CONCURRENCY
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = []
        for job_id in job_ids:
            # Use the greater of the bootstrap command timestamp and the session ended timestamps
            # recorded in the checkpoint.
            saved_session_ended_timestamp = job_session_ended_timestamp.get(job_id)
            session_ended_threshold = saved_session_ended_timestamp
            if session_ended_threshold is None:
                session_ended_threshold = checkpoint.downloads_started_timestamp

            # For all jobs that are not brand new - i.e. completed, updated, and re-queued jobs -
            # use an eventual consistency window to accept a little extra. A brand new job is one
            # in the 'added' category with no previously saved session_ended_timestamp. A re-queued
            # job is also categorized as 'added' but carries a saved session_ended_timestamp from
            # when it was previously tracked, so it must still get the window to avoid missing
            # sessions near the re-queue boundary.
            is_brand_new_job = (
                job_id in categorized_job_ids.added and saved_session_ended_timestamp is None
            )
            if not is_brand_new_job:
                session_ended_threshold = session_ended_threshold - timedelta(
                    seconds=checkpoint.eventual_consistency_max_seconds
                )

            futures.append(
                executor.submit(
                    _retrieve_sessions_for_job,
                    deadline,
                    farm_id,
                    queue["queueId"],
                    job_id,
                    session_ended_threshold,
                    job_sessions,
                )
            )

        # surfaces any exceptions in the thread
        for future in concurrent.futures.as_completed(futures):
            future.result()

    duration = datetime.now(tz=timezone.utc) - start_time
    session_count = sum(len(session_list) for session_list in job_sessions.values())
    fmt.line(
        f"{_plural(session_count, 'session')} across {_plural(len(job_ids), 'job')}",
        duration,
    )

    start_time = datetime.now(tz=timezone.utc)

    # Retrieve all the session actions with some parallelism
    max_workers = SESSIONS_API_MAX_CONCURRENCY
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = []
        # Collect farm-failed task IDs per job across threads. Each worker collects into a
        # local set, then merges under a lock — dict/set mutation across threads needs it.
        farm_failed_task_ids: dict[str, set[str]] = {}
        # Tasks with a SUCCEEDED taskRun action, including actions downloaded on earlier runs.
        # The task itself may still be running or may have failed since; succeeded_task_ids
        # below is the checked version.
        succeeded_action_task_ids: dict[str, set[str]] = {}
        farm_failed_lock = threading.Lock()

        def _retrieve_and_collect(job_id: str, session: dict[str, Any]) -> None:
            local_failed: set[str] = set()
            local_succeeded: set[str] = set()
            _retrieve_session_actions_for_session(
                deadline,
                checkpoint_job_session_completed_indexes,
                farm_id,
                queue["queueId"],
                job_id,
                session,
                local_failed,
                local_succeeded,
            )
            if local_failed or local_succeeded:
                with farm_failed_lock:
                    if local_failed:
                        farm_failed_task_ids.setdefault(job_id, set()).update(local_failed)
                    if local_succeeded:
                        succeeded_action_task_ids.setdefault(job_id, set()).update(local_succeeded)

        for job_id, session_list in job_sessions.items():
            for session in session_list:
                futures.append(executor.submit(_retrieve_and_collect, job_id, session))
        # surfaces any exceptions in the thread
        for future in concurrent.futures.as_completed(futures):
            future.result()

    holds = _hold_sessions_with_unfinished_tasks(deadline, farm_id, queue["queueId"], job_sessions)
    # A SUCCEEDED session action does not mean its task succeeded, so only tasks that also
    # succeeded may clear a farm_failed entry.
    succeeded_task_ids: dict[str, set[str]] = {}
    for job_id, task_ids in succeeded_action_task_ids.items():
        checked = task_ids - holds.not_succeeded_task_ids.get(job_id, set())
        if checked:
            succeeded_task_ids[job_id] = checked

    retrieval_duration = datetime.now(tz=timezone.utc) - start_time
    if holds.held_session_count:
        fmt.line(
            f"{_plural(holds.held_session_count, 'session')} held until their tasks finish",
        )
    for job_id, task_ids in sorted(holds.failed_task_ids.items()):
        farm_failed_task_ids.setdefault(job_id, set()).update(task_ids)
        fmt.warning(
            f"{_job_label(job_id, download_candidate_jobs)}: skipped the output of"
            f" {_plural(len(task_ids), 'task')} that ended FAILED"
        )
    for job_id in sorted(holds.unreadable_status_job_ids):
        fmt.warning(
            f"{_job_label(job_id, download_candidate_jobs)}: could not read the status of"
            " some tasks, will retry the job next run"
        )

    start_time = datetime.now(tz=timezone.utc)

    _add_missing_output_manifests_to_job_sessions(
        boto3_session_for_s3, farm_id, queue, job_sessions, download_candidate_jobs
    )

    _filter_session_actions_without_manifests_from_job_sessions(
        job_sessions,
        download_candidate_jobs,
        print_function_callback,
    )

    # Counted after the prune so this agrees with the summary's task-runs row, which is
    # derived from the same session actions once the ones with no output are gone.
    fmt.line(
        _plural(
            sum(
                len(session.get("sessionActions", []))
                for session_list in job_sessions.values()
                for session in session_list
            ),
            "task run with output",
            "task runs with output",
        ),
        retrieval_duration,
    )

    duration = datetime.now(tz=timezone.utc) - start_time
    fmt.line("manifest S3 keys populated", duration)

    # A FAILED taskRun action is reported by the API indefinitely — even after the task is
    # requeued and SUCCEEDED. Remove any task that has a SUCCEEDED action in this same run so
    # a stale farm_failed does not overwrite a task whose output has since arrived on disk.
    for job_id, s_ids in succeeded_task_ids.items():
        if job_id in farm_failed_task_ids:
            farm_failed_task_ids[job_id] -= s_ids
            if not farm_failed_task_ids[job_id]:
                del farm_failed_task_ids[job_id]

    return job_sessions, farm_failed_task_ids, succeeded_task_ids, holds


def _get_storage_profiles(
    deadline: BaseClient,
    farm_id: str,
    queue: dict[str, Any],
    job_sessions: dict[str, list],
    checkpoint: IncrementalDownloadState,
    download_candidate_jobs: dict[str, dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    """
    Retrieves all the needed storage profiles. To call this function,
    checkpoint.local_storage_profile_id must be set.

    Args:
        deadline: An AWS client for calling deadline APIs.
        farm_id: The farm id for the operation.
        queue: The queue as returned by boto3 deadline.get_queue().
        checkpoint: The checkpoint for the incremental download.
        job_sessions: Contains each job's sessions and session actions, structured as job_sessions[job_id][session_index]["sessionActions"][session_action_index].
                      See the function _get_job_sessions for more details.
        download_candidate_jobs: The result of a _get_download_candidate_jobs call, {job_id: job} where
            job is a result from a deadline.search_jobs() or deadline.get_job() call.
    """
    if checkpoint.local_storage_profile_id is None:
        raise ValueError("The checkpoint local storage profile id must be set.")

    # Collect all the storage profile ids
    storage_profile_ids: set[str] = {checkpoint.local_storage_profile_id}
    for job_id in job_sessions.keys():
        storage_profile_ids.add(download_candidate_jobs[job_id]["storageProfileId"])

    # Load all the storage profiles from Deadline Cloud
    storage_profiles = {
        storage_profile_id: deadline.get_storage_profile_for_queue(
            farmId=farm_id,
            queueId=queue["queueId"],
            storageProfileId=storage_profile_id,
        )
        for storage_profile_id in storage_profile_ids
    }

    return storage_profiles


def _create_path_mapping_rule_appliers(
    storage_profiles: dict[str, dict[str, Any]],
    checkpoint: IncrementalDownloadState,
    download_candidate_jobs: dict[str, dict[str, Any]],
    print_function_callback: Callable[[Any], None] = lambda msg: None,
) -> dict[str, Optional[_PathMappingRuleApplier]]:
    """
    Retrieves all the needed storage profiles and constructs path mapping rule applies for them.
    To call this function, checkpoint.local_storage_profile_id must be set.

    Args:
        storage_profiles: A mapping from storage profile id to the storage profile as returned by boto3 deadline.get_storage_profile_for_queue.
        checkpoint: The checkpoint for the incremental download.
        job_sessions: Contains each job's sessions and session actions, structured as job_sessions[job_id][session_index]["sessionActions"][session_action_index].
                      See the function _get_job_sessions for more details.
        download_candidate_jobs: The result of a _get_download_candidate_jobs call, {job_id: job} where
            job is a result from a deadline.search_jobs() or deadline.get_job() call.
        print_function_callback: Callback for printing output to the terminal or log.
    """
    if checkpoint.local_storage_profile_id is None:
        raise ValueError("The checkpoint local storage profile id must be set.")

    path_mapping_rule_appliers: dict[str, Optional[_PathMappingRuleApplier]] = {}

    fmt = _SyncOutputFormatter(print_function_callback)

    # Create a path mapping rule applier for each storage profile
    local_storage_profile = storage_profiles[checkpoint.local_storage_profile_id]
    local_storage_profile_name = local_storage_profile["displayName"]
    unmapped_job_count = len(
        [
            job
            for job in download_candidate_jobs.values()
            if job.get("storageProfileId") == checkpoint.local_storage_profile_id
        ]
    )
    fmt.section("Path mapping")
    fmt.line(
        f"{_plural(unmapped_job_count, 'job')} on the local storage profile"
        f" {local_storage_profile_name}, downloading to their original paths"
    )
    for storage_profile_id, storage_profile in storage_profiles.items():
        storage_profile_name = storage_profile["displayName"]
        if storage_profile_id == checkpoint.local_storage_profile_id:
            path_mapping_rule_appliers[storage_profile_id] = None
        else:
            rules = _generate_path_mapping_rules(storage_profile, local_storage_profile)
            path_mapping_rule_appliers[storage_profile_id] = _PathMappingRuleApplier(rules)

            # Print the path mapping rules for each source storage profile
            job_count = len(
                [
                    job
                    for job in download_candidate_jobs.values()
                    if job.get("storageProfileId") == storage_profile_id
                ]
            )
            if rules:
                fmt.line(
                    f"{_plural(job_count, 'job')} on {storage_profile_name}"
                    f" ({storage_profile['osFamily']}) -> {local_storage_profile_name}"
                    f" ({local_storage_profile['osFamily']})"
                )
                for rule in rules:
                    fmt.detail(
                        f"{_format_path(rule.source_path)} -> {_format_path(rule.destination_path)}"
                    )
            else:
                fmt.warning(
                    f"{_plural(job_count, 'job')} on {storage_profile_name} have no mapping:"
                    f" it shares no file system location names with {local_storage_profile_name}"
                )
    return path_mapping_rule_appliers


def _add_missing_output_manifests_to_job_sessions(
    boto3_session_for_s3: boto3.Session,
    farm_id: str,
    queue: dict[str, Any],
    job_sessions: dict[str, list],
    download_candidate_jobs: dict[str, dict[str, Any]],
):
    """
    Args:
        boto3_session_for_s3: The boto3.Session to use for accessing S3.
        farm_id: The farm id for the operation.
        queue: The queue as returned by boto3 deadline.get_queue().
        job_sessions: Contains each job's sessions and session actions, structured as job_sessions[job_id][session_index]["sessionActions"][session_action_index].
                      See the function _get_job_sessions for more details.
        download_candidate_jobs: The result of a _get_download_candidate_jobs call, {job_id: job} where
            job is a result from a deadline.search_jobs() or deadline.get_job() call.
    """
    for job_id, session_list in job_sessions.items():
        job = download_candidate_jobs[job_id]
        session_action_list = [
            session_action
            for session in session_list
            for session_action in session.get("sessionActions", [])
        ]
        _add_output_manifests_from_s3(
            farm_id, queue, job, boto3_session_for_s3, session_action_list
        )


def _filter_session_actions_without_manifests_from_job_sessions(
    job_sessions: dict[str, list],
    download_candidate_jobs: dict[str, dict[str, Any]],
    print_function_callback: Callable[[Any], None] = lambda msg: None,
):
    """
    Modify job_sessions in place to filter out any session actions that lack any output manifests.
    Print a warning message for any job that had a session action like this.

    Args:
        job_sessions: Contains each job's sessions and session actions, structured as job_sessions[job_id][session_index]["sessionActions"][session_action_index].
                      See the function _get_job_sessions for more details.
        download_candidate_jobs: The result of a _get_download_candidate_jobs call, {job_id: job} where
            job is a result from a deadline.search_jobs() or deadline.get_job() call.
        print_function_callback: Callback for printing output to the terminal or log.
    """
    for job_id, session_list in job_sessions.items():
        job = download_candidate_jobs[job_id]
        total_count = 0
        filtered_count = 0
        for session in session_list:
            total_count += len(session.get("sessionActions", []))
            # Filter out session actions with no manifest files
            filtered_session_action_list = [
                session_action
                for session_action in session.get("sessionActions", [])
                if any(item != {} for item in session_action.get("manifests", []))
            ]
            filtered_count += len(filtered_session_action_list)
            if total_count != filtered_count:
                session["sessionActions"] = filtered_session_action_list
        if total_count != filtered_count:
            fmt = _SyncOutputFormatter(print_function_callback)
            fmt.warning(
                f"{job['name']} ({job_id}) ran {total_count - filtered_count}/{total_count}"
                " task runs with no output"
            )
            fmt.detail(
                "these steps may only validate, or save results elsewhere such as a shared"
                " file system or S3",
            )


def _update_checkpoint_jobs_list(
    checkpoint: IncrementalDownloadState,
    download_candidate_jobs: dict[str, dict[str, Any]],
    categorized_job_ids: CategorizedJobIds,
    job_sessions: dict[str, list],
    held_session_ended_timestamps: Optional[dict[str, datetime]] = None,
):
    """
    Update the jobs list in the checkpoint object.

    Args:
        checkpoint: The checkpoint for the incremental download.
        download_candidate_jobs: The result of a _get_download_candidate_jobs call, {job_id: job} where
            job is a result from a deadline.search_jobs() or deadline.get_job() call.
        categorized_job_ids: The categorized job ids as returned by _categorize_jobs_in_checkpoint().
        job_sessions: Contains each job's sessions and session actions, structured as job_sessions[job_id][session_index]["sessionActions"][session_action_index].
                      See the function _get_job_sessions for more details.
        held_session_ended_timestamps: {job_id: earliest endedAt of its held sessions}. A job's
            saved session_ended_timestamp is kept at or below it so the next run lists those
            sessions again.
    """
    updated_jobs: list[IncrementalDownloadJob] = []

    # Produce the session_ended_timestamp for all the job ids. Start
    # with the values from the previous checkpoint, and then overwrite
    # them from job_sessions
    job_session_ended_timestamps: dict[str, Optional[datetime]] = {
        job.job_id: job.session_ended_timestamp
        for job in checkpoint.jobs
        if job.session_ended_timestamp is not None
    }
    for job_id, session_list in job_sessions.items():
        # Seed with the value carried over from the previous checkpoint so that a job whose
        # current sessions are all still running (no endedAt yet) keeps its saved timestamp
        # instead of having it overwritten with None.
        max_session_ended_timestamp = job_session_ended_timestamps.get(job_id)
        for session in session_list:
            if "endedAt" in session:
                if max_session_ended_timestamp is None:
                    max_session_ended_timestamp = session["endedAt"]
                else:
                    max_session_ended_timestamp = max(
                        max_session_ended_timestamp, session["endedAt"]
                    )
        job_session_ended_timestamps[job_id] = max_session_ended_timestamp
    for job_id, held_ended_timestamp in (held_session_ended_timestamps or {}).items():
        saved_timestamp = job_session_ended_timestamps.get(job_id)
        if saved_timestamp is not None and saved_timestamp > held_ended_timestamp:
            job_session_ended_timestamps[job_id] = held_ended_timestamp

    # Produce the session_completed_indexes for all the job ids. Start
    # with the values from the previous checkpoint, then overwrite
    # them from job_sessions.
    job_session_completed_indexes: dict[str, dict[str, int]] = {
        job.job_id: job.session_completed_indexes for job in checkpoint.jobs
    }
    for job_id, session_list in job_sessions.items():
        for session in session_list:
            session_actions = session.get("sessionActions", [])
            # Set when tasks were checked: it also counts actions that were not downloaded.
            completed_index = session.get("completedSessionActionIndex")
            if completed_index is None and session_actions:
                completed_index = max(
                    session_action["sessionActionIndex"] for session_action in session_actions
                )
            if completed_index is not None:
                job_session_completed_indexes.setdefault(job_id, {})[session["sessionId"]] = (
                    completed_index
                )

    # These categories keep the download_candidate_jobs job as is.
    for job_id in (
        categorized_job_ids.added | categorized_job_ids.updated | categorized_job_ids.unchanged
    ):
        updated_jobs.append(
            IncrementalDownloadJob(
                download_candidate_jobs[job_id],
                job_session_ended_timestamps.get(job_id),
                job_session_completed_indexes.get(job_id, {}),
            )
        )
    # This category keeps a signal that it has no job attachments to process by having an attachments field with None in it
    for job_id in categorized_job_ids.attachments_free:
        updated_jobs.append(
            IncrementalDownloadJob(
                {
                    "jobId": job_id,
                    "name": download_candidate_jobs[job_id]["name"],
                    "attachments": None,
                },
                None,
                {},
            )
        )
    # This category keeps a signal that it is missing a storage profile by populating the attachments but
    # having a storageProfileId field with None in it. By keeping the attachments in the checkpoint, someone
    # inspecting the checkpoint to understand what's happening can get an idea about the paths for the job
    # and diagnose problems quicker.
    for job_id in categorized_job_ids.missing_storage_profile:
        updated_jobs.append(
            IncrementalDownloadJob(
                {
                    "jobId": job_id,
                    "name": download_candidate_jobs[job_id]["name"],
                    "attachments": download_candidate_jobs[job_id]["attachments"],
                    "storageProfileId": None,
                },
                None,
                {},
            )
        )
    # Keep completed jobs around until they become inactive
    for job_id in categorized_job_ids.completed:
        updated_jobs.append(
            IncrementalDownloadJob(
                download_candidate_jobs[job_id],
                job_session_ended_timestamps.get(job_id),
                job_session_completed_indexes.get(job_id, {}),
            )
        )
    # When a job becomes inactive, keep it around in minimal form when it has a session_ended_timestamp.
    # This is necessary for the case where a completed job gets requeued later. We can't tell
    # that it was requeued from the deadline.search_jobs query, so we hold this metadata in the checkpoint.
    for job_id in categorized_job_ids.inactive:
        session_ended_timestamp = job_session_ended_timestamps.get(job_id)
        if session_ended_timestamp is not None:
            updated_jobs.append(
                IncrementalDownloadJob({"jobId": job_id}, session_ended_timestamp, {})
            )

    checkpoint.jobs = updated_jobs


@api.record_function_latency_telemetry_event()
def _incremental_output_download(
    farm_id: str,
    queue: dict[str, Any],
    boto3_session: boto3.Session,
    checkpoint: IncrementalDownloadState,
    file_conflict_resolution: FileConflictResolution,
    checkpoint_dir: str,
    config: Optional[ConfigParser] = None,
    print_function_callback: Callable[[Any], None] = lambda msg: None,
    *,
    dry_run: bool = False,
) -> tuple[
    IncrementalDownloadState,
    CategorizedJobIds,
    dict[str, dict[str, Any]],
    dict[str, dict[str, Any]],
    dict[str, dict[str, dict[str, Any]]],
    dict[str, set[str]],
    dict[str, Any],
]:
    """
    This function downloads all the task run outputs from the specified queue, that have become
    available since the last time the function was called. The checkpoint object
    keeps track of all state needed to keep track of what needs to be downloaded.

    Pre-condition: The input checkpoint holds all information needed to understand the state of downloads
        completed up to the timestamp checkpoint.downloads_completed_timestamp. See the documentation
        in the IncrementalDownloadState to understand the invariants of the checkpoint.

    Post-condition: The output checkpoint has an updated checkpoint.downloads_completed_timestamp,
        all downloads were performed up to at least this timestamp, and the checkpoint data
        is updated to satisfy the next call's pre-condition.

    Args:
        farm_id: The farm id for the operation.
        queue: The queue as returned by boto3 deadline.get_queue().
        boto3_session: The boto3.Session for accessing AWS.
        checkpoint: The checkpoint for the incremental download.
        config: Optional, a Deadline Cloud configuration as loaded from config_file.read_config().
        print_function_callback: Callback for printing output to the terminal or log.
        dry_run: If True, the operation will print out information but not perform any data downloads.

    Returns:
        A tuple of (updated checkpoint, categorized job IDs, download candidate jobs dict,
        per-job download results, per-task download results, per-job succeeded task IDs,
        run statistics).
    """
    durations = IncrementalOutputDownloadLatencies()
    fmt = _SyncOutputFormatter(print_function_callback)
    # Operations here are within a single farm, so scope the deadline client to that
    # farm's region. _resolve_region returns None when nothing is configured, preserving
    # the session's default-region behavior.
    region = _resolve_region(config=config, farm_id=farm_id)
    deadline = get_session_client(
        boto3_session, "deadline", region=region, client_config=_ADAPTIVE_RETRIES_CLIENT_CONFIG
    )

    # When this function is done, we will be confident that downloads are complete up to
    # new_completed_timestamp. We subtract a duration from now() that gives a generous amount of
    # time for the deadline:SearchJobs API's eventual consistency to converge.
    current_timestamp = datetime.now(timezone.utc)
    new_completed_timestamp = max(
        checkpoint.downloads_started_timestamp,
        current_timestamp - timedelta(seconds=checkpoint.eventual_consistency_max_seconds),
    )

    # The queue role is used for accessing S3
    boto3_session_for_s3 = api.get_queue_user_boto3_session(
        deadline=deadline,
        config=config,
        farm_id=farm_id,
        queue_id=queue["queueId"],
        queue_display_name=queue["displayName"],
    )

    update_length = current_timestamp - checkpoint.downloads_completed_timestamp
    eventual_consistency_delta = timedelta(seconds=checkpoint.eventual_consistency_max_seconds)
    if update_length > eventual_consistency_delta:
        length = (
            f"{_format_duration(update_length - eventual_consistency_delta)}"
            f" + {_format_duration(eventual_consistency_delta)} eventual consistency allowance"
        )
    else:
        # Immediately after bootstrapping, this length will be shorter than the eventual consistency window
        length = _format_duration(update_length)
    fmt.field(
        "window",
        f"{_format_interval(checkpoint.downloads_completed_timestamp, current_timestamp)}"
        f" ({length})",
    )

    # Save all the jobs' session action indexes from the checkpoint, before we update the checkpoint's jobs list
    checkpoint_job_session_completed_indexes: dict[str, dict[str, int]] = {
        job.job_id: job.session_completed_indexes for job in checkpoint.jobs
    }

    # Load failed jobs tracker — tracks jobs that failed in previous runs so the global
    # timestamp can advance freely while still retrying failed jobs individually.
    queue_id = queue["queueId"]
    storage_profile_key = checkpoint.local_storage_profile_id or "ignore-storage-profiles"
    failed_jobs_file = os.path.join(
        checkpoint_dir, f"{queue_id}_{storage_profile_key}_failed_jobs.json"
    )
    failed_jobs_tracker = _FailedJobsTracker(failed_jobs_file)

    # Call deadline:SearchJobs to get a set of jobs that includes every job with downloads available.
    fmt.section("Deadline Cloud")
    start_t = time.perf_counter_ns()
    download_candidate_jobs: dict[str, dict[str, Any]] = _get_download_candidate_jobs(
        boto3_session,
        farm_id,
        queue_id,
        checkpoint.downloads_completed_timestamp,
        print_function_callback,
        region=region,
    )
    durations._get_download_candidate_jobs = time.perf_counter_ns() - start_t

    # Inject previously failed jobs that fell outside the timestamp window
    previously_failed_job_ids = failed_jobs_tracker.get_tracked_job_ids()
    if previously_failed_job_ids:
        fmt.line(f"retrying {_plural(len(previously_failed_job_ids), 'previously failed job')}")
        jobs_not_found: set[str] = set()
        job_ids_to_fetch = sorted(previously_failed_job_ids - download_candidate_jobs.keys())
        try:
            fetched_jobs, fetch_errors = _batch_get_jobs(
                deadline, farm_id, queue_id, job_ids_to_fetch
            )
        except (ClientError, BotoCoreError) as e:
            # Leave every job in the tracker; a failure to fetch is not a download attempt.
            fmt.warning(f"could not fetch previously failed jobs, retrying next run: {e}")
            fetched_jobs, fetch_errors = {}, {}
        for job_id, job in fetched_jobs.items():
            injected_job = _datetimes_to_str(job)
            # Normalize the attachments/storageProfileId keys so downstream
            # categorization can index them directly (and skip a redundant fetch).
            injected_job.setdefault("attachments", job.get("attachments"))
            injected_job.setdefault("storageProfileId", job.get("storageProfileId"))
            download_candidate_jobs[job_id] = injected_job
        for job_id, error in fetch_errors.items():
            # Only a deleted job stops being retried. Other errors are transient.
            if error.get("code") == _JOB_NOT_FOUND_CODE:
                jobs_not_found.add(job_id)
        if jobs_not_found:
            failed_jobs_tracker.record_successes(jobs_not_found)
            if not dry_run:
                failed_jobs_tracker.save()

    # Remove abandoned jobs (hit retry cap) from download candidates so they are not
    # re-queued even when rediscovered via the timestamp window.
    abandoned_job_ids = {
        job_id
        for job_id in list(download_candidate_jobs.keys())
        if failed_jobs_tracker.is_abandoned(job_id)
    }
    for job_id in abandoned_job_ids:
        del download_candidate_jobs[job_id]

    # Compare the download candidates with the previously saved checkpoint state to categorize the jobs
    start_t = time.perf_counter_ns()
    categorized_job_ids: CategorizedJobIds = _categorize_jobs_in_checkpoint(
        boto3_session,
        farm_id,
        queue["queueId"],
        checkpoint,
        download_candidate_jobs,
        new_completed_timestamp,
        print_function_callback,
        region=region,
    )
    durations._categorize_jobs_in_checkpoint = time.perf_counter_ns() - start_t

    # All the completed, added, and updated jobs might have downloads available. Retrieve the sessions for these jobs.
    start_t = time.perf_counter_ns()
    (
        job_sessions,
        farm_failed_task_ids,
        succeeded_task_ids,
        holds,
    ) = _get_job_sessions(
        boto3_session,
        boto3_session_for_s3,
        farm_id,
        queue,
        checkpoint_job_session_completed_indexes,
        categorized_job_ids,
        checkpoint,
        download_candidate_jobs,
        print_function_callback,
        region=region,
    )
    durations._get_job_sessions = time.perf_counter_ns() - start_t

    # If storage profiles are being used, get them and construct all the path mapping rules
    storage_profiles: dict[str, dict[str, Any]] = {}
    path_mapping_rule_appliers: dict[str, Optional[_PathMappingRuleApplier]] = {}
    if checkpoint.local_storage_profile_id:
        start_t = time.perf_counter_ns()
        storage_profiles = _get_storage_profiles(
            deadline, farm_id, queue, job_sessions, checkpoint, download_candidate_jobs
        )
        path_mapping_rule_appliers = _create_path_mapping_rule_appliers(
            storage_profiles,
            checkpoint,
            download_candidate_jobs,
            print_function_callback,
        )
        durations.path_mapping = time.perf_counter_ns() - start_t

    # Use the information collected so far to update the jobs list in checkpoint
    start_t = time.perf_counter_ns()
    _update_checkpoint_jobs_list(
        checkpoint,
        download_candidate_jobs,
        categorized_job_ids,
        job_sessions,
        holds.held_session_ended_timestamps,
    )
    durations._update_checkpoint_jobs_list = time.perf_counter_ns() - start_t

    fmt.section("Download")
    start_t = time.perf_counter_ns()
    unmapped_paths: dict[str, list[str]] = {}
    # The callback is suppressed because this helper's only output is a thread count and a
    # raw timedelta; the equivalent step line is emitted below in this command's own format.
    # Manifests S3 reports as not found or forbidden are skipped; their jobs are retried like
    # failed downloads, so one bad manifest doesn't fail the run.
    downloaded_manifests, skipped_manifests = _download_all_manifests_with_absolute_paths(
        queue,
        download_candidate_jobs,
        job_sessions,
        path_mapping_rule_appliers,
        unmapped_paths,
        boto3_session_for_s3,
        lambda msg: None,
        skip_missing_manifests=True,
    )
    durations._download_all_manifests_with_absolute_paths = time.perf_counter_ns() - start_t
    if downloaded_manifests:
        fmt.line(
            _plural(len(downloaded_manifests), "asset manifest"),
            durations._download_all_manifests_with_absolute_paths / 1_000_000_000,
        )
    # job_id -> why its output manifest couldn't be downloaded
    missing_manifest_reasons = _missing_manifest_reasons(skipped_manifests)
    for job_id, reason in sorted(missing_manifest_reasons.items()):
        fmt.warning(
            f"{_job_label(job_id, download_candidate_jobs)}: {reason}, will retry the job next run"
        )

    # Print warning messages about all the output paths that will not be downloaded due to lack of path mapping.
    if unmapped_paths:
        fmt.warning("unmapped output paths, these files will not be downloaded")
        for job_id, unmapped_path_list in unmapped_paths.items():
            storage_profile = storage_profiles.get(
                download_candidate_jobs[job_id].get("storageProfileId", "")
            )
            note = (
                f"storage profile {storage_profile['displayName']}"
                f" ({storage_profile['storageProfileId']})"
                if storage_profile is not None
                else None
            )
            fmt.entry("UNMAPPED", download_candidate_jobs[job_id]["name"], note=note)
            fmt.entry_detail(job_id)
            path_format = (
                PathFormat.WINDOWS
                if storage_profile is not None
                and storage_profile["osFamily"] == StorageProfileOperatingSystemFamily.WINDOWS.value
                else PathFormat.POSIX
            )
            paths_summary = summarize_path_list(
                unmapped_path_list, max_entries=30, path_format=path_format
            )
            for summary_line in paths_summary.splitlines():
                fmt.entry_detail(summary_line)

    # Build per-job and per-task file mappings from the downloaded manifests.
    job_manifest_paths: dict[str, list[BaseManifestPath]] = {}
    # job_id -> task_id -> [files]: used for per-task download tracking
    job_task_manifest_paths: dict[str, dict[str, list[BaseManifestPath]]] = {}
    # job_id -> task_id -> [file_paths]: every path originally attributed to each task. Unlike
    # job_task_manifest_paths this keeps the paths a newer job took ownership of, so a losing job
    # can still report its filesystem-derived status in the deduped-job block below. Built as
    # dict keys (an ordered set) to dedup a file that reappears across manifests via task retry.
    task_file_paths: dict[str, dict[str, dict[str, None]]] = {}
    # Visit manifests oldest-to-newest by their S3 LastModified timestamp so the last write of
    # any shared path wins.
    # normcased destination path -> the (job, task) that wrote it last. Overwriting the key IS
    # the dedup rule: exactly one job and one task owns each path, so a path emitted by several
    # manifests — a task retry, a requeue under a new task, or two jobs sharing an output path —
    # is downloaded once and counted once. Without this, parallel threads could write the same
    # path simultaneously and corrupt it under OVERWRITE. Because we iterate oldest-to-newest,
    # the surviving owner is the newest writer. Content correctness is unaffected: jobs sharing
    # a path render the same bytes, so only the job_id credited in the status file differs, and
    # a job that loses a path still reports accurate status via the filesystem check below.
    path_owner: dict[str, tuple[str, Optional[str], BaseManifestPath]] = {}
    for downloaded in sorted(downloaded_manifests, key=lambda item: item.last_modified):
        job_id = downloaded.job_id
        task_id = _extract_task_id_from_s3_key(downloaded.manifest_s3_key)
        for manifest_path in downloaded.manifest.paths:
            path_owner[os.path.normcase(manifest_path.path)] = (job_id, task_id, manifest_path)
            if task_id:
                task_file_paths.setdefault(job_id, {}).setdefault(task_id, {})[
                    manifest_path.path
                ] = None
    for job_id, task_id, manifest_path in path_owner.values():
        job_manifest_paths.setdefault(job_id, []).append(manifest_path)
        if task_id:
            job_task_manifest_paths.setdefault(job_id, {}).setdefault(task_id, []).append(
                manifest_path
            )

    all_task_file_paths: dict[str, dict[str, list[str]]] = {
        job_id: {task_id: list(paths) for task_id, paths in task_map.items()}
        for job_id, task_map in task_file_paths.items()
    }

    # Print a summary of all the paths before starting the download
    all_manifest_paths = [path for paths in job_manifest_paths.values() for path in paths]
    local_path_list = [manifest_path.path for manifest_path in all_manifest_paths]
    file_size_by_path = {
        manifest_path.path: manifest_path.size for manifest_path in all_manifest_paths
    }
    total_bytes = sum(manifest_path.size for manifest_path in all_manifest_paths)
    if local_path_list:
        fmt.line(
            f"{_plural(len(local_path_list), 'file')},"
            f" {human_readable_file_size(total_bytes)} to download"
        )
        paths_summary = summarize_path_list(
            local_path_list, total_size_by_path=file_size_by_path, max_entries=30
        )
        for summary_line in textwrap.indent(paths_summary, " " * 4).splitlines():
            fmt.detail(summary_line, indent=0)
    else:
        fmt.line("nothing new to download")

    # Everything above is buffered when the caller asked for a quiet run. This is the first
    # point where the outcome is known, so decide here whether the report is worth printing:
    # a scheduled downloader polls on a timer and most polls find nothing at all. Jobs that
    # were merely re-seen unchanged do not count as news; a problem always does.
    if (
        job_manifest_paths
        or categorized_job_ids.completed
        or categorized_job_ids.added
        or categorized_job_ids.updated
        or categorized_job_ids.inactive
        or categorized_job_ids.missing_storage_profile
        or categorized_job_ids.attachments_free
        or previously_failed_job_ids
        or fmt.had_problem
    ):
        fmt.flush()
    else:
        fmt.discard()

    # Download per-job with error isolation, running jobs in parallel to restore throughput.
    job_download_results: dict[str, dict[str, Any]] = {}
    # task_download_results: job_id -> task_id -> {total_files, downloaded_files, error_code, error_message, download_status?}
    # download_status is optional: absent means "derive from error_code"; "farm_failed" is set
    # explicitly for tasks that failed on the farm (no download was attempted).
    task_download_results: dict[str, dict[str, dict[str, Any]]] = {}

    if not dry_run:
        start_t = time.perf_counter_ns()
        start_time = datetime.now(tz=timezone.utc)

        # Pre-warm the S3 client so all threads hit the lru_cache and share one
        # pre-built client — avoids concurrent session.client() calls across threads.
        _get_s3_client(session=boto3_session_for_s3)

        print_lock = threading.Lock()

        def _download_job(job_id: str, job_files: list) -> dict[str, Any]:
            job_label = _job_label(job_id, download_candidate_jobs)
            with print_lock:
                fmt.detail(
                    f"{_job_label(job_id, download_candidate_jobs, with_id=False)}:"
                    f" downloading {_plural(len(job_files), 'file')}"
                )

            MIN_DELAY_BETWEEN_PRINTOUTS = 20

            def _make_progress_callback() -> Callable[[ProgressReportMetadata], bool]:
                # Fresh state per download call: the per-job loop below invokes one
                # download per task, and the 100%-printed latch must reset each time or
                # every task after the first would print no progress at all.
                last_call_time = time.time() - MIN_DELAY_BETWEEN_PRINTOUTS
                printed_100_percent = False

                def _update_download_progress(
                    download_metadata: ProgressReportMetadata,
                ) -> bool:
                    nonlocal last_call_time, printed_100_percent
                    if not printed_100_percent and download_metadata.progress == 100:
                        with print_lock:
                            fmt.detail(download_metadata.progressMessage, indent=6)
                        last_call_time = time.time()
                        printed_100_percent = True
                    elif (
                        not printed_100_percent
                        and time.time() - last_call_time > MIN_DELAY_BETWEEN_PRINTOUTS
                    ):
                        with print_lock:
                            fmt.detail(download_metadata.progressMessage, indent=6)
                        last_call_time = time.time()
                    return sigint_handler.continue_operation

                return _update_download_progress

            job_task_results: dict[str, dict[str, Any]] = {}
            job_error_code: Optional[str] = None
            job_error_message: Optional[str] = None

            task_map = job_task_manifest_paths.get(job_id, {})
            fallback_succeeded = False
            leftover_downloaded = 0
            leftover_failed = 0
            if task_map:
                # Per-task isolation: download each task independently so individual
                # task failures don't mark succeeded tasks as failed.
                for task_id, task_files in task_map.items():
                    try:
                        _download_manifest_paths(
                            task_files,
                            HashAlgorithm.XXH128,
                            queue,
                            boto3_session_for_s3,
                            file_conflict_resolution,
                            on_downloading_files=_make_progress_callback(),
                            # Suppressed: this helper's only output is a worker-thread count.
                            print_function_callback=lambda msg: None,
                        )
                        if not sigint_handler.continue_operation:
                            raise AssetSyncCancelledError("File download cancelled.")
                        job_task_results[task_id] = {
                            "total_files": len(task_files),
                            "downloaded_files": len(task_files),
                            "error_code": None,
                            "error_message": None,
                        }
                    except AssetSyncCancelledError:
                        raise
                    except Exception as e:
                        error_code = _classify_error(e)
                        with print_lock:
                            fmt.error(f"task {task_id} of job {job_label}: {e}", indent=4)
                        job_task_results[task_id] = {
                            "total_files": len(task_files),
                            "downloaded_files": sum(
                                1 for f in task_files if os.path.exists(f.path)
                            ),
                            "error_code": error_code,
                            "error_message": str(e),
                        }
                        if job_error_code is None:
                            job_error_code = error_code
                            job_error_message = str(e)

                # Some of a job's paths may not carry a step-/task- segment in their manifest key
                # (e.g. chunked-step manifests), so they were never attributed to a task and land
                # in job_files but never in task_map. Downloading only the per-task files would
                # silently skip them while the job still reports success and advances the
                # checkpoint — the files would never be retried. Download those leftovers too.
                task_owned = {
                    os.path.normcase(f.path) for files in task_map.values() for f in files
                }
                leftover_files = [
                    f for f in job_files if os.path.normcase(f.path) not in task_owned
                ]
                if leftover_files:
                    try:
                        _download_manifest_paths(
                            leftover_files,
                            HashAlgorithm.XXH128,
                            queue,
                            boto3_session_for_s3,
                            file_conflict_resolution,
                            on_downloading_files=_make_progress_callback(),
                            # Suppressed: this helper's only output is a worker-thread count.
                            print_function_callback=lambda msg: None,
                        )
                        if not sigint_handler.continue_operation:
                            raise AssetSyncCancelledError("File download cancelled.")
                        leftover_downloaded = len(leftover_files)
                    except AssetSyncCancelledError:
                        raise
                    except Exception as e:
                        error_code = _classify_error(e)
                        with print_lock:
                            fmt.error(f"unattributed files for {job_label}: {e}", indent=4)
                        leftover_downloaded = sum(
                            1 for f in leftover_files if os.path.exists(f.path)
                        )
                        leftover_failed = len(leftover_files) - leftover_downloaded
                        if job_error_code is None:
                            job_error_code = error_code
                            job_error_message = str(e)

            else:
                # No task attribution available — fall back to per-job download
                try:
                    _download_manifest_paths(
                        job_files,
                        HashAlgorithm.XXH128,
                        queue,
                        boto3_session_for_s3,
                        file_conflict_resolution,
                        on_downloading_files=_make_progress_callback(),
                        # Suppressed: this helper's only output is a worker-thread count.
                        print_function_callback=lambda msg: None,
                    )
                    if not sigint_handler.continue_operation:
                        raise AssetSyncCancelledError("File download cancelled.")
                    fallback_succeeded = True
                except AssetSyncCancelledError:
                    raise
                except Exception as e:
                    job_error_code = _classify_error(e)
                    job_error_message = str(e)
                    with print_lock:
                        fmt.error(f"{job_label}: {e}", indent=4)

            if job_task_results:
                # Per-task path: derive counts from task results directly to avoid
                # inconsistencies from len(job_files) vs sum of per-task file lists.
                # Add any non-task-attributed leftover paths downloaded above.
                downloaded_count = (
                    sum(r["downloaded_files"] for r in job_task_results.values())
                    + leftover_downloaded
                )
                failed_count = (
                    sum(
                        r["total_files"]
                        for r in job_task_results.values()
                        if r["error_code"] is not None
                    )
                    - sum(
                        r["downloaded_files"]
                        for r in job_task_results.values()
                        if r["error_code"] is not None
                    )
                    + leftover_failed
                )
            elif fallback_succeeded:
                # Fallback path success: all files downloaded, use exact count.
                downloaded_count = len(job_files)
                failed_count = 0
            else:
                # Fallback path failure: use filesystem check for partial progress.
                downloaded_count = sum(1 for f in job_files if os.path.exists(f.path))
                failed_count = len(job_files) - downloaded_count

            # Bytes actually written. On full success sum the manifest sizes directly; on any
            # failure an isolated task may have downloaded only some of its files, so consult the
            # filesystem so a partially-failed job's succeeded bytes are counted, not dropped.
            if job_error_code is None:
                downloaded_bytes = sum(f.size for f in job_files)
            else:
                downloaded_bytes = sum(f.size for f in job_files if os.path.exists(f.path))

            return {
                "total_files": len(job_files),
                "downloaded_files": downloaded_count,
                "downloaded_bytes": downloaded_bytes,
                "failed_files": failed_count,
                "error_code": job_error_code,
                "error_message": job_error_message,
                "task_results": job_task_results,
            }

        cancelled = False
        # Bound concurrency to avoid S3 throttling and socket exhaustion — each
        # _download_manifest_paths call has its own internal thread pool, so total
        # S3 fan-out is max_workers × per-call threads.
        with concurrent.futures.ThreadPoolExecutor(
            max_workers=SESSIONS_API_MAX_CONCURRENCY
        ) as executor:
            future_to_job = {
                executor.submit(_download_job, job_id, job_files): job_id
                for job_id, job_files in job_manifest_paths.items()
            }
            for future in concurrent.futures.as_completed(future_to_job):
                job_id = future_to_job[future]
                try:
                    result = future.result()
                    task_results = result.pop("task_results", {})
                    job_download_results[job_id] = result
                    if task_results:
                        task_download_results[job_id] = task_results
                except AssetSyncCancelledError:
                    cancelled = True
                    executor.shutdown(wait=False, cancel_futures=True)
                    break

        if cancelled:
            raise AssetSyncCancelledError("File download cancelled.")

        durations.download = time.perf_counter_ns() - start_t
        duration = datetime.now(tz=timezone.utc) - start_time
        downloaded_file_count = sum(
            r.get("downloaded_files", 0) for r in job_download_results.values()
        )
        failed_file_count = sum(r.get("failed_files", 0) for r in job_download_results.values())
        if not job_manifest_paths:
            pass  # "nothing new to download" was already reported above
        elif failed_file_count:
            fmt.line(
                f"downloaded {_plural(downloaded_file_count, 'file')}, {failed_file_count} failed",
                duration,
            )
        else:
            fmt.line(f"downloaded {_plural(downloaded_file_count, 'file')}", duration)
    elif job_manifest_paths:
        fmt.line("dry run, no files downloaded")

    # For jobs whose paths were entirely claimed by a newer job (cross-job dedup),
    # generate task results based on what's actually on disk. The winning job may have
    # partially failed, so we check the filesystem rather than assuming all downloaded.
    # When files are missing, reuse the winning job's error for the specific path (same
    # path, same root cause) so all jobs sharing a path show a consistent error. This
    # scales to mixed errors — each path maps to its own winning task's error.
    if not dry_run:
        # Build path -> (error_code, error_message) from every winning job's per-task results.
        # A path belongs to the winning job that downloaded it; that task's error explains
        # why the file is (or isn't) on disk.
        path_error_map: dict[str, tuple[Optional[str], Optional[str]]] = {}
        for win_job_id, win_task_results in task_download_results.items():
            win_task_paths = all_task_file_paths.get(win_job_id, {})
            for win_task_id, win_result in win_task_results.items():
                err_code = win_result.get("error_code")
                if err_code is not None:
                    for p in win_task_paths.get(win_task_id, []):
                        path_error_map[os.path.normcase(p)] = (
                            err_code,
                            win_result.get("error_message"),
                        )

        for job_id, task_paths_map in all_task_file_paths.items():
            if job_id not in job_download_results and job_id not in task_download_results:
                deduped_task_results: dict[str, dict[str, Any]] = {}
                for task_id, file_paths in task_paths_map.items():
                    on_disk = sum(1 for p in file_paths if os.path.exists(p))
                    if on_disk == len(file_paths):
                        deduped_task_results[task_id] = {
                            "total_files": len(file_paths),
                            "downloaded_files": len(file_paths),
                            "error_code": None,
                            "error_message": None,
                        }
                    else:
                        # Inherit the winning job's actual error for a missing path (could be
                        # PERMISSION_DENIED, DISK_FULL, NETWORK_ERROR, etc.). Fall back to
                        # UNKNOWN only when no winning job reported an error for this path —
                        # the file is missing but this run has no attempt explaining why.
                        err_code = "UNKNOWN"
                        err_msg = "Output files not found on disk"
                        for p in file_paths:
                            if not os.path.exists(p):
                                mapped = path_error_map.get(os.path.normcase(p))
                                if mapped is not None and mapped[0] is not None:
                                    err_code = mapped[0]
                                    err_msg = mapped[1] or err_msg
                                    break
                        deduped_task_results[task_id] = {
                            "total_files": len(file_paths),
                            "downloaded_files": on_disk,
                            "error_code": err_code,
                            "error_message": err_msg,
                        }
                task_download_results[job_id] = deduped_task_results

    # Record tasks that FAILED on the farm as "farm_failed" entries. These produced no output
    # to download, so they'd otherwise be absent from the status file — forcing the FE to rely
    # on live run-status data that flips on requeue. A stable file entry fixes that.
    # "farm_failed" (distinct from "failed", which is a download error) tells the artist the
    # render itself failed — a different cause and fix than a download failure. It's also
    # distinct from a task that succeeded with no output (those stay absent from the dict).
    # Skip a task if a real download result already exists for it this run.
    # Gated under not dry_run so dry runs don't mutate task_download_results, which is returned
    # and passed to write_download_status_file — that call is also skipped on dry runs, but
    # keeping the dict clean avoids confusion if callers inspect it on a dry run.
    if not dry_run:
        for job_id, task_ids in farm_failed_task_ids.items():
            job_task_results = task_download_results.setdefault(job_id, {})
            for task_id in task_ids:
                if task_id not in job_task_results:
                    job_task_results[task_id] = {
                        "total_files": 0,
                        "downloaded_files": 0,
                        "error_code": None,
                        "error_message": None,
                        "download_status": "farm_failed",
                    }

    # Synthesize job_download_results for deduped jobs so _determine_job_download_status
    # sees their file counts and errors. These jobs share output paths with the winning
    # job — their status reflects what's actually on disk.
    for job_id in list(task_download_results.keys()):
        if job_id not in job_download_results:
            task_results = task_download_results[job_id]
            total = sum(r["total_files"] for r in task_results.values())
            downloaded = sum(r["downloaded_files"] for r in task_results.values())
            any_error = next((r for r in task_results.values() if r.get("error_code")), None)
            job_download_results[job_id] = {
                "total_files": total,
                "downloaded_files": downloaded,
                # These paths were downloaded by (and counted under) the winning job, so the
                # run-level byte total must not count them again here.
                "downloaded_bytes": 0,
                "failed_files": total - downloaded,
                "error_code": any_error["error_code"] if any_error else None,
                "error_message": any_error["error_message"] if any_error else None,
            }

    # These jobs are retried like failed downloads: dropped from the checkpoint and tracked.
    retry_job_errors = {
        job_id: ("UNKNOWN", "the status of some tasks could not be read")
        for job_id in holds.unreadable_status_job_ids
    }
    retry_job_errors.update(
        {job_id: ("PATH_NOT_FOUND", reason) for job_id, reason in missing_manifest_reasons.items()}
    )
    for job_id, (error_code, error_message) in retry_job_errors.items():
        retry_result = job_download_results.setdefault(
            job_id,
            {
                "total_files": 0,
                "downloaded_files": 0,
                "downloaded_bytes": 0,
                "failed_files": 0,
                "error_code": None,
                "error_message": None,
            },
        )
        if retry_result["error_code"] is None:
            retry_result["error_code"] = error_code
            retry_result["error_message"] = error_message

    # Remove failed jobs from checkpoint so they're treated as new (added) next run.
    # Track them in the failed jobs file so they're retried even after the timestamp advances.
    failed_job_ids = {
        job_id
        for job_id, r in job_download_results.items()
        if job_id and r.get("error_code") is not None
    }
    succeeded_job_ids = {
        job_id
        for job_id, r in job_download_results.items()
        if job_id and r.get("error_code") is None
    }
    # Any previously-tracked job that was in this run's candidate set but produced no result
    # entry (e.g. deleted, attachments_free, missing storage profile, or all paths claimed by
    # cross-job dedup) should be cleared from the tracker — no retry needed.
    previously_failed_attempted = previously_failed_job_ids & set(download_candidate_jobs.keys())
    succeeded_job_ids |= previously_failed_attempted - failed_job_ids
    if failed_job_ids:
        checkpoint.jobs = [job for job in checkpoint.jobs if job.job_id not in failed_job_ids]
        failed_jobs_tracker.record_failures(failed_job_ids, print_function_callback)
    failed_jobs_tracker.record_successes(succeeded_job_ids)
    if not dry_run:
        failed_jobs_tracker.save()

    # Always advance the timestamp — failed jobs are tracked separately so they don't
    # pin the global window. This prevents a single stuck job from degrading the entire queue.
    checkpoint.downloads_completed_timestamp = new_completed_timestamp

    stats: dict[str, Any] = {
        "downloaded_session_actions": sum(
            len(session.get("sessionActions", []))
            for session_list in job_sessions.values()
            for session in session_list
        ),
        # On dry runs job_download_results is empty — fall back to job_manifest_paths so the
        # summary reports the count/size of files that would be downloaded (the preview value).
        # Restrict to jobs that actually owned a download this run (job_id in job_manifest_paths)
        # so deduped jobs — whose files were downloaded and counted under the winning job — are
        # not counted twice. Per-task isolation makes partial success normal, so we no longer gate
        # out a job that carries an error_code: a job where only one task failed still downloaded
        # its other tasks' files, and dropping the whole job would undercount those to zero.
        "downloaded_files": sum(
            r.get("downloaded_files", 0)
            for job_id, r in job_download_results.items()
            if job_id in job_manifest_paths
        )
        if not dry_run
        else sum(len(paths) for paths in job_manifest_paths.values()),
        # For a fully-successful job (error_code None) every path was downloaded — sum all sizes
        # without touching the filesystem. For a partially-failed job, count only the paths that
        # actually landed on disk so the byte total isn't dropped to zero (or over-counted).
        "downloaded_bytes": sum(
            r.get("downloaded_bytes", 0)
            for job_id, r in job_download_results.items()
            if job_id in job_manifest_paths
        )
        if not dry_run
        else sum(path.size for paths in job_manifest_paths.values() for path in paths),
        "jobs_with_downloads": {
            "completed": len(categorized_job_ids.completed),
            "added": len(categorized_job_ids.added),
            "updated": len(categorized_job_ids.updated),
        },
        "jobs_without_downloads": {
            "not_using_job_attachments": len(categorized_job_ids.attachments_free),
            "missing_storage_profile": len(categorized_job_ids.missing_storage_profile),
            "unchanged": len(categorized_job_ids.unchanged),
            "inactive": len(categorized_job_ids.inactive),
        },
        "unmapped_paths": len(unmapped_paths),
    }
    api.get_deadline_cloud_library_telemetry_client().record_event(
        event_type="com.amazon.rum.deadline.queue_sync_output_stats",
        event_details={
            "latencies": asdict(durations),
            "dry_run": dry_run,
            **stats,
        },
    )

    # Values the caller needs for its closing result line, added after the telemetry event so
    # they stay out of the metric payload.
    stats["window_summary"] = f"window {_format_duration(update_length)}"
    stats["checked_at"] = _format_timestamp(current_timestamp)

    if not fmt.suppressed:
        _print_summary(
            fmt,
            stats,
            dry_run,
            job_download_results,
            download_candidate_jobs,
            unmapped_paths,
            categorized_job_ids,
        )

    return (
        checkpoint,
        categorized_job_ids,
        download_candidate_jobs,
        job_download_results,
        task_download_results,
        succeeded_task_ids,
        stats,
    )


# Job wording follows the download status file's vocabulary (downloaded / in_progress /
# skipped / failed) so the terminal and the JSON report describe a job the same way.
_SKIP_REASON_LABELS = {
    "not_using_job_attachments": "no attachments",
    "missing_storage_profile": "missing storage profile",
    "unchanged": "unchanged",
}


def _print_summary(
    fmt: _SyncOutputFormatter,
    stats: dict[str, Any],
    dry_run: bool,
    job_download_results: dict[str, dict[str, Any]],
    download_candidate_jobs: dict[str, dict[str, Any]],
    unmapped_paths: dict[str, list[str]],
    categorized_job_ids: CategorizedJobIds,
) -> None:
    """Prints the closing summary block, including every job that failed this run."""
    fmt.section("Summary (dry run, nothing written to disk)" if dry_run else "Summary")
    fmt.summary_row(
        "files",
        f"{stats['downloaded_files']} downloaded"
        f", {human_readable_file_size(stats['downloaded_bytes'])}",
    )

    failures = {
        job_id: result
        for job_id, result in job_download_results.items()
        if result.get("error_code") is not None
    }
    # The synthetic "" bucket is listed under problems but is not a job, so it is kept out of
    # every count here. Failed ids come out of the category buckets so the row sums to the
    # number of jobs rather than counting a failed job under "downloaded" as well.
    failed_ids = {job_id for job_id in failures if job_id}
    downloaded = len(categorized_job_ids.completed - failed_ids)
    in_progress = len((categorized_job_ids.added | categorized_job_ids.updated) - failed_ids)

    job_parts = [f"{downloaded} downloaded"]
    if in_progress:
        job_parts.append(f"{in_progress} in progress")
    if categorized_job_ids.inactive:
        job_parts.append(f"{len(categorized_job_ids.inactive)} retired")
    if failed_ids:
        job_parts.append(f"{len(failed_ids)} failed")
    fmt.summary_row("jobs", ", ".join(job_parts))

    fmt.summary_row("task runs", str(stats["downloaded_session_actions"]))

    skipped = ", ".join(
        f"{count} {label}"
        for name, label in _SKIP_REASON_LABELS.items()
        if (count := stats["jobs_without_downloads"][name])
    )
    fmt.summary_row("skipped", skipped or "none")

    if unmapped_paths:
        fmt.summary_row("unmapped", f"{_plural(len(unmapped_paths), 'job')} with unmapped paths")

    # Repeat each failure here so an unattended run does not bury them mid-download.
    if failures:
        fmt.summary_row(
            "problems",
            _plural(len(failed_ids), "job") + " failed"
            if failed_ids
            else "download failed, no job could be identified",
        )
        for job_id, result in sorted(failures.items()):
            label = _job_label(job_id, download_candidate_jobs)
            fmt.summary_continuation(f"{result['error_code']:<18} {label}")
