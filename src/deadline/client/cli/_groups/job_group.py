# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

"""
All the `deadline job` commands.
"""

from __future__ import annotations
import json
from collections import Counter
import logging
from configparser import ConfigParser
from pathlib import Path
import os
import re
import sys
from typing import Callable, Iterator, Optional, Union
import datetime
from typing import Any
import textwrap

import click
from botocore.exceptions import ClientError

from ...api import (
    BatchCancelledError,
    BatchFuture,
    deadline_batch,
    error_code,
    error_message,
    gather_batch_results,
)
from ...api._session import _modified_logging_level, _resolve_region
from ....job_attachments.models import (
    FileConflictResolution,
    PathFormat,
)
from ....job_attachments._utils import (
    WINDOWS_MAX_PATH_LENGTH,
    _is_windows_long_path_registry_enabled,
)
from ....job_attachments.progress_tracker import (
    DownloadSummaryStatistics,
    ProgressReportMetadata,
)
from ....job_attachments.api import (
    human_readable_file_size,
    summarize_path_list,
)

from ... import api
from ...api._queue_settings import _job_attachment_settings_from_queue
from ...config import config_file
from ..._path_summary import common_ancestor
from ..._path_utils import is_absolute_path
from ...exceptions import DeadlineOperationError, DeadlineOperationTimedOut
from .._common import (
    _OUTPUT_FORMAT_HELP,
    _apply_cli_options_to_config,
    _cli_object_repr,
    _handle_error,
    _resolve_output_format,
    _suggest_resources_on_client_error,
)
from .._main import deadline as main
from ._sigint_handler import SigIntHandler
from .._prefetch import prefetch
from ...api._session import get_default_client_config
from .._timestamp_formatter import TimestampFormat, TimestampFormatter
from ._job_helpers import (
    _resolve_job_search,
    _print_job_details,
    _estimate_remaining_time,
)
from ._job_download_helpers import (
    JSON_MSG_TYPE_PROGRESS,
    MatchPathsBy,
    _download_mapped_manifests,
    _normalize_filters,
    _resolve_conflict_resolution,
    _resolve_storage_profiles,
    _transform_manifests_to_absolute_paths,
)
from ....job_attachments._path_mapping import (
    _generate_path_mapping_rules,
    _PathMappingRuleApplier,
)
from ....job_attachments.download import (
    InputDownloader,
    OutputDownloader,
    _BaseFilterableDownloader,
    filter_manifests,
    get_output_manifests_by_asset_root,
)
from ....job_attachments.models import (
    Attachments as JA_Attachments,
    ManifestProperties,
)

logger = logging.getLogger("deadline.client.cli")

JSON_MSG_TYPE_TITLE = "title"
JSON_MSG_TYPE_PRESUMMARY = "presummary"
JSON_MSG_TYPE_PATH = "path"
JSON_MSG_TYPE_PATHCONFIRM = "pathconfirm"
JSON_MSG_TYPE_SUMMARY = "summary"
JSON_MSG_TYPE_ERROR = "error"
JSON_MSG_TYPE_WARNING = "warning"


def _parse_session_action_id(session_action_id: str) -> str:
    """
    Parse a session action ID and extract the session ID.

    Session action ID format: sessionaction-{uuid}-{number}
    Session ID format: session-{uuid}

    Args:
        session_action_id: The session action ID to parse

    Returns:
        The derived session ID

    Raises:
        DeadlineOperationError: If the session action ID format is invalid
    """
    pattern = r"^sessionaction-([0-9a-f]{32})-\d+$"
    match = re.match(pattern, session_action_id)

    if not match:
        raise DeadlineOperationError(
            f"Invalid session action ID format: '{session_action_id}'. "
            f"Expected format: sessionaction-{{uuid}}-{{number}}"
        )

    uuid = match.group(1)
    session_id = f"session-{uuid}"

    return session_id


# Set up the signal handler for handling Ctrl + C interruptions.
sigint_handler = SigIntHandler()


@main.group(name="job")
@_handle_error
def cli_job():
    """
    Monitor and manage Deadline Cloud jobs in a queue.

    Use `deadline bundle submit` to create a job. Then use these commands
    to check status, read logs, wait for completion, download output,
    cancel, or requeue failed tasks.

    \b
    Learn more about [Deadline Cloud jobs](https://docs.aws.amazon.com/deadline-cloud/latest/userguide/deadline-cloud-jobs.html)
    """


@cli_job.command(name="list")
@click.option("--profile", help="The AWS profile to use.")
@click.option("--farm-id", help="The farm to use.")
@click.option("--region", help="The AWS region of the farm.")
@click.option("--queue-id", help="The queue to use.")
@click.option("--page-size", default=5, help="The number of jobs to load at a time.")
@click.option("--item-offset", default=0, help="The index of the job to start listing from.")
@_handle_error
def job_list(page_size, item_offset, **args):
    """
    Lists the Deadline Cloud jobs in the queue.

    \b
    Learn more about [Deadline Cloud jobs](https://docs.aws.amazon.com/deadline-cloud/latest/userguide/deadline-cloud-jobs.html)
    """
    # Get a temporary config object with the standard options handled
    config = _apply_cli_options_to_config(required_options={"farm_id", "queue_id"}, **args)

    farm_id = config_file.get_setting("defaults.farm_id", config=config)
    queue_id = config_file.get_setting("defaults.queue_id", config=config)

    deadline = api.get_boto3_client("deadline", config=config)
    try:
        response = deadline.search_jobs(
            farmId=farm_id,
            queueIds=[queue_id],
            itemOffset=item_offset,
            pageSize=page_size,
            sortExpressions=[{"fieldSort": {"name": "CREATED_AT", "sortOrder": "DESCENDING"}}],
        )
    except ClientError as exc:
        suggestion = _suggest_resources_on_client_error(
            exc, farm_id=farm_id, queue_id=queue_id, config=config
        )
        raise DeadlineOperationError(
            f"Failed to get Jobs from Deadline:\n{exc}{suggestion}"
        ) from exc

    total_results = response["totalResults"]

    # Select which fields to print and in which order
    name_field = "displayName"
    if len(response["jobs"]) and "name" in response["jobs"][0]:
        name_field = "name"
    structured_job_list = []
    for job in response["jobs"]:
        job_entry = {
            field: job.get(field, "")
            for field in [
                name_field,
                "jobId",
                "taskRunStatus",
                "startedAt",
                "endedAt",
                "createdBy",
                "createdAt",
            ]
        }
        est = _estimate_remaining_time(job)
        job_entry["estimatedTimeRemaining"] = est if est else "N/A"
        structured_job_list.append(job_entry)

    click.echo(
        f"Displaying {len(structured_job_list)} of {total_results} Jobs starting at {item_offset}"
    )
    click.echo()
    click.echo(_cli_object_repr(structured_job_list))


@cli_job.command(name="get")
@click.argument("search_term", required=False)
@click.option("--profile", help="The AWS profile to use.")
@click.option(
    "--farm-id",
    help="The farm to use. Defaults to the configured defaults.farm_id when omitted (see `deadline config`).",
)
@click.option("--region", help="The AWS region of the farm.")
@click.option(
    "--queue-id",
    help="The queue to use. Defaults to the configured defaults.queue_id when omitted.",
)
@click.option(
    "--job-id",
    help="The job to get (job-xxxx). Defaults to the configured defaults.job_id when omitted.",
)
@_handle_error
def job_get(search_term: Optional[str], **args):
    """
    Get the details of a Deadline Cloud job, or search for jobs with a search term.

    SEARCH_TERM can be a job ID (job-xxx) or a search string to find matching jobs.
    If exactly one job matches, shows full details. If multiple match, shows a summary list.
    If no arguments provided, shows the default job from config.

    \b
    Learn more about [Deadline Cloud jobs](https://docs.aws.amazon.com/deadline-cloud/latest/userguide/deadline-cloud-jobs.html)
    """
    # Check if search_term is actually a job ID
    if search_term and re.match(r"^job-[0-9a-f]{32}$", search_term):
        args["job_id"] = search_term
        search_term = None

    if search_term:
        # Search with term - don't require job_id
        config = _apply_cli_options_to_config(required_options={"farm_id", "queue_id"}, **args)
        found_job_id = _resolve_job_search(config, search_term)
        if found_job_id:
            _print_job_details(config, found_job_id)
    else:
        # Get job by ID (from arg or config default)
        config = _apply_cli_options_to_config(
            required_options={"farm_id", "queue_id", "job_id"}, **args
        )
        job_id = config_file.get_setting("defaults.job_id", config=config)
        if job_id is None:
            raise DeadlineOperationError("Missing job ID. Provide a job ID or search term.")
        _print_job_details(config, job_id)


@cli_job.command(name="cancel")
@click.option("--profile", help="The AWS profile to use.")
@click.option("--farm-id", help="The farm to use.")
@click.option("--region", help="The AWS region of the farm.")
@click.option("--queue-id", help="The queue to use.")
@click.option("--job-id", help="The job to cancel.")
@click.option(
    "--mark-as",
    type=click.Choice(["SUSPENDED", "CANCELED", "FAILED", "SUCCEEDED"], case_sensitive=False),
    default="CANCELED",
    help="The status to apply to all active tasks in the job.",
)
@click.option(
    "--yes",
    is_flag=True,
    help="Automatically accept any confirmation prompts",
)
@_handle_error
def job_cancel(mark_as: str, yes: bool, **args):
    """
    Cancel a Deadline Cloud job from running, optionally marking it with an
    alternative status such as SUSPENDED, SUCCEEDED or FAILED.

    \b
    Learn more about [Deadline Cloud jobs](https://docs.aws.amazon.com/deadline-cloud/latest/userguide/deadline-cloud-jobs.html)
    """
    # Get a temporary config object with the standard options handled
    config = _apply_cli_options_to_config(
        required_options={"farm_id", "queue_id", "job_id"}, **args
    )

    farm_id = config_file.get_setting("defaults.farm_id", config=config)
    queue_id = config_file.get_setting("defaults.queue_id", config=config)
    job_id = config_file.get_setting("defaults.job_id", config=config)

    mark_as = mark_as.upper()

    deadline = api.get_boto3_client("deadline", config=config)

    # Print a summary of the job to cancel
    try:
        job = deadline.get_job(farmId=farm_id, queueId=queue_id, jobId=job_id)
    except ClientError as exc:
        suggestion = _suggest_resources_on_client_error(
            exc, farm_id=farm_id, queue_id=queue_id, config=config
        )
        raise DeadlineOperationError(
            f"Failed to get Job from Deadline:\n{exc}{suggestion}"
        ) from exc
    # Remove the zero-count status counts
    job["taskRunStatusCounts"] = {
        name: count for name, count in job["taskRunStatusCounts"].items() if count != 0
    }
    # Filter the fields to a summary
    filtered_job = {
        field: job.get(field, "")
        for field in [
            "name",
            "jobId",
            "taskRunStatus",
            "taskRunStatusCounts",
            "startedAt",
            "endedAt",
            "createdBy",
            "createdAt",
        ]
    }
    click.echo(_cli_object_repr(filtered_job))

    # Ask for confirmation about canceling this job.
    if not (
        yes or config_file.str2bool(config_file.get_setting("settings.auto_accept", config=config))
    ):
        if mark_as == "CANCELED":
            cancel_message = "Are you sure you want to cancel this job?"
        else:
            cancel_message = (
                f"Are you sure you want to cancel this job and mark its taskRunStatus as {mark_as}?"
            )
        # We explicitly require a yes/no response, as this is an operation that will interrupt the work in progress
        # on their job.
        if not click.confirm(
            cancel_message,
            default=None,
        ):
            click.echo("Job not canceled.")
            sys.exit(1)

    if mark_as == "CANCELED":
        click.echo("Canceling job...")
    else:
        click.echo(f"Canceling job and marking as {mark_as}...")
    deadline.update_job(farmId=farm_id, queueId=queue_id, jobId=job_id, targetTaskRunStatus=mark_as)


@cli_job.command(name="requeue-tasks")
@click.option("--profile", help="The AWS profile to use.")
@click.option("--farm-id", help="The farm to use.")
@click.option("--region", help="The AWS region of the farm.")
@click.option("--queue-id", help="The queue to use.")
@click.option("--job-id", help="The job to requeue tasks for.")
@click.option(
    "--run-status",
    type=click.Choice(
        ["SUSPENDED", "CANCELED", "FAILED", "SUCCEEDED", "NOT_COMPATIBLE"],
        case_sensitive=False,
    ),
    multiple=True,
    help="Requeue tasks of this status. Repeat the option to provide multiple statuses.",
)
@click.option(
    "--yes",
    is_flag=True,
    help="Automatically accept any confirmation prompts",
)
@_handle_error
def job_requeue_tasks(run_status: Optional[list[str]], **args):
    """
    Requeue tasks of a Deadline Cloud job. By default, requeues all FAILED,
    CANCELED, and SUSPENDED tasks.

    Use the --run-status option to requeue tasks of different status.

    \b
    Learn more about [Deadline Cloud jobs](https://docs.aws.amazon.com/deadline-cloud/latest/userguide/deadline-cloud-jobs.html)
    """
    # Get a temporary config object with the standard options handled
    config = _apply_cli_options_to_config(
        required_options={"farm_id", "queue_id", "job_id"}, **args
    )

    farm_id = config_file.get_setting("defaults.farm_id", config=config)
    queue_id = config_file.get_setting("defaults.queue_id", config=config)
    job_id = config_file.get_setting("defaults.job_id", config=config)

    if not run_status:
        run_status_set = {"SUSPENDED", "CANCELED", "FAILED"}
    else:
        run_status_set = {status.upper() for status in run_status}

    session = api.get_boto3_session(config=config)
    deadline_client = api.get_boto3_client("deadline", config=config)

    # Create a separate API client for the update_task calls, using the "adaptive" retry strategy.
    # This strategy is better suited to repeatedly calling the API for a longer duration, because it
    # retains backoff data across calls instead of starting fresh each time.
    requeues_client_config = get_default_client_config(
        retries=dict(mode="adaptive", total_max_attempts=5)
    )
    # Requeues operate within a single farm, so scope the client to that farm's region.
    # _resolve_region returns None when nothing is configured; only pass
    # region_name when resolved so the custom retry config is otherwise unchanged.
    requeues_region = _resolve_region(config=config, farm_id=farm_id)
    if requeues_region is not None:
        deadline_client_for_requeues = session.client(
            "deadline", config=requeues_client_config, region_name=requeues_region
        )
    else:
        deadline_client_for_requeues = session.client("deadline", config=requeues_client_config)

    # Print a summary of the job's task run statuses
    job = deadline_client.get_job(farmId=farm_id, queueId=queue_id, jobId=job_id)

    click.echo(f"Job: {job['name']} ({job['jobId']})")
    # Remove the zero-count status counts for a shorter summary
    task_run_status_counts = {
        name.upper(): count for name, count in job["taskRunStatusCounts"].items() if count != 0
    }
    click.echo(_cli_object_repr({"taskRunStatusCounts": task_run_status_counts}))
    click.echo(f"Requeuing all tasks with run status among: {', '.join(sorted(run_status_set))}")

    total_task_count_to_requeue = sum(
        count for name, count in task_run_status_counts.items() if name in run_status_set
    )
    summary_task_count_by_status = ", ".join(
        f"{count} {name} tasks"
        for name, count in task_run_status_counts.items()
        if name in run_status_set and count != 0
    )
    summary_tasks_message = f"{total_task_count_to_requeue} total tasks"

    if total_task_count_to_requeue == 0:
        click.echo("No tasks to requeue.")
        return

    # Ask for confirmation about requeuing the selected tasks
    if config_file.str2bool(config_file.get_setting("settings.auto_accept", config=config)):
        click.echo(
            f"Estimated {summary_tasks_message} ({summary_task_count_by_status}) to requeue."
        )
    else:
        click.echo(
            f"This action will requeue an estimated {summary_tasks_message} ({summary_task_count_by_status})"
        )
        if not click.confirm(
            "Are you sure you want to requeue these tasks?",
            default=None,
        ):
            click.echo("No tasks were requeued.")
            sys.exit(1)
        click.echo("Requeuing tasks...")

    # Use a paginator to get all the steps
    paginator = deadline_client.get_paginator("list_steps")
    steps = []
    for page in paginator.paginate(farmId=farm_id, queueId=queue_id, jobId=job_id):
        steps.extend(page["steps"])

    requeues: dict[tuple[str, str], BatchFuture] = {}
    try:
        with deadline_batch(
            deadline_client_for_requeues, farm_id=farm_id, queue_id=queue_id
        ) as batch:
            # Listing the next page of tasks overlaps with sending the current requeues.
            for step, tasks in prefetch(
                _list_tasks_by_step(
                    deadline_client, farm_id, queue_id, job_id, steps, run_status_set
                )
            ):
                if tasks is None:
                    _echo_step_requeue_summary(step, run_status_set)
                    continue
                for task in tasks:
                    if task["runStatus"].upper() in run_status_set:
                        parameters = task.get("parameters", {})
                        if parameters:
                            task_summary = (
                                ",".join(
                                    f"{param}={list(parameters[param].values())[0]}"
                                    for param in parameters
                                )
                                + f" ({task['taskId']})"
                            )
                        else:
                            task_summary = task["taskId"]
                        click.echo(f"    {task['runStatus']} {task_summary}")
                        # Requeue means to set the target run status to PENDING. If a task has no dependencies,
                        # it will switch to READY immediately.
                        requeues[(step["stepId"], task["taskId"])] = batch.update_task(
                            job_id, step["stepId"], task["taskId"], targetRunStatus="PENDING"
                        )

            # Checking every future here keeps the context from raising them as BatchErrors.
            gather_batch_results(requeues)
    except BaseException:
        # Report what was already requeued, for example after Ctrl-C, then re-raise.
        _report_requeues(requeues, interrupted=True)
        raise
    _report_requeues(requeues, interrupted=False)


def _step_task_count_to_requeue(step: dict, run_status_set: set[str]) -> int:
    return sum(
        count for name, count in step["taskRunStatusCounts"].items() if name in run_status_set
    )


def _list_tasks_by_step(
    deadline_client: Any,
    farm_id: str,
    queue_id: str,
    job_id: str,
    steps: list[dict],
    run_status_set: set[str],
) -> Iterator[tuple[dict, Optional[list[dict]]]]:
    """Yields ``(step, None)`` for each step, then ``(step, tasks)`` for each page of its tasks
    when the step has tasks to requeue."""
    for step in steps:
        yield step, None
        if _step_task_count_to_requeue(step, run_status_set) == 0:
            continue
        paginator = deadline_client.get_paginator("list_tasks")
        for page in paginator.paginate(
            farmId=farm_id, queueId=queue_id, jobId=job_id, stepId=step["stepId"]
        ):
            yield step, page["tasks"]


def _echo_step_requeue_summary(step: dict, run_status_set: set[str]) -> None:
    click.echo(f"\nStep: {step['name']} ({step['stepId']})")
    step_task_count_to_requeue = _step_task_count_to_requeue(step, run_status_set)
    if step_task_count_to_requeue == 0:
        click.echo("  Step has no tasks to requeue.")
        return
    summary_task_count_by_status = ", ".join(
        f"{count} {name} tasks"
        for name, count in step["taskRunStatusCounts"].items()
        if name in run_status_set and count != 0
    )
    click.echo(
        f"  Requeuing an estimated {step_task_count_to_requeue} total tasks"
        f" ({summary_task_count_by_status})..."
    )


def _report_requeues(requeues: dict[tuple[str, str], BatchFuture], interrupted: bool) -> None:
    """Prints how many tasks were requeued. Raises for failed requeues unless the command was
    interrupted, in which case the caller re-raises the interruption."""
    _, errors = gather_batch_results(requeues)
    not_sent = {key for key, error in errors.items() if isinstance(error, BatchCancelledError)}
    failures = {key: error for key, error in errors.items() if key not in not_sent}
    click.echo(f"\nRequeued a total of {len(requeues) - len(errors)} tasks.")
    if not interrupted:
        if failures:
            raise DeadlineOperationError(_requeue_failures_message(requeues, failures))
        return
    if not_sent:
        click.echo(
            f"{len(not_sent)} listed tasks were not sent, or were sent without a response.",
            err=True,
        )
    if failures:
        click.echo(_requeue_failures_message(requeues, failures), err=True)


def _requeue_failures_message(
    requeues: dict[tuple[str, str], BatchFuture], failures: dict[tuple[str, str], BaseException]
) -> str:
    """Lists failed requeues. A batch call that failed as a whole is listed once, with the
    number of tasks it had."""
    lines: list[str] = []
    call_failures = Counter(
        f"{error_code(error)}: {error_message(error)}"
        for key, error in failures.items()
        if requeues[key].call_failed
    )
    for message, count in call_failures.items():
        lines.append(f"  {count} tasks: {message}")
    task_failures = [
        (key, error) for key, error in failures.items() if not requeues[key].call_failed
    ]
    for (step_id, task_id), error in task_failures[:10]:
        lines.append(f"  {step_id} {task_id}: {error}")
    if len(task_failures) > 10:
        lines.append(f"  ... and {len(task_failures) - 10} more.")
    return f"Failed to requeue {len(failures)} tasks:\n" + "\n".join(lines)


def _prompt_for_os_mismatch_roots(
    downloader: _BaseFilterableDownloader,
    paths_by_root: dict[str, list[str]],
    root_path_format_mapping: dict[str, str],
    is_json_format: bool,
) -> dict[str, list[str]]:
    """Prompt the user to remap any asset roots whose OS format doesn't match the host."""
    asset_roots = list(paths_by_root.keys())
    for asset_root in asset_roots:
        root_path_format = root_path_format_mapping.get(asset_root, "")
        if root_path_format == "":
            raise DeadlineOperationError(f"No root path format found for {asset_root}.")
        if PathFormat.get_host_path_format_string() != root_path_format:
            click.echo(_get_mismatch_os_root_warning(asset_root, root_path_format, is_json_format))
            if not is_json_format:
                new_root = str(
                    click.prompt(
                        "> Please enter a new root path",
                        type=click.Path(exists=False),
                    )
                )
            else:
                json_string = click.prompt("", prompt_suffix="", type=str)
                new_root = _get_value_from_json_line(
                    json_string, JSON_MSG_TYPE_PATHCONFIRM, expected_size=1
                )[0]
                _assert_valid_path(new_root, path_module=os.path)
            downloader.set_root_path(asset_root, os.path.expanduser(new_root))
    return downloader.get_paths_by_root()


def _prompt_to_confirm_roots(
    downloader: _BaseFilterableDownloader,
    paths_by_root: dict[str, list[str]],
    is_json_format: bool,
    cancel_message: str,
    on_roots_changed: Optional[Callable[[dict[str, list[str]]], None]] = None,
) -> Optional[dict[str, list[str]]]:
    """
    Interactive prompt letting the user confirm or edit download root paths.
    Returns the (possibly updated) paths_by_root, or None if the user canceled.
    ``on_roots_changed`` is called after every root edit (e.g. for long-path warnings).
    """
    if not is_json_format:
        user_choice = ""
        while user_choice not in ("y", "n"):
            click.echo(_get_summary_of_files_to_download_message(paths_by_root, is_json_format))
            asset_roots = list(paths_by_root.keys())
            click.echo(_get_roots_list_message(asset_roots, is_json_format))
            user_choice = click.prompt(
                "> Please enter the index of root directory to edit, y to proceed without changes, or n to cancel the download",
                type=click.Choice([*[str(num) for num in range(len(asset_roots))], "y", "n"]),
                default="y",
            )
            if user_choice == "n":
                click.echo(cancel_message)
                return None
            elif user_choice != "y":
                index_to_change = int(user_choice)
                new_root = str(
                    click.prompt(
                        "> Please enter the new root directory path, or press Enter to keep it unchanged",
                        type=click.Path(exists=False),
                        default=asset_roots[index_to_change],
                    )
                )
                downloader.set_root_path(asset_roots[index_to_change], str(Path(new_root)))
                paths_by_root = downloader.get_paths_by_root()
                if on_roots_changed:
                    on_roots_changed(paths_by_root)
    else:
        click.echo(_get_summary_of_files_to_download_message(paths_by_root, is_json_format))
        asset_roots = list(paths_by_root.keys())
        click.echo(_get_roots_list_message(asset_roots, is_json_format))
        json_string = click.prompt("", prompt_suffix="", type=str)
        confirmed_asset_roots = _get_value_from_json_line(
            json_string, JSON_MSG_TYPE_PATHCONFIRM, expected_size=len(asset_roots)
        )
        for index, confirmed_root in enumerate(confirmed_asset_roots):
            _assert_valid_path(confirmed_root, path_module=os.path)
            downloader.set_root_path(asset_roots[index], str(Path(confirmed_root)))
        paths_by_root = downloader.get_paths_by_root()
        if on_roots_changed:
            on_roots_changed(paths_by_root)
    return paths_by_root


def _execute_download_with_progress(
    download_fn: Callable[
        [Optional[FileConflictResolution], Optional[Callable[[ProgressReportMetadata], bool]]],
        DownloadSummaryStatistics,
    ],
    file_conflict_resolution: Optional[FileConflictResolution],
    is_json_format: bool,
    progress_label: str,
) -> DownloadSummaryStatistics:
    """Run a download function with either a CLI progress bar or JSON progress lines."""
    with _modified_logging_level(logging.getLogger("urllib3"), logging.ERROR):
        if not is_json_format:
            with click.progressbar(length=100, label=progress_label) as download_progress:  # type: ignore[var-annotated]

                def _update_progress(metadata: ProgressReportMetadata) -> bool:
                    new_progress = int(metadata.progress) - download_progress.pos
                    if new_progress > 0:
                        download_progress.update(new_progress)
                    return sigint_handler.continue_operation

                return download_fn(file_conflict_resolution, _update_progress)
        else:

            def _update_progress(metadata: ProgressReportMetadata) -> bool:
                click.echo(_get_json_line(JSON_MSG_TYPE_PROGRESS, str(int(metadata.progress))))
                # TODO: enable download cancellation for JSON format
                return True

            return download_fn(file_conflict_resolution, _update_progress)


def _download_job_output(
    config: Optional[ConfigParser],
    farm_id: str,
    queue_id: str,
    job_id: str,
    step_id: Optional[str],
    task_id: Optional[str],
    is_json_format: bool = False,
    ignore_storage_profiles: bool = False,
    include_patterns: Optional[list[str]] = None,
    match_paths_by: MatchPathsBy = MatchPathsBy.LOCAL,
):
    """
    Starts the download of job output and handles the progress reporting callback.
    """
    deadline = api.get_boto3_client("deadline", config=config)

    auto_accept = config_file.str2bool(
        config_file.get_setting("settings.auto_accept", config=config)
    )
    conflict_resolution = config_file.get_setting("settings.conflict_resolution", config=config)

    job = deadline.get_job(farmId=farm_id, queueId=queue_id, jobId=job_id)
    step = {}
    task = {}
    session_action_id = None
    if step_id:
        step = deadline.get_step(farmId=farm_id, queueId=queue_id, jobId=job_id, stepId=step_id)
    if task_id:
        task = deadline.get_task(
            farmId=farm_id,
            queueId=queue_id,
            jobId=job_id,
            stepId=step_id,
            taskId=task_id,
        )
        session_action_id = task.get("latestSessionActionId")

    click.echo(
        _get_start_message(job["name"], step.get("name"), task.get("parameters"), is_json_format)
    )

    queue = deadline.get_queue(farmId=farm_id, queueId=queue_id)

    queue_role_session = api.get_queue_user_boto3_session(
        deadline=deadline,
        config=config,
        farm_id=farm_id,
        queue_id=queue_id,
        queue_display_name=queue["displayName"],
    )

    # Get a dictionary mapping rootPath to rootPathFormat (OS) from job's manifests
    root_path_format_mapping: dict[str, str] = {}
    job_attachments = job.get("attachments", None)
    if job_attachments:
        job_attachments_manifests = job_attachments["manifests"]
        for manifest in job_attachments_manifests:
            root_path_format_mapping[manifest["rootPath"]] = manifest["rootPathFormat"]

    # When --match-paths-by JOB is set, filter against the job paths.
    # Otherwise, filtering happens later against workstation paths.
    job_output_downloader = OutputDownloader(
        s3_settings=_job_attachment_settings_from_queue(queue),
        farm_id=farm_id,
        queue_id=queue_id,
        job_id=job_id,
        step_id=step_id,
        task_id=task_id,
        session_action_id=session_action_id,
        session=queue_role_session,
        include_filters=include_patterns if match_paths_by == MatchPathsBy.JOB else None,
    )

    def _check_and_warn_long_output_paths(
        output_paths_by_root: dict[str, list[str]],
    ) -> None:
        if sys.platform == "win32" and not _is_windows_long_path_registry_enabled():
            for root, paths in output_paths_by_root.items():
                for output_path in paths:
                    if len(root + output_path) >= WINDOWS_MAX_PATH_LENGTH:
                        click.secho(
                            _get_long_path_found_message(is_json_format),
                            fg="yellow",
                        )

    output_paths_by_root = job_output_downloader.get_paths_by_root()
    # If no output paths were found, log a message and exit.
    if output_paths_by_root == {}:
        click.echo(_get_no_output_message(is_json_format))
        return

    _check_and_warn_long_output_paths(output_paths_by_root)

    # Storage profile path mapping (replaces manual OS mismatch prompt when profiles are available)
    resolved = _resolve_storage_profiles(
        config, deadline, farm_id, queue_id, job, ignore_storage_profiles
    )

    if resolved:
        # Automatic path mapping via storage profiles using absolute-path transformation.
        # This matches sync-output behavior: join root + relative, then transform the full
        # absolute path. This correctly handles nested file system locations where a rule's
        # source path is deeper than the asset root.
        rules = _generate_path_mapping_rules(resolved.job_profile, resolved.local_profile)
        click.echo(f"Using storage profile: {resolved.local_profile.displayName}")
        if rules:
            # Fetch manifests directly (same S3 data OutputDownloader uses internally)
            manifests_by_root = get_output_manifests_by_asset_root(
                s3_settings=_job_attachment_settings_from_queue(queue),
                farm_id=farm_id,
                queue_id=queue_id,
                job_id=job_id,
                step_id=step_id,
                task_id=task_id,
                session_action_id=session_action_id,
                session=queue_role_session,
            )
            if include_patterns and match_paths_by == MatchPathsBy.JOB:
                manifests_by_root = filter_manifests(manifests_by_root, include_patterns)
            mapped_manifests = _transform_manifests_to_absolute_paths(
                manifests_by_root, rules, resolved.job_profile.osFamily
            )
            if include_patterns and match_paths_by != MatchPathsBy.JOB:
                mapped_manifests = filter_manifests(mapped_manifests, include_patterns)
            if mapped_manifests:
                download_summary = _download_mapped_manifests(
                    mapped_manifests=mapped_manifests,
                    queue=queue,
                    queue_role_session=queue_role_session,
                    conflict_resolution_setting=conflict_resolution,
                    is_json_format=is_json_format,
                    auto_accept=auto_accept,
                )
                if download_summary is None:
                    return
                click.echo(_get_download_summary_message(download_summary, is_json_format))
                click.echo()
                return
            # If no files could be mapped, fall through to the OutputDownloader path
            # which will download to original (unmapped) paths.
        elif resolved.job_profile.storageProfileId != resolved.local_profile.storageProfileId:
            click.echo(
                "Warning: No path mapping rules could be generated from the storage profiles. "
                "Path mapping will be skipped."
            )
    else:
        # No storage profiles — fall back to manual prompt on OS mismatch
        output_paths_by_root = _prompt_for_os_mismatch_roots(
            job_output_downloader, output_paths_by_root, root_path_format_mapping, is_json_format
        )
        _check_and_warn_long_output_paths(output_paths_by_root)

    # Prompt users to confirm local root paths where they will download outputs to,
    # and allow users to select different location to download files to if they want.
    # (If auto-accept is enabled, automatically download to the default root paths.)
    if not auto_accept:
        result = _prompt_to_confirm_roots(
            job_output_downloader,
            output_paths_by_root,
            is_json_format,
            cancel_message="Output download canceled.",
            on_roots_changed=_check_and_warn_long_output_paths,
        )
        if result is None:
            return
        output_paths_by_root = result

    # Apply include filters against workstation paths (default behavior).
    # When --match-paths-by JOB is set, filtering was already applied at the job level.
    if include_patterns and match_paths_by != MatchPathsBy.JOB:
        job_output_downloader.apply_include_filters(include_patterns)
        output_paths_by_root = job_output_downloader.get_paths_by_root()
        if output_paths_by_root == {}:
            click.echo(_get_no_output_message(is_json_format))
            return

    if not is_json_format:
        # Create and print a summary of all the paths to download
        all_output_paths: set[str] = set()
        for asset_root, output_paths in output_paths_by_root.items():
            all_output_paths.update(
                os.path.normpath(os.path.join(asset_root, path)) for path in output_paths
            )
        click.echo("\nSummary of file paths to download:")
        click.echo(textwrap.indent(summarize_path_list(all_output_paths), "  "))

    # Resolve conflict resolution — shared logic for both mapped and unmapped paths
    file_conflict_resolution = _resolve_conflict_resolution(
        conflict_resolution, auto_accept, _get_conflicting_filenames(output_paths_by_root)
    )
    if file_conflict_resolution is None:
        return

    @api.record_success_fail_telemetry_event(metric_name="download_job_output")
    def _do_download_output(
        file_conflict_resolution: Optional[
            FileConflictResolution
        ] = FileConflictResolution.CREATE_COPY,
        on_downloading_files: Optional[Callable[[ProgressReportMetadata], bool]] = None,
    ) -> DownloadSummaryStatistics:
        return job_output_downloader.download(
            file_conflict_resolution=file_conflict_resolution,
            on_downloading_files=on_downloading_files,
        )

    download_summary = _execute_download_with_progress(
        _do_download_output, file_conflict_resolution, is_json_format, "Downloading Outputs"
    )
    click.echo(_get_download_summary_message(download_summary, is_json_format))
    click.echo()


def _get_start_message(
    job_name: str,
    step_name: Optional[str],
    task_parameters: Optional[dict],
    is_json_format: bool,
) -> str:
    if is_json_format:
        return _get_json_line(JSON_MSG_TYPE_TITLE, job_name)
    else:
        if step_name is None:
            return f"Downloading output from Job {job_name!r}"
        elif task_parameters is None:
            return f"Downloading output from Job {job_name!r} Step {step_name!r}"
        else:
            task_parameters_summary = "{}"
            if task_parameters:
                task_parameters_summary = (
                    "{"
                    + ",".join(
                        f"{key}={list(value.values())[0]}" for key, value in task_parameters.items()
                    )
                    + "}"
                )
            return f"Downloading output from Job {job_name!r} Step {step_name!r} Task {task_parameters_summary}"


def _get_no_output_message(is_json_format: bool) -> str:
    msg = (
        "There are no output files available for download at this moment. Please verify that"
        " the Job/Step/Task you are trying to download output from has completed successfully."
    )
    if is_json_format:
        return _get_json_line(JSON_MSG_TYPE_SUMMARY, msg)
    else:
        return msg


def _get_mismatch_os_root_warning(root: str, root_path_format: str, is_json_format: bool) -> str:
    if is_json_format:
        return _get_json_line(JSON_MSG_TYPE_PATH, [root])
    else:
        path_format_capitalized_first_letter = root_path_format[0].upper() + root_path_format[1:]
        return (
            "This root path format does not match the operating system you're using. "
            "Where would you like to save the files?\n"
            f"The location was {root}, on {path_format_capitalized_first_letter}."
        )


def _get_summary_of_files_to_download_message(
    output_paths_by_root: dict[str, list[str]], is_json_format: bool
) -> str:
    # Print some information about what we will download
    if is_json_format:
        return _get_json_line(JSON_MSG_TYPE_PRESUMMARY, output_paths_by_root)
    else:
        paths_message_joined = "    " + "\n    ".join(
            f"{common_ancestor([os.path.join(directory, p) for p in output_paths], path_module=os.path)} ({len(output_paths)} file{'s' if len(output_paths) > 1 else ''})"
            for directory, output_paths in output_paths_by_root.items()
        )
        return f"\nSummary of files to download:\n{paths_message_joined}\n"


def _get_roots_list_message(asset_roots: list[str], is_json_format: bool) -> str:
    if is_json_format:
        return _get_json_line(JSON_MSG_TYPE_PATH, asset_roots)
    else:
        asset_roots_str = "\n".join([f"[{index}] {root}" for index, root in enumerate(asset_roots)])
        return (
            f"You are about to download files which may come from multiple root directories. Here are a list of the current root directories:\n"
            f"{asset_roots_str}"
        )


def _get_conflict_resolution_selection_message(conflicting_filenames: list[str]) -> str:
    conflicting_filenames_str = "\n        ".join(conflicting_filenames)
    return (
        f"The following files already exist in your local directory:\n        {conflicting_filenames_str}\n"
        f"You have three options to choose from:\n"
        f"[1] Skip: Do not download these files\n"
        f"[2] Overwrite: Download these files and overwrite existing files\n"
        f"[3] Create a copy: Download the file with a new name, appending '(1)' to the end"
    )


def _get_download_summary_message(
    download_summary: DownloadSummaryStatistics, is_json_format: bool
) -> str:
    if is_json_format:
        return _get_json_line(
            JSON_MSG_TYPE_SUMMARY,
            f"Downloaded {download_summary.processed_files} files",
            extra_properties={
                "fileCount": download_summary.processed_files,
                "files": download_summary.downloaded_files,
            },
        )
    else:
        paths_joined = "\n        ".join(
            f"{directory} ({count} file{'s' if count > 1 else ''})"
            for directory, count in download_summary.file_counts_by_root_directory.items()
        )
        return (
            "Download Summary:\n"
            f"    Downloaded {download_summary.processed_files} files totaling"
            f" {human_readable_file_size(download_summary.processed_bytes)}.\n"
            f"    Total download time of {round(download_summary.total_time, ndigits=5)} seconds"
            f" at {human_readable_file_size(int(download_summary.transfer_rate))}/s.\n"
            f"    Download locations (total file counts):\n        {paths_joined}"
        )


def _get_long_path_found_message(is_json_format: bool) -> str:
    message = """
WARNING: Found downloaded file paths that exceed Windows path length limit. This may cause unexpected issues.
For details and a fix using the registry, see: https://learn.microsoft.com/en-us/windows/win32/fileio/maximum-file-path-limitation
"""
    if is_json_format:
        return _get_json_line(JSON_MSG_TYPE_WARNING, message)

    else:
        return message


def _get_conflicting_filenames(filenames_by_root: dict[str, list[str]]) -> list[str]:
    conflicting_filenames: list[str] = []

    for root, filenames in filenames_by_root.items():
        for filename in filenames:
            abs_path = Path(root).joinpath(filename).resolve()
            if abs_path.is_file():
                conflicting_filenames.append(str(abs_path))

    return conflicting_filenames


def _get_json_line(
    messageType: str,
    value: Union[str, list[str], dict[str, Any]],
    extra_properties: Optional[dict[str, Any]] = None,
) -> str:
    json_obj = {"messageType": messageType, "value": value}
    if extra_properties:
        json_obj.update(extra_properties)
    return json.dumps(json_obj, ensure_ascii=True)


def _get_value_from_json_line(
    json_line: str, message_type: str, expected_size: Optional[int] = None
) -> Union[str, list[str]]:
    try:
        parsed_json = json.loads(json_line)
        if parsed_json["messageType"] != message_type:
            raise ValueError(
                f"Expected message type '{message_type}' but received '{parsed_json['messageType']}'"
            )
        if expected_size and len(parsed_json["value"]) != expected_size:
            raise ValueError(
                f"Expected {expected_size} item{'' if expected_size == 1 else 's'} in value "
                f"but received {len(parsed_json['value'])}"
            )
        return parsed_json["value"]
    except Exception as e:
        raise ValueError(f"Invalid JSON line '{json_line}': {e}")


def _assert_valid_path(path: str, *, path_module: Any = None) -> None:
    """
    Validates that the path has the format of the OS currently running.

    Not ``Path.is_absolute``, which reads a host-level UNC path as relative before
    Python 3.13 and so rejects '\\\\host' as a download root on four of the six
    supported versions -- the same disagreement #1321 reports for containment.
    """
    if not is_absolute_path(path, path_module=path_module):
        raise ValueError(f"Path {path} is not an absolute path.")


@cli_job.command(name="download-output")
@click.option("--profile", help="The AWS profile to use.")
@click.option("--farm-id", help="The farm to use.")
@click.option("--region", help="The AWS region of the farm.")
@click.option("--queue-id", help="The queue to use.")
@click.option("--job-id", help="The job to use.")
@click.option(
    "--step-id",
    help="The step to use. Omit --step-id and --task-id to download the whole job.",
)
@click.option("--task-id", help="The task to use. Requires --step-id.")
@click.option(
    "-i",
    "--include",
    multiple=True,
    help="Glob pattern or relative path for files to include in download. Matched against "
    "the full path (root + relative). Supports *, ?, [seq]. A trailing / matches all "
    "files under that directory. Repeatable",
)
@click.option(
    "--match-paths-by",
    type=click.Choice(["JOB", "LOCAL"], case_sensitive=False),
    default="LOCAL",
    help="Control which paths --include filters are matched against. "
    "JOB matches against the paths recorded at job submission. "
    "LOCAL matches against the local download paths (the default).",
)
@click.option(
    "--ignore-storage-profiles",
    is_flag=True,
    help="Ignores the storage profile configuration. Only use if the job was "
    "submitted and downloaded from the same machine. Downloads to "
    "unmapped paths regardless of operating system.\n"
    "Default value is False.",
    default=False,
)
@click.option(
    "--conflict-resolution",
    type=click.Choice(
        [
            FileConflictResolution.SKIP.name,
            FileConflictResolution.OVERWRITE.name,
            FileConflictResolution.CREATE_COPY.name,
        ],
        case_sensitive=False,
    ),
    help="How to handle downloads if a file already exists:\n"
    "CREATE_COPY (default): Download the file with a new name, appending '(1)' to the end\n"
    "SKIP: Do not download the file\n"
    "OVERWRITE: Download and replace the existing file",
)
@click.option(
    "--yes",
    is_flag=True,
    help="Automatically accept any confirmation prompts",
)
@click.option(
    "--output",
    type=click.Choice(
        ["verbose", "json"],
        case_sensitive=False,
    ),
    default=None,
    help=_OUTPUT_FORMAT_HELP,
)
@_handle_error
def job_download_output(
    step_id,
    task_id,
    output,
    ignore_storage_profiles,
    include,
    match_paths_by,
    **args,
):
    """
    Download the output of a Deadline Cloud job that was saved as job
    attachments.

    Scope is controlled by which ids you pass:

    \b
      --job-id only                -> downloads the WHOLE job's output
      --job-id --step-id           -> downloads one step's output
      --job-id --step-id --task-id -> downloads one task's output

    `--task-id` requires `--step-id` (a task is identified within a step).

    \b
    Learn more about [job attachments](https://docs.aws.amazon.com/deadline-cloud/latest/userguide/storage-job-attachments.html)
    """
    if task_id and not step_id:
        raise click.UsageError("Missing option '--step-id' required with '--task-id'")

    is_json_output = _resolve_output_format(output) == "json"
    include_patterns = _normalize_filters(list(include)) or None

    # Get a temporary config object with the standard options handled
    config = _apply_cli_options_to_config(
        required_options={"farm_id", "queue_id", "job_id"}, **args
    )

    farm_id = config_file.get_setting("defaults.farm_id", config=config)
    queue_id = config_file.get_setting("defaults.queue_id", config=config)
    job_id = config_file.get_setting("defaults.job_id", config=config)
    try:
        _download_job_output(
            config=config,
            farm_id=farm_id,
            queue_id=queue_id,
            job_id=job_id,
            step_id=step_id,
            task_id=task_id,
            is_json_format=is_json_output,
            ignore_storage_profiles=ignore_storage_profiles,
            include_patterns=include_patterns,
            match_paths_by=MatchPathsBy(match_paths_by),
        )
    except Exception as e:
        if is_json_output:
            error_one_liner = str(e).replace("\n", ". ")
            click.echo(_get_json_line(JSON_MSG_TYPE_ERROR, error_one_liner))
            sys.exit(1)
        else:
            if logging.DEBUG >= logger.getEffectiveLevel():
                logger.exception("Exception details:")
            raise DeadlineOperationError(f"Failed to download output:\n{e}") from e


def _build_attachments(job: dict) -> Optional[JA_Attachments]:
    """Build an Attachments object from a job's attachments dict, or None if absent."""
    job_attachments = job.get("attachments")
    if not job_attachments:
        return None
    return JA_Attachments(
        manifests=[ManifestProperties.from_dict(m) for m in job_attachments["manifests"]],
        fileSystem=job_attachments.get("fileSystem", "COPIED"),
    )


def _download_job_input(
    config: Optional[ConfigParser],
    farm_id: str,
    queue_id: str,
    job_id: str,
    is_json_format: bool = False,
    ignore_storage_profiles: bool = False,
    include_patterns: Optional[list[str]] = None,
    match_paths_by: MatchPathsBy = MatchPathsBy.LOCAL,
):
    """
    Starts the download of job input and handles the progress reporting callback.
    """
    deadline = api.get_boto3_client("deadline", config=config)

    auto_accept = config_file.str2bool(
        config_file.get_setting("settings.auto_accept", config=config)
    )
    conflict_resolution = config_file.get_setting("settings.conflict_resolution", config=config)

    job = deadline.get_job(farmId=farm_id, queueId=queue_id, jobId=job_id)

    if is_json_format:
        click.echo(_get_json_line(JSON_MSG_TYPE_TITLE, job["name"]))
    else:
        click.echo(f"Downloading input for Job {job['name']!r}")

    attachments = _build_attachments(job)
    if not attachments:
        click.echo(
            _get_json_line(JSON_MSG_TYPE_SUMMARY, "No input attachments found for this job.")
            if is_json_format
            else "No input attachments found for this job."
        )
        return

    queue = deadline.get_queue(farmId=farm_id, queueId=queue_id)

    queue_role_session = api.get_queue_user_boto3_session(
        deadline=deadline,
        config=config,
        farm_id=farm_id,
        queue_id=queue_id,
        queue_display_name=queue["displayName"],
    )

    s3_settings = _job_attachment_settings_from_queue(queue)

    # When match_paths_by is JOB, apply filters before root mapping (against submission paths).
    job_input_downloader = InputDownloader(
        s3_settings=s3_settings,
        attachments=attachments,
        session=queue_role_session,
        include_filters=include_patterns if match_paths_by == MatchPathsBy.JOB else None,
    )

    input_paths_by_root = job_input_downloader.get_paths_by_root()
    if not input_paths_by_root:
        msg = "No input files available for download."
        click.echo(_get_json_line(JSON_MSG_TYPE_SUMMARY, msg) if is_json_format else msg)
        return

    # Get root path format mapping for OS mismatch detection
    root_path_format_mapping: dict[str, str] = {}
    for manifest in attachments.manifests:
        root_path_format_mapping[manifest.rootPath] = manifest.rootPathFormat.value

    # Storage profile path mapping
    resolved = _resolve_storage_profiles(
        config, deadline, farm_id, queue_id, job, ignore_storage_profiles
    )

    if resolved:
        rules = _generate_path_mapping_rules(resolved.job_profile, resolved.local_profile)
        click.echo(f"Using storage profile: {resolved.local_profile.displayName}")
        if rules:
            # For inputs with storage profiles, apply path mapping via set_root_path
            applier = _PathMappingRuleApplier(rules)
            for root in list(input_paths_by_root.keys()):
                try:
                    new_root = str(applier.strict_transform(root))
                    if new_root != root:
                        job_input_downloader.set_root_path(root, new_root)
                except ValueError:
                    pass  # No rule matches this root
            input_paths_by_root = job_input_downloader.get_paths_by_root()
    else:
        # No storage profiles — fall back to manual prompt on OS mismatch
        input_paths_by_root = _prompt_for_os_mismatch_roots(
            job_input_downloader, input_paths_by_root, root_path_format_mapping, is_json_format
        )

    # When match_paths_by is LOCAL (default), apply filters after root mapping.
    if include_patterns and match_paths_by == MatchPathsBy.LOCAL:
        job_input_downloader.apply_include_filters(include_patterns)
        input_paths_by_root = job_input_downloader.get_paths_by_root()
        if not input_paths_by_root:
            msg = "No input files match the provided filters."
            click.echo(_get_json_line(JSON_MSG_TYPE_SUMMARY, msg) if is_json_format else msg)
            return

    # Prompt to confirm root paths (unless auto-accept)
    if not auto_accept:
        result = _prompt_to_confirm_roots(
            job_input_downloader,
            input_paths_by_root,
            is_json_format,
            cancel_message="Input download canceled.",
        )
        if result is None:
            return
        input_paths_by_root = result

    if not is_json_format:
        all_input_paths: set[str] = set()
        for asset_root, paths in input_paths_by_root.items():
            all_input_paths.update(
                os.path.normpath(os.path.join(asset_root, path)) for path in paths
            )
        click.echo("\nSummary of file paths to download:")
        click.echo(textwrap.indent(summarize_path_list(all_input_paths), "  "))

    file_conflict_resolution = _resolve_conflict_resolution(
        conflict_resolution, auto_accept, _get_conflicting_filenames(input_paths_by_root)
    )
    if file_conflict_resolution is None:
        return

    @api.record_success_fail_telemetry_event(metric_name="download_job_input")
    def _do_download_input(
        file_conflict_resolution: Optional[
            FileConflictResolution
        ] = FileConflictResolution.CREATE_COPY,
        on_downloading_files: Optional[Callable[[ProgressReportMetadata], bool]] = None,
    ) -> DownloadSummaryStatistics:
        return job_input_downloader.download(
            file_conflict_resolution=file_conflict_resolution,
            on_downloading_files=on_downloading_files,
        )

    download_summary = _execute_download_with_progress(
        _do_download_input, file_conflict_resolution, is_json_format, "Downloading Inputs"
    )
    click.echo(_get_download_summary_message(download_summary, is_json_format))
    click.echo()


@cli_job.command(name="download-input")
@click.option("--profile", help="The AWS profile to use.")
@click.option("--farm-id", help="The farm to use.")
@click.option("--region", help="The AWS region of the farm.")
@click.option("--queue-id", help="The queue to use.")
@click.option("--job-id", help="The job to use.")
@click.option(
    "-i",
    "--include",
    multiple=True,
    help="Glob pattern or relative path for files to include in download. Matched against "
    "the full path (root + relative). Supports *, ?, [seq]. A trailing / matches all "
    "files under that directory. Repeatable",
)
@click.option(
    "--match-paths-by",
    type=click.Choice(["JOB", "LOCAL"], case_sensitive=False),
    default="LOCAL",
    help="Control which paths --include filters are matched against. "
    "JOB matches against the paths recorded at job submission. "
    "LOCAL matches against the local download paths (the default).",
)
@click.option(
    "--ignore-storage-profiles",
    is_flag=True,
    help="Ignores the storage profile configuration. Only use if the job was "
    "submitted and downloaded from the same machine. Downloads to "
    "unmapped paths regardless of operating system.\n"
    "Default value is False.",
    default=False,
)
@click.option(
    "--conflict-resolution",
    type=click.Choice(
        [
            FileConflictResolution.SKIP.name,
            FileConflictResolution.OVERWRITE.name,
            FileConflictResolution.CREATE_COPY.name,
        ],
        case_sensitive=False,
    ),
    help="How to handle downloads if a file already exists:\n"
    "CREATE_COPY (default): Download the file with a new name, appending '(1)' to the end\n"
    "SKIP: Do not download the file\n"
    "OVERWRITE: Download and replace the existing file",
)
@click.option(
    "--yes",
    is_flag=True,
    help="Automatically accept any confirmation prompts",
)
@click.option(
    "--output",
    type=click.Choice(
        ["verbose", "json"],
        case_sensitive=False,
    ),
    default=None,
    help=_OUTPUT_FORMAT_HELP,
)
@_handle_error
def job_download_input(include, match_paths_by, output, ignore_storage_profiles, **args):
    """
    Download the input files of a Deadline Cloud job that were saved as
    job attachments.

    Use `--include` to selectively download specific files using glob
    patterns or relative paths. Without `--include`, all input files
    are downloaded.

    \b
    Learn more about [job attachments](https://docs.aws.amazon.com/deadline-cloud/latest/userguide/storage-job-attachments.html)
    """
    config = _apply_cli_options_to_config(
        required_options={"farm_id", "queue_id", "job_id"}, **args
    )

    farm_id = config_file.get_setting("defaults.farm_id", config=config)
    queue_id = config_file.get_setting("defaults.queue_id", config=config)
    job_id = config_file.get_setting("defaults.job_id", config=config)
    is_json_output = _resolve_output_format(output) == "json"
    include_patterns = _normalize_filters(list(include)) or None

    try:
        _download_job_input(
            config=config,
            farm_id=farm_id,
            queue_id=queue_id,
            job_id=job_id,
            is_json_format=is_json_output,
            ignore_storage_profiles=ignore_storage_profiles,
            include_patterns=include_patterns,
            match_paths_by=MatchPathsBy(match_paths_by),
        )
    except Exception as e:
        if is_json_output:
            error_one_liner = str(e).replace("\n", ". ")
            click.echo(_get_json_line(JSON_MSG_TYPE_ERROR, error_one_liner))
            sys.exit(1)
        else:
            if logging.DEBUG >= logger.getEffectiveLevel():
                logger.exception("Exception details:")
            raise DeadlineOperationError(f"Failed to download input:\n{e}") from e


@cli_job.command(name="wait")
@click.option("--profile", help="The AWS profile to use.")
@click.option("--farm-id", help="The farm to use.")
@click.option("--region", help="The AWS region of the farm.")
@click.option("--queue-id", help="The queue to use.")
@click.option("--job-id", help="The job to wait for.")
@click.option("--max-poll-interval", default=120, help="Maximum polling interval in seconds.")
@click.option("--timeout", default=0, help="Timeout in seconds (0 for no timeout).")
@click.option(
    "--output",
    type=click.Choice(["verbose", "json"], case_sensitive=False),
    default=None,
    help=_OUTPUT_FORMAT_HELP,
)
@_handle_error
def job_wait_for_completion(max_poll_interval, timeout, output, **args):
    """
    Wait for a Deadline Cloud job to complete and then print information
    about failed step-task IDs.

    Blocks until the job reaches a terminal state (SUCCEEDED, FAILED,
    CANCELED, SUSPENDED, or NOT_COMPATIBLE), then prints any failed
    step-task combinations.

    Uses exponential backoff for polling, starting at 0.5s and doubling
    until reaching --max-poll-interval.

    Exit codes:

    \b
        0 - Job succeeded
        1 - Timeout waiting for job completion
        2 - Job failed (any tasks failed)
        3 - Job was canceled
        4 - Job was suspended
        5 - Job is not compatible

    \b
    Learn more about [Deadline Cloud jobs](https://docs.aws.amazon.com/deadline-cloud/latest/userguide/deadline-cloud-jobs.html)
    """
    # Get a temporary config object with the standard options handled
    config = _apply_cli_options_to_config(
        required_options={"farm_id", "queue_id", "job_id"}, **args
    )

    farm_id = config_file.get_setting("defaults.farm_id", config=config)
    queue_id = config_file.get_setting("defaults.queue_id", config=config)
    job_id = config_file.get_setting("defaults.job_id", config=config)

    is_json_output = _resolve_output_format(output) == "json"

    # Get job name for output
    deadline = api.get_boto3_client("deadline", config=config)
    job = deadline.get_job(farmId=farm_id, queueId=queue_id, jobId=job_id)
    job_name = job["name"]

    # Define a status callback for verbose output
    def job_callback(job, elapsed_time=0, total_timeout=0):
        if not is_json_output:
            timeout_info = ""
            if total_timeout > 0:
                remaining = max(0, total_timeout - elapsed_time)
                timeout_info = f" [{elapsed_time:.1f}s elapsed, {remaining:.1f}s remaining]"
            else:
                timeout_info = f" [{elapsed_time:.1f}s elapsed]"

            # Clear the current line and update in place
            current_worker_count = (
                job["taskRunStatusCounts"].get("RUNNING", 0)
                + job["taskRunStatusCounts"].get("ASSIGNED", 0)
                + job["taskRunStatusCounts"].get("STARTING", 0)
            )
            completed_task_count = job["taskRunStatusCounts"].get("SUCCEEDED", 0)
            total_task_count = sum(job["taskRunStatusCounts"].values())
            click.echo(
                f"\rCurrent status: {job.get('taskRunStatus', '')} ({completed_task_count}/{total_task_count} tasks succeeded, {current_worker_count} workers running).{timeout_info}",
                nl=False,
            )

    if not is_json_output:
        click.echo(f"Waiting for job {job_id} to complete...")
        click.echo(f"Job Name: {job_name}")

    try:
        result = api.wait_for_job_completion(
            farm_id=farm_id,
            queue_id=queue_id,
            job_id=job_id,
            max_poll_interval=max_poll_interval,
            timeout=timeout,
            config=config,
            job_callback=job_callback,
        )

        if is_json_output:
            # Return everything as JSON
            response = {
                "jobId": job_id,
                "jobName": job_name,
                "status": result.status,
                "elapsedTime": result.elapsed_time,
                "failedTasks": [
                    {
                        "stepId": task.step_id,
                        "taskId": task.task_id,
                        "stepName": task.step_name,
                        "sessionId": task.session_id,
                    }
                    for task in result.failed_tasks
                ],
            }
            click.echo(json.dumps(response, indent=2))
        else:
            # Use verbose output with YAML formatting
            click.echo(f"Job ID: {job_id}")
            click.echo(f"Job completed with status: {result.status}")
            click.echo(f"Elapsed time: {result.elapsed_time:.1f} seconds")

            if result.failed_tasks:
                click.echo(f"Found {len(result.failed_tasks)} failed tasks:")
                failed_tasks_dict = [
                    {
                        "stepId": task.step_id,
                        "taskId": task.task_id,
                        "stepName": task.step_name,
                        "sessionId": task.session_id,
                    }
                    for task in result.failed_tasks
                ]
                click.echo(_cli_object_repr(failed_tasks_dict))
            else:
                click.echo("No failed tasks found.")

        # Determine exit code based on job status
        exit_code = 0
        if result.status == "SUCCEEDED" and not result.failed_tasks:
            exit_code = 0
        elif result.status == "FAILED" or result.failed_tasks:
            exit_code = 2
        elif result.status == "CANCELED":
            exit_code = 3
        elif result.status == "SUSPENDED":
            exit_code = 4
        elif result.status == "ARCHIVED":
            exit_code = 4
        elif result.status == "NOT_COMPATIBLE":
            exit_code = 5
        else:
            # Unknown status, treat as failure
            exit_code = 2

        sys.exit(exit_code)

    except DeadlineOperationTimedOut as e:
        if is_json_output:
            error_response = {
                "error": str(e),
                "timeout": True,
                "jobId": job_id,
                "jobName": job_name,
            }
            click.echo(json.dumps(error_response, indent=2))
        else:
            click.echo(f"Job ID: {job_id}")
            click.echo(f"Job Name: {job_name}")
            click.echo(f"Error waiting for job completion: {e}")
        sys.exit(1)
    except DeadlineOperationError as e:
        if is_json_output:
            error_response = {
                "error": str(e),
                "jobId": job_id,
                "jobName": job_name,
            }
            click.echo(json.dumps(error_response, indent=2))
        else:
            click.echo(f"Job ID: {job_id}")
            click.echo(f"Job Name: {job_name}")
            click.echo(f"Error waiting for job completion: {e}")
        sys.exit(2)


@cli_job.command(name="logs")
@click.option("--profile", help="The AWS profile to use.")
@click.option("--farm-id", help="The farm to use.")
@click.option("--region", help="The AWS region of the farm.")
@click.option("--queue-id", help="The queue to use.")
@click.option("--job-id", help="The job to get logs for.")
@click.option(
    "--session-id",
    help="The session ID to get logs for. If not provided and job-id is specified, will use the latest session based on endedAt time.",
)
@click.option(
    "--session-action-id",
    help="The session action ID to get logs for. The session ID will be derived from this.",
)
@click.option("--limit", default=100, help="Maximum number of log lines to return.")
@click.option(
    "--start-time",
    help="Start time for logs in ISO format (e.g., 2023-01-01T12:00:00Z).",
)
@click.option("--end-time", help="End time for logs in ISO format (e.g., 2023-01-01T13:00:00Z).")
@click.option("--next-token", help="Token for pagination of results.")
@click.option(
    "--output",
    type=click.Choice(["verbose", "json"], case_sensitive=False),
    default=None,
    help=_OUTPUT_FORMAT_HELP,
)
@click.option(
    "--timestamp-format",
    type=click.Choice(["utc", "local", "relative"], case_sensitive=False),
    default="utc",
    help="Timestamp format for log entries (utc, local, or relative). Default is utc.",
)
@click.option(
    "--timezone",
    type=click.Choice(["utc", "local"], case_sensitive=False),
    help="[DEPRECATED] Use --timestamp-format instead. Timezone for timestamps (utc or local).",
)
@click.pass_context
@_handle_error
def job_logs(
    ctx,
    session_id,
    session_action_id,
    limit,
    start_time,
    end_time,
    next_token,
    output,
    timestamp_format,
    timezone,
    **args,
):
    """
    Print session logs from CloudWatch for a job -- this is where the task's
    stdout/stderr (and the actual failure cause) appear. Use this when a job's
    taskRunStatus is FAILED to find out WHY it failed. Defaults to the most
    recent or ongoing session if no session ID is provided.

    \b
    Example:
      deadline job logs --job-id job-xxxx --limit 200

    Returns the most recent 100 log lines by default (adjust with --limit).

    Session auto-selection priority when --session-id is omitted:

    \b
      1. Ongoing sessions (no endedAt), preferring most recently started
      2. Most recently ended completed session

    Use --next-token with the value from a previous response to get the
    next page of log output.

    \b
    Learn more about [session logs](https://docs.aws.amazon.com/deadline-cloud/latest/userguide/view-logs.html)
    """
    # Get a temporary config object with the standard options handled
    config = _apply_cli_options_to_config(required_options={"farm_id", "queue_id"}, **args)

    farm_id = config_file.get_setting("defaults.farm_id", config=config)
    queue_id = config_file.get_setting("defaults.queue_id", config=config)
    job_id = config_file.get_setting("defaults.job_id", config=config)

    is_json_output = _resolve_output_format(output) == "json"

    # Check if --timestamp-format was explicitly provided by the user
    timestamp_format_provided = (
        ctx.get_parameter_source("timestamp_format") != click.core.ParameterSource.DEFAULT
    )

    # Handle timestamp format options and deprecation
    if timezone and timestamp_format_provided:
        raise DeadlineOperationError(
            "Cannot use both --timezone and --timestamp-format options. Use --timestamp-format instead."
        )

    # Handle deprecation of --timezone option
    if timezone:
        # Only show deprecation warning for non-JSON output to avoid interfering with JSON parsing
        if not is_json_output:
            warning_message = (
                f"Warning: --timezone is deprecated and will be removed in a future version. "
                f"Use --timestamp-format {timezone} instead."
            )
            click.echo(warning_message, err=True)
        # Map deprecated timezone values to new format
        timestamp_format = timezone

    # Convert timestamp_format to enum
    timestamp_format_enum = TimestampFormat(timestamp_format.lower())

    # Handle session action ID if provided
    if session_action_id:
        # Parse session action ID to derive session ID
        derived_session_id = _parse_session_action_id(session_action_id)

        # If both session_id and session_action_id are provided, validate consistency
        if session_id:
            if session_id != derived_session_id:
                raise DeadlineOperationError(
                    f"Session ID mismatch: --session-id '{session_id}' does not match "
                    f"session ID '{derived_session_id}' derived from --session-action-id '{session_action_id}'"
                )
        else:
            # If only session_action_id is provided, set session_id from parsed value
            session_id = derived_session_id

    # Get job name if job_id is available
    deadline = api.get_boto3_client("deadline", config=config)
    job = deadline.get_job(farmId=farm_id, queueId=queue_id, jobId=job_id)
    job_name = job["name"]

    # If session_id is not provided but job_id is, try to find the session
    if not session_id and job_id:
        try:
            # Use paginator to get all sessions
            paginator = deadline.get_paginator("list_sessions")
            sessions = []

            for page in paginator.paginate(farmId=farm_id, queueId=queue_id, jobId=job_id):
                sessions.extend(page.get("sessions", []))

            if not sessions:
                raise DeadlineOperationError(f"No sessions found for job {job_id}")
            elif len(sessions) == 1:
                session_id = sessions[0]["sessionId"]
                if not is_json_output:
                    click.echo(f"Using the only available session: {session_id}")
            else:
                # Multiple sessions found, select the latest one
                # Prioritize ongoing sessions (no endedAt) over completed ones
                # Among ongoing sessions, select the one that started most recently
                # Among completed sessions, select the one that ended most recently
                ongoing_sessions = [s for s in sessions if "endedAt" not in s]
                completed_sessions = [s for s in sessions if "endedAt" in s]

                if ongoing_sessions:
                    # Always prefer ongoing sessions, select the most recently started one
                    latest_session = max(
                        ongoing_sessions,
                        key=lambda s: s.get(
                            "startedAt",
                            datetime.datetime.min.replace(tzinfo=datetime.timezone.utc),
                        ),
                    )
                else:
                    # No ongoing sessions, select the most recently completed one
                    latest_session = max(
                        completed_sessions,
                        key=lambda s: s.get(
                            "endedAt",
                            datetime.datetime.min.replace(tzinfo=datetime.timezone.utc),
                        ),
                    )

                session_id = latest_session["sessionId"]
                if not is_json_output:
                    click.echo(f"Using the latest session: {session_id}")
        except ClientError as exc:
            raise DeadlineOperationError(
                f"Failed to list sessions for job {job_id}:\n{exc}"
            ) from exc

    # Ensure we have a session ID at this point
    if not session_id:
        raise DeadlineOperationError(
            "Session ID is required. Provide it with --session-id or specify a --job-id with at least one session."
        )

    if session_action_id:
        log_entity = f"session action {session_action_id}"
    else:
        log_entity = f"session {session_id}"

    if not is_json_output:
        click.echo(
            f"Retrieving logs for {log_entity} from log group /aws/deadline/{farm_id}/{queue_id}..."
        )
        # Display job information if available
        click.echo(f"Job ID: {job_id}")
        click.echo(f"Job Name: {job_name}")

    # If session_action_id is provided, retrieve session action details to get timestamp range
    if session_action_id:
        try:
            session_action = deadline.get_session_action(
                farmId=farm_id,
                queueId=queue_id,
                jobId=job_id,
                sessionActionId=session_action_id,
            )
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "ResourceNotFoundException":
                raise DeadlineOperationError(
                    f"Session action '{session_action_id}' not found in job '{job_id}'"
                ) from exc
            else:
                raise DeadlineOperationError(
                    f"Failed to retrieve session action '{session_action_id}':\n{exc}"
                ) from exc

        # Extract timestamps from session action
        action_start = session_action.get("startedAt")
        action_end = session_action.get("endedAt")

        # If session action hasn't started yet, raise an error
        if not action_start:
            raise DeadlineOperationError(
                f"Session action '{session_action_id}' has not started yet. No logs are available."
            )

        # Set reference time for relative format (session action start time)
        reference_start_time = action_start

        if not is_json_output:
            click.echo(f"Session action start: {action_start}")
        if action_end:
            if not is_json_output:
                click.echo(f"Session action end: {action_end}")
        else:
            if not is_json_output:
                click.echo("Session action is still running")
            # If session action is still in progress, use current time as end time
            action_end = datetime.datetime.now(datetime.timezone.utc)
        if not is_json_output:
            click.echo(f"Session action duration: {action_end - action_start}")

        # Get the effective time range to process, which is the intersection of
        # the session action time range and the user-provided time range
        if start_time:
            # Parse user's start_time
            user_start = datetime.datetime.fromisoformat(start_time.replace("Z", "+00:00"))
            # Use the later of the two start times
            effective_start = max(user_start, action_start)
        else:
            effective_start = action_start

        if end_time:
            # Parse user's end_time
            user_end = datetime.datetime.fromisoformat(end_time.replace("Z", "+00:00"))
            # Use the earlier of the two end times
            effective_end = min(user_end, action_end)
        else:
            effective_end = action_end

        # Validate that effective_start <= effective_end
        if effective_start > effective_end:
            error_msg = (
                f"The specified time range does not overlap with the session action's time range.\n"
                f"Session action time range: {action_start.isoformat()} to {action_end.isoformat()}"
            )
            error_msg += f"\nSpecified time range: {start_time or 'N/A'} to {end_time or 'N/A'}"
            raise DeadlineOperationError(error_msg)

        # Use the combined timestamps for log retrieval
        start_time = effective_start
        end_time = effective_end
    else:
        # Get session start time for the timestamp formatter
        try:
            session_details = deadline.get_session(
                farmId=farm_id, queueId=queue_id, jobId=job_id, sessionId=session_id
            )
            try:
                reference_start_time = session_details["startedAt"]
            except KeyError:
                raise DeadlineOperationError(
                    f"Session '{session_id}' has not started yet."
                ) from None
        except ClientError as exc:
            raise DeadlineOperationError(
                f"Failed to retrieve session details for session ID '{session_id}':\n{exc}"
            ) from exc

        # Parse user-supplied ISO timestamps the same way the session-action path does.
        if isinstance(start_time, str):
            start_time = datetime.datetime.fromisoformat(start_time.replace("Z", "+00:00"))
        if isinstance(end_time, str):
            end_time = datetime.datetime.fromisoformat(end_time.replace("Z", "+00:00"))

    # Create timestamp formatter now that we have all necessary information
    timestamp_formatter = TimestampFormatter(timestamp_format_enum, reference_start_time)

    try:
        result = api.get_session_logs(
            farm_id=farm_id,
            queue_id=queue_id,
            session_id=session_id,
            limit=limit,
            start_time=start_time,
            end_time=end_time,
            next_token=next_token,
            config=config,
        )

        if is_json_output:
            # Return everything as JSON
            response = {
                "jobId": job_id,
                "jobName": job_name,
                "events": [
                    {
                        "timestamp": timestamp_formatter.format_timestamp(event.timestamp),
                        "message": event.message,
                        "ingestionTime": (
                            timestamp_formatter.format_timestamp(event.ingestion_time)
                            if event.ingestion_time
                            else None
                        ),
                        "eventId": event.event_id,
                    }
                    for event in result.events
                ],
                "count": result.count,
                "nextToken": result.next_token,
                "logGroup": result.log_group,
                "logStream": result.log_stream,
            }
            click.echo(json.dumps(response, indent=2))
        else:
            # Display reference time for relative format
            if (
                timestamp_format_enum == TimestampFormat.RELATIVE
                and timestamp_formatter.reference_start_time
            ):
                reference_display = timestamp_formatter.reference_start_time.isoformat()
                click.echo(f"Logs relative to start time: {reference_display}")

            # Separate the logs by a blank line to make the start of the log easy to find.
            click.echo()

            # Display the logs in verbose format
            if not result.events:
                click.echo("No logs found for the specified session.")
                return

            for event in result.events:
                timestamp = timestamp_formatter.format_timestamp(event.timestamp)
                click.echo(f"[{timestamp}] {event.message}")

            click.echo(f"\nRetrieved {result.count} log events.")

            # If there are more logs available, inform the user
            if result.next_token:
                click.echo(
                    f'More logs are available. Use --next-token "{result.next_token}" to retrieve the next page.'
                )

    except Exception as e:
        if is_json_output:
            error_response = {"error": str(e)}
            click.echo(json.dumps(error_response, indent=2))
            sys.exit(1)
        else:
            raise DeadlineOperationError(f"Error retrieving logs: {e}")


# The 'trace-schedule' command lives in _trace_schedule.py to keep this file
# focused. Register it with the 'cli_job' group here.
from ._trace_schedule import cli_job_trace_schedule  # noqa: E402

cli_job.add_command(cli_job_trace_schedule)
