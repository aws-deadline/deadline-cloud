# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

"""
Provides the function to submit a job bundle to AWS Deadline Cloud.
"""

from __future__ import annotations

import json
import logging
import time
import os
import re
import textwrap
import math
from configparser import ConfigParser
from typing import Any, Callable, Dict, List, Optional, Tuple, Iterable
from collections.abc import Collection, Mapping
from pathlib import Path
import shlex
import shutil
from datetime import datetime

from botocore.client import BaseClient
from botocore.exceptions import ClientError

from .. import api
from ._queue_settings import _job_attachment_settings_from_queue
from ..exceptions import (
    DeadlineOperationError,
    CreateJobWaiterCanceled,
    DeadlineOperationCanceled,
    UserInitiatedCancel,
)
from ..config import get_setting, set_setting, config_file
from ..job_bundle import deadline_yaml_dump
from ..job_bundle.loader import (
    read_yaml_or_json,
    read_yaml_or_json_object,
    parse_yaml_or_json_content,
    validate_directory_symlink_containment,
)
from ..job_bundle._hooks import (
    HookMetadata,
    _generate_hooks_confirmation_message,
    collect_submission_hook_sources,
)
from ..job_bundle.parameters import (
    _has_expr_extension,
    _parse_path_list,
    apply_job_parameters,
    merge_queue_job_parameters,
    read_job_bundle_parameters,
    JobParameter,
)
from ..job_bundle.saver import save_yaml_or_json_to_file
from ..job_bundle.submission import (
    DEFAULT_APP_NAME,
    DEFAULT_SUPPORTED_APP_PARAMETER_NAMES,
    AssetReferences,
    split_parameter_args,
)
from ...job_attachments.exceptions import MisconfiguredInputsError
from ...job_attachments.models import (
    JobAttachmentsFileSystem,
    AssetRootManifest,
    AssetUploadGroup,
    StorageProfile,
    FileSystemLocationType,
)
from ...job_attachments.progress_tracker import (
    ProgressReportMetadata,
    ProgressStatus,
    # imported from its source module (not via .upload) for explicit re-export
    SummaryStatistics,
)
from ...job_attachments.upload import S3AssetManager
from ._session import session_context
from ._monitor_urls import _get_job_monitor_url
from ...job_attachments._path_summarization import human_readable_file_size
from ...job_attachments.api._hashing import _hash_attachments
from .._path_utils import (
    is_absolute_path,
    is_bare_unc_anchor,
    is_any_path_contained,
    is_path_contained,
    is_uri,
    normalized_path,
    path_components,
)

logger = logging.getLogger(__name__)


def hashing_telemetry_callback(hashing_summary: SummaryStatistics):
    """Records hashing summary statistics to the Deadline Cloud telemetry client."""
    api.get_deadline_cloud_library_telemetry_client().record_hashing_summary(hashing_summary)


def _is_known_path(path: Path | str, known_roots: Iterable[Path | str]) -> bool:
    """Return True iff ``path`` equals or is a descendant of any root in ``known_roots``.

    Containment is anchored on whole components, so a sibling that merely shares a
    string prefix (root ``/trusted/project`` vs candidate ``/trusted/project-secret``)
    is outside the root.
    """
    # Passed explicitly, and read at call time, so tests can patch it for another platform.
    return is_any_path_contained(path, known_roots, path_module=os.path)


def _reject_relative_hook_path_values(
    hook_stdout_parameters: Mapping[str, Any],
    job_bundle_parameters: Iterable[Mapping[str, Any]],
    *,
    path_module: Any = os.path,
    allow_uri_path_values: bool = False,
) -> None:
    """Raise if a hook emitted a PATH value, or a LIST[PATH] item, that is not absolute.

    A hook's stdout parameters are layered as job_parameters overrides, which follow CLI
    ``--parameter`` semantics: a relative PATH resolves against the current working
    directory. A hook does not run from -- and does not control -- the submitting shell's
    cwd, so a relative PATH from a hook is ambiguous (unlike an on-disk
    parameter_values.yaml rewrite, which resolves against the bundle dir).

    With ``allow_uri_path_values``, for a template that uses the EXPR extension, a URI such
    as ``s3://bucket/key`` is accepted, since it is never resolved against a directory.

    Not ``os.path.isabs``: before Python 3.11 it reads a UNC path naming a share as
    relative, rejecting a valid value on the very setup #1321 reports.
    """
    bundle_parameter_types = {
        p.get("name"): p.get("type") for p in job_bundle_parameters if "name" in p
    }
    for name, value in hook_stdout_parameters.items():
        parameter_type = bundle_parameter_types.get(name)
        if parameter_type == "PATH" and isinstance(value, str):
            paths = [value]
        elif parameter_type == "LIST[PATH]":
            paths = _parse_path_list(value) or []
        else:
            continue
        for index, path in enumerate(paths):
            if allow_uri_path_values and is_uri(path):
                continue
            if path != "" and not is_absolute_path(path, path_module=path_module):
                what = "PATH value" if parameter_type == "PATH" else f"LIST[PATH] item {index}"
                raise DeadlineOperationError(
                    f"Pre-submission hook emitted a relative {what} for parameter "
                    f"'{name}': '{path}'. Hooks must emit absolute paths for PATH "
                    f"parameters on stdout, since a hook does not run from the submitting "
                    f"working directory. Use an absolute path (e.g. join with "
                    f"DEADLINE_JOB_BUNDLE_DIR) or rewrite parameter_values.yaml on disk."
                )


def _classify_asset_paths(
    input_directories: Collection[str],
    output_paths: Collection[Path | str],
    known_asset_paths: Iterable[str],
) -> tuple[list[str], list[str], list[str], list[str]]:
    """Classifies paths into 4 categories: known input path, known output path, unknown input path, and unknown output path"""
    known_asset_paths = list(known_asset_paths)

    input_directories_by_components = {
        tuple(path_components(directory, path_module=os.path)): directory
        for directory in input_directories
    }
    known_input_directories: list[str] = []
    unknown_input_directories: list[str] = []
    known_summary_components: list[tuple[str, ...]] = []
    unknown_summary_components: list[tuple[str, ...]] = []
    for components in sorted(input_directories_by_components):
        path = input_directories_by_components[components]
        if _is_known_path(path, known_asset_paths):
            summary_paths = known_input_directories
            summary_components = known_summary_components
        else:
            summary_paths = unknown_input_directories
            summary_components = unknown_summary_components
        if (
            not summary_components
            or components[: len(summary_components[-1])] != summary_components[-1]
        ):
            summary_paths.append(path)
            summary_components.append(components)

    output_directories_by_components: dict[tuple[str, ...], str] = {}
    for output_path in output_paths:
        directory = normalized_path(output_path, path_module=os.path)
        components = tuple(path_components(directory, path_module=os.path))
        output_directories_by_components.setdefault(components, directory)

    known_output_directories: list[str] = []
    unknown_output_directories: list[str] = []
    for components in sorted(output_directories_by_components):
        path = output_directories_by_components[components]
        if _is_known_path(path, known_asset_paths):
            known_output_directories.append(path)
        else:
            unknown_output_directories.append(path)

    return (
        known_input_directories,
        unknown_input_directories,
        known_output_directories,
        unknown_output_directories,
    )


def _truncated_asset_path_list(
    input_directories: list[str], output_directories: list[str]
) -> list[str]:
    all_paths = [*input_directories, *(f"(output) {path}" for path in output_directories)]
    displayed_paths = all_paths[: 5 if len(all_paths) == 5 else 4]
    remaining_count = len(all_paths) - len(displayed_paths)
    if remaining_count:
        displayed_paths.append(f"  ... and {remaining_count} more")
    return displayed_paths


def _generate_message_for_asset_paths(
    upload_group: AssetUploadGroup,
    storage_profile: Optional[StorageProfile],
    known_asset_paths: Iterable[str],
) -> tuple[str, bool]:
    """Generate the Job Attachments confirmation message and its default response."""
    all_input_directories: set[str] = set()
    all_output_paths: set[Path | str] = set()
    for group in upload_group.asset_groups:
        all_input_directories.update(
            normalized_path(
                os.path.dirname(os.fspath(path)) or os.curdir,
                path_module=os.path,
            )
            for path in group.inputs
        )
        all_output_paths.update(group.outputs)

    known_asset_paths = list(known_asset_paths)
    (
        known_input_directories,
        unknown_input_directories,
        known_output_directories,
        unknown_output_directories,
    ) = _classify_asset_paths(all_input_directories, all_output_paths, known_asset_paths)
    has_unknown_paths = bool(unknown_input_directories or unknown_output_directories)

    local_storage_profile_paths = (
        {
            normalized_path(location.path, path_module=os.path)
            for location in storage_profile.fileSystemLocations
            if location.type == FileSystemLocationType.LOCAL
        }
        if storage_profile
        else set()
    )
    if storage_profile:
        known_input_directories = [
            f"[{storage_profile.displayName}] {path}"
            if _is_known_path(path, local_storage_profile_paths)
            else path
            for path in known_input_directories
        ]
        known_output_directories = [
            f"[{storage_profile.displayName}] {path}"
            if _is_known_path(path, local_storage_profile_paths)
            else path
            for path in known_output_directories
        ]

    header_section = (
        "Approval for Job Attachment S3 transfers needed."
        "\n\n"
        "Files in the following paths will be uploaded to your queue's S3 bucket. "
        "Output files will be uploaded by workers after task completion. "
        "Files in 'SHARED' paths (defined by storage profiles) and duplicates (matching file hashes in S3) are skipped."
    )

    known_paths_list = "\n    ".join(
        _truncated_asset_path_list(known_input_directories, known_output_directories)
    )
    known_paths_section = f"    Known paths:\n    {known_paths_list or '    (none)'}"

    unknown_paths_section = ""
    if has_unknown_paths:
        unknown_paths_list = "\n     ".join(
            _truncated_asset_path_list(unknown_input_directories, unknown_output_directories)
        )
        label = " * WARNING: Unknown paths found * "
        full_line = "_" * 59
        title_line = full_line[: math.floor((len(full_line) - len(label)) / 2)]
        unknown_paths_section = (
            "    Unknown paths:\n"
            f"     {unknown_paths_list}\n\n"
            f"{title_line}{label}{title_line}\n"
            "| Confirm the unknown paths are correct.\n"
            "| Add these paths to your known asset paths list in Settings\n"
            "| or to the Storage Profile as LOCAL to avoid this warning.\n"
            f"|{full_line[:-1]}"
        )

    local_uploads_summary = ""
    worker_uploads_summary = ""
    if upload_group.total_input_files:
        file_label = "file" if upload_group.total_input_files == 1 else "files"
        local_uploads_summary = f"Local uploads: {upload_group.total_input_files} {file_label} ({human_readable_file_size(upload_group.total_input_bytes)}) before deduplication"
    output_directory_count = len(known_output_directories) + len(unknown_output_directories)
    if output_directory_count:
        directory_label = "directory" if output_directory_count == 1 else "directories"
        worker_uploads_summary = (
            f"Worker uploads: Files created in {output_directory_count} output {directory_label}"
        )

    upload_summary_section = "\n".join(
        section
        for section in ["Summary:", local_uploads_summary, worker_uploads_summary]
        if section
    )
    message_sections = [
        header_section,
        "*" * 59,
        known_paths_section,
        unknown_paths_section,
        "*" * 59,
        upload_summary_section,
    ]
    message = "\n\n".join(section for section in message_sections if section)
    return f"{message}\n", not has_unknown_paths


@api.record_success_fail_telemetry_event(metric_name="asset_upload")
def _upload_attachments(
    asset_manager: S3AssetManager,
    manifests: List[AssetRootManifest],
    print_function_callback: Callable,
    upload_progress_callback: Optional[Callable],
    config: Optional[ConfigParser] = None,
    from_gui: bool = False,
    force_s3_check: Optional[bool] = None,
) -> Dict[str, Any]:
    """
    Starts the job attachments upload and handles the progress reporting callback.
    Returns the attachment settings from the upload.
    """

    def _default_update_upload_progress(
        upload_metadata: ProgressReportMetadata,
    ) -> bool:
        return True

    if not upload_progress_callback:
        upload_progress_callback = _default_update_upload_progress

    upload_summary, attachment_settings = asset_manager.upload_assets(
        manifests=manifests,
        on_uploading_assets=upload_progress_callback,
        s3_check_cache_dir=config_file.get_cache_directory(),
        force_s3_check=force_s3_check,
    )
    api.get_deadline_cloud_library_telemetry_client(config=config).record_upload_summary(
        upload_summary,
        from_gui=from_gui,
    )

    if upload_summary.total_files > 0:
        print_function_callback("Upload Summary:")
        print_function_callback(textwrap.indent(str(upload_summary), "    "))
    else:
        # Ensure to call the callback once if no files were processed
        upload_progress_callback(
            ProgressReportMetadata(
                status=ProgressStatus.UPLOAD_IN_PROGRESS,
                progress=100,
                transferRate=0,
                progressMessage="No files to upload",
                processedFiles=0,
            )
        )

    return attachment_settings.to_dict()


@api.record_success_fail_telemetry_event(metric_name="asset_snapshot")
def _snapshot_attachments(
    snapshot_dir: str,
    asset_manager: S3AssetManager,
    manifests: List[AssetRootManifest],
    print_function_callback: Callable,
    snapshot_progress_callback: Optional[Callable],
    config: Optional[ConfigParser] = None,
    from_gui: bool = False,
) -> Dict[str, Any]:
    """
    Starts the job attachments upload and handles the progress reporting callback.
    Returns the attachment settings from the upload.
    """

    def _default_update_snapshot_progress(
        upload_metadata: ProgressReportMetadata,
    ) -> bool:
        return True

    if not snapshot_progress_callback:
        snapshot_progress_callback = _default_update_snapshot_progress

    upload_summary, attachment_settings = asset_manager.snapshot_assets(
        snapshot_dir=snapshot_dir,
        manifests=manifests,
        on_snapshotting_assets=snapshot_progress_callback,
    )

    if upload_summary.total_files > 0:
        print_function_callback("Snapshot Summary:")
        print_function_callback(textwrap.indent(str(upload_summary), "    "))
    else:
        # Ensure to call the callback once if no files were processed
        snapshot_progress_callback(
            ProgressReportMetadata(
                status=ProgressStatus.UPLOAD_IN_PROGRESS,
                progress=100,
                transferRate=0,
                progressMessage="No files to upload",
                processedFiles=0,
            )
        )

    return attachment_settings.to_dict()


def _filter_redundant_known_paths(known_asset_paths: Iterable[str]) -> list[str]:
    """
    Filters out redundant paths from the known asset paths list.

    This algorithm identifies any paths that have a different path as a prefix,
    and removes them from the list. Pseudo-code is:

        1. Sort the paths from fewest to most components, so any prefix of a path has
           to happen before that path.
        2. For each path, split it into parts (i.e. '/mnt/prod/project' becomes
           ['/', 'mnt', 'prod', 'project']), and then insert it part by part into
           a nested dict called dir_tree organized as a TRIE. The value True in the
           TRIE indicates that a path with that as its final part is in the list.
        3. While inserting a path into the TRIE, detect whether another path already
           had a prefix of the parts, and filter out the path when that occurs.

    Components come from ``path_components`` rather than ``Path.parts`` so a Windows UNC
    host is an ancestor of its shares (``Path.parts`` collapses '\\\\server\\share' into one
    atom) and case variants of one location dedupe on Windows.

    Roots are expanded for '~' (the config file and the CLI submitter's default data
    directory supply one unexpanded), and dropped unless absolute and naming a location.
    The bare UNC anchor is dropped for the second reason: it contains nothing, and being a
    single component it would prefix every real UNC root in the trie below and filter them
    all out, leaving only a root that matches nothing. A non-absolute root
    matches no candidate anyway, but dropping it here means a future caller cannot turn it
    into a trusted tree by resolving it -- ``os.path.abspath("")`` is the whole working
    directory, which would suppress the unknown-path warning and let a non-interactive
    submit upload undesignated files. An empty root arrives from a PATH parameter whose
    allowedValues suppressed absolutization, and from ``--known-asset-path``/MCP input.
    """
    # Passed explicitly, and read at call time, so tests can patch it for another platform.
    expanded = (os.path.expanduser(path) for path in known_asset_paths if path)
    # normalized_path, not abspath: dedupes equivalent spellings without consulting the cwd.
    # Not os.path.normpath, which before Python 3.11 collapses the leading pair on a
    # host-level UNC root ('\\host' -> '\host'), moving it out of the UNC space so it then
    # matches none of its own shares -- and this list is what _is_known_path compares.
    ordered = list(
        dict.fromkeys(
            normalized_path(path, path_module=os.path)
            for path in expanded
            if is_absolute_path(path, path_module=os.path)
            and not is_bare_unc_anchor(path, path_module=os.path)
        )
    )
    components = {path: path_components(path, path_module=os.path) for path in ordered}
    # This directory tree gets filled with the known asset paths, with
    # a True value as a marker for the last part of already seen paths.
    dir_tree: dict[str, Any] = {}
    filtered_paths: list[str] = []
    # Fewest components first, so prefixes are seen first. Ties keep input order, so of two
    # spellings of one location the caller's first -- highest precedence -- is retained.
    for path in sorted(ordered, key=lambda p: (len(components[p]), ordered.index(p))):
        parts = components[path]
        current: Optional[dict[str, Any]] = dir_tree
        for part in parts[:-1]:
            # If we see a True value, another path is a prefix so we can skip it.
            if current.get(part) is True:  # type: ignore
                current = None
                break
            current = current.setdefault(part, {})  # type: ignore
        # If we didn't find a prefix or equal path, add this one and mark it in dir_tree
        if current is not None and current.get(parts[-1]) is not True:
            filtered_paths.append(path)
            current[parts[-1]] = True
    return filtered_paths


def _save_debug_snapshot(
    debug_snapshot_dir: str,
    create_job_args: dict,
    asset_manager: Optional[S3AssetManager],
    queue: dict,
    storage_profile_id: str,
    storage_profile: Optional[StorageProfile],
):
    # ``asset_manager`` is only dereferenced when the create_job args carry
    # attachments; a snapshot with no attachments passes None here.
    # Save the full set of arguments for passing to the deadline.create_job API
    with open(
        os.path.join(debug_snapshot_dir, "create_job_args.json"), "w", encoding="utf-8"
    ) as fh:
        json.dump(create_job_args, fh, indent=1)

    # Add all the parameters, saving JSON values and multi-line strings in files.
    cli_args: list[tuple] = []
    for param_name, param_value in create_job_args.items():
        words = re.findall("(?:^|[A-Z])[a-z]+", param_name)
        kebab_name = "-".join(word.lower() for word in words)
        if isinstance(param_value, (dict, list)):
            param_file = f"{kebab_name}_param.json"
            with open(os.path.join(debug_snapshot_dir, param_file), "w", encoding="utf-8") as fh:
                json.dump(param_value, fh, indent=1)
            cli_args.append((f"--{kebab_name}", f"file://{param_file}"))
        elif isinstance(param_value, str) and "\n" in param_value:
            param_file = f"{kebab_name}_param.data"
            with open(os.path.join(debug_snapshot_dir, param_file), "w", encoding="utf-8") as fh:
                fh.write(param_value)
            cli_args.append((f"--{kebab_name}", f"file://{param_file}"))
        else:
            cli_args.append((f"--{kebab_name}", str(param_value)))

    def write_commands(write_line: Callable, continuation: str):
        if "attachments" in create_job_args:
            for subdir in ("Data", "Manifests"):
                write_line(f"aws s3 cp {continuation}")
                write_line(f"    --recursive {continuation}")
                write_line(f"    ./{subdir} {continuation}")
                write_line(
                    f"    s3://{asset_manager.job_attachment_settings.s3BucketName}/{asset_manager.job_attachment_settings.rootPrefix}/{subdir}"  # type: ignore
                )
                write_line()
        write_line(f"aws deadline create-job {continuation}")
        for param_opts in cli_args[:-1]:
            write_line(f"    {shlex.join(param_opts)} {continuation}")
        write_line(f"    {shlex.join(cli_args[-1])}")

    # Write a shell script that submits the job using AWS CLI commands
    with open(os.path.join(debug_snapshot_dir, "submit_job.sh"), "wb") as sh_fh:

        def sh_line(val: str = ""):
            sh_fh.write(val.encode("utf-8"))  # type: ignore
            sh_fh.write(b"\n")  # type: ignore

        sh_line("#!/bin/sh")
        sh_line("# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.")
        sh_line("set -xeuo pipefail")
        sh_line('cd "$(dirname "$0")"')
        sh_line()
        write_commands(sh_line, "\\")

    # Write a batch file that submits the job using AWS CLI commands
    with open(os.path.join(debug_snapshot_dir, "submit_job.bat"), "wb") as bat_fh:

        def bat_line(val: str = ""):
            bat_fh.write(val.encode("utf-8"))  # type: ignore
            bat_fh.write(b"\r\n")  # type: ignore

        bat_line("REM Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.")
        bat_line('cd /d "%~dp0"')
        bat_line()
        write_commands(bat_line, "^")

    # Write the queue and storage profile resources
    with open(os.path.join(debug_snapshot_dir, "queue.json"), "w") as fh:
        queue_with_str = {
            key: (value.isoformat() if isinstance(value, datetime) else value)
            for key, value in queue.items()
            if key != "ResponseMetadata"
        }
        json.dump(queue_with_str, fh, indent=1)
    if storage_profile_id and storage_profile is not None:
        with open(os.path.join(debug_snapshot_dir, "storage_profile.json"), "w") as fh:
            json.dump(storage_profile.to_dict(), fh, indent=1)


_AS_SUBMITTED_REWRITTEN_FILES = {
    f"{name}.{ext}"
    for name in ("template", "parameter_values", "asset_references", "hooks")
    for ext in ("yaml", "json")
} | {".hooks_origin"}


def _save_as_submitted_bundle(
    bundle_dir: str,
    *,
    job_bundle_dir: str,
    template_contents: str,
    file_type: str,
    parameters: list[JobParameter],
    create_job_args: Dict[str, Any],
    asset_references: AssetReferences,
) -> None:
    """Save a job bundle that reproduces a submission without re-running its bundle hooks."""
    source_dir = os.path.abspath(job_bundle_dir)
    bundle_dir = os.path.abspath(bundle_dir)
    if is_path_contained(bundle_dir, source_dir):
        raise DeadlineOperationError(
            f"The directory {bundle_dir} is inside the job bundle {source_dir}."
        )
    os.makedirs(bundle_dir, exist_ok=True)
    if os.listdir(bundle_dir):
        raise DeadlineOperationError(f"The directory {bundle_dir} is not empty.")

    # Submission treats the bundle directory as a known asset path, so files the job uses
    # from the bundle are copied and their paths moved, to avoid an unknown-path prompt.
    shutil.copytree(
        source_dir,
        bundle_dir,
        ignore=lambda dir, names: (
            _AS_SUBMITTED_REWRITTEN_FILES if os.path.abspath(dir) == source_dir else set()
        ),
        dirs_exist_ok=True,
    )

    def move_path(path: str) -> str:
        if is_path_contained(path, source_dir):
            return os.path.join(bundle_dir, os.path.relpath(path, source_dir))
        return path

    def move_parameter_value(parameter: JobParameter) -> Any:
        value = parameter["value"]
        if parameter.get("type") == "PATH" and isinstance(value, str) and not is_uri(value):
            return move_path(value)
        if parameter.get("type") == "LIST[PATH]" and isinstance(value, list):
            return [v if is_uri(v) else move_path(v) for v in value]
        return value

    with open(
        os.path.join(bundle_dir, f"template.{file_type.lower()}"), "w", encoding="utf8"
    ) as fh:
        fh.write(template_contents)

    # Job properties come from what was sent to CreateJob, since arguments, config defaults,
    # and hooks can all override the bundle's deadline:* values.
    parameter_values = [
        {"name": p["name"], "value": move_parameter_value(p)}
        for p in parameters
        if "value" in p and not p["name"].startswith(f"{DEFAULT_APP_NAME}:")
    ]
    parameter_values.extend(
        {"name": f"{DEFAULT_APP_NAME}:{name}", "value": create_job_args[name]}
        for name in DEFAULT_SUPPORTED_APP_PARAMETER_NAMES
        if name in create_job_args
    )
    save_yaml_or_json_to_file(
        bundle_dir, "parameter_values", file_type, {"parameterValues": parameter_values}
    )

    moved_asset_references = AssetReferences(
        input_filenames={move_path(p) for p in asset_references.input_filenames},
        input_directories={move_path(p) for p in asset_references.input_directories},
        output_directories={move_path(p) for p in asset_references.output_directories},
        referenced_paths={move_path(p) for p in asset_references.referenced_paths},
    )
    save_yaml_or_json_to_file(
        bundle_dir, "asset_references", file_type, moved_asset_references.to_dict()
    )


@api.record_function_latency_telemetry_event()
def create_job_from_job_bundle(
    job_bundle_dir: str,
    job_parameters: list[dict[str, Any]] = [],
    *,
    name: Optional[str] = None,
    queue_parameter_definitions: Optional[list[JobParameter]] = None,
    job_attachments_file_system: Optional[str] = None,
    config: Optional[ConfigParser] = None,
    priority: Optional[int] = None,
    max_failed_tasks_count: Optional[int] = None,
    max_retries_per_task: Optional[int] = None,
    max_worker_count: Optional[int] = None,
    target_task_run_status: Optional[str] = None,
    require_paths_exist: bool = False,
    submitter_name: Optional[str] = None,
    submitter_version: Optional[str] = None,
    known_asset_paths: Collection[str] = [],
    debug_snapshot_dir: Optional[str] = None,
    from_gui: bool = False,
    print_function_callback: Callable[[str], None] = print,
    interactive_confirmation_callback: Optional[Callable[[str, bool], bool]] = None,
    hashing_progress_callback: Optional[Callable[[ProgressReportMetadata], bool]] = None,
    upload_progress_callback: Optional[Callable[[ProgressReportMetadata], bool]] = None,
    create_job_result_callback: Optional[Callable[[], bool]] = None,
    force_s3_check: Optional[bool] = None,
    as_submitted_bundle_dir: Optional[str] = None,
) -> Optional[str]:
    """
    Creates a [Deadline Cloud job] in the [queue] configured as default for the workstation
    from the [job bundle] in the provided directory.

    The return value is the submitted job id except when debug_snapshot_dir is provided.
    When creating a debug snapshot, no job is submitted.

    To customize with a different farm, queue, or setting from the local configuration, load the configuration
    by calling [config_file.read_config][deadline.client.config.config_file.read_config], modifying the config
    values like [set_setting][deadline.client.config.set_setting]("defaults.farm_id", farm_id, config=config),
    and passing the temporary modified config object to create the job.

    [Deadline Cloud job]: https://docs.aws.amazon.com/deadline-cloud/latest/userguide/deadline-cloud-jobs.html
    [queue]: https://docs.aws.amazon.com/deadline-cloud/latest/userguide/queues.html
    [job bundle]: https://docs.aws.amazon.com/deadline-cloud/latest/developerguide/build-job-bundle.html

    Example:
        To submit the [CLI job sample] from the [Deadline Cloud samples] github repo,
        first clone using git or download a zip snapshot of the samples, then run the following Python code
        from the `deadline-cloud-samples` directory.

        ```python
        from deadline.client.api import create_job_from_job_bundle
        job_parameters = [{"name": "BashScript", "value": "echo 'Hello from this example submission.'"},
                          {"name": "DataDir", "value": "./queue_environments"}]
        create_job_from_job_bundle("./job_bundles/cli_job",
                                   job_parameters=job_parameters,
                                   name="Sample Python job submission")
        ```

        [CLI job sample]: https://github.com/aws-deadline/deadline-cloud-samples/tree/mainline/job_bundles#cli-job
        [Deadline Cloud samples]: https://github.com/aws-deadline/deadline-cloud-samples/

    Args:
        job_bundle_dir (str): The directory containing the job bundle.
        job_parameters (List[Dict[str, Any]], optional): A list of job parameters in the following format:
            [{"name": "<name>", "value": "<value>"}, ...]
        name (str, optional): The name of the job to submit, replacing the name defined in the job bundle.
        queue_parameter_definitions (list[JobParameter], optional): A list of queue_parameters to use
                instead of retrieving queue_parameters from the queue with get_queue_parameter_definitions.
        job_attachments_file_system (str, optional): define which file system to use;
                (valid values: "COPIED", "VIRTUAL") instead of using the value in the config file.
        config (ConfigParser, optional): The AWS Deadline Cloud configuration
                object to use instead of the config file.
        priority (int, optional): explicit value for the priority of the job.
        max_failed_tasks_count (int, optional): explicit value for the maximum allowed failed tasks.
        max_retries_per_task (int, optional): explicit value for the maximum retries per task.
        max_worker_count (int, optional): explicit value for the max worker count of the job.
        target_task_run_status (str, optional): explicit value for the target task run status of the job.
                Valid values are "READY" or "SUSPENDED".
        require_paths_exist (bool, optional): Whether to require that all input paths exist.
        submitter_name (str, optional): Name of the application submitting the bundle.
        known_asset_paths (list[str], optional): A list of paths that should not generate
                warnings when outside storage profile locations. Defaults to an empty list.
        debug_snapshot_dir (str, optional): EXPERIMENTAL - A directory in which to save a debug snapshot of the data and commands
                needed to exactly replicate the deadline:CreateJob service API call.
        print_function_callback (Callable str -> None, optional): Callback to print messages produced in this function.
                By default calls print(), Can be replaced by click.echo or a logging function of choice.
        interactive_confirmation_callback (Callable [str, bool] -> bool): Callback arguments are (confirmation_message, default_response).
                This function should present the provided prompt, using default_response as the default value to respond with if the user
                does not make an explicit choice, and return True if the user wants to continue, False to cancel.
        hashing_progress_callback (Callable -> bool): Callbacks periodically called while hashing during job creation. If returns false,
                the operation will be cancelled. If return true, the operation continues. Default behavior for each
                is to not cancel the operation. hashing_progress_callback and upload_progress_callback both receive
                ProgressReport as a parameter, which can be used for projecting remaining time, as in done in the CLI.
        upload_progress_callback (Callable -> bool): Callbacks periodically called while uploading during job creation.
                See hashing_progress_callback for more details.
        create_job_result_callback (Callable -> bool): Callbacks periodically called while waiting for the deadline.create_job
                result. See hashing_progress_callback for more details.
        force_s3_check (bool, optional): If True, skip S3CheckCache and always do S3 HEAD
                to verify job attachment existence before uploading. Use when S3 bucket contents may be out of sync with local caches.
                If None (default), reads from the `settings.force_s3_check` config setting.
        as_submitted_bundle_dir (str, optional): If provided and pre-submission hooks ran, a job bundle
                holding the template, parameter values, job properties, and asset references as submitted
                (after the hooks changed them) is saved to this directory once the job is created. It has
                no hooks configuration, so submitting it again does not run its bundle hooks.

    Returns:
        Returns the submitted job id. If `debug_snapshot_dir` is provided then no job is submitted and it returns None.
    """

    if not submitter_name:
        submitter_name = "Custom"

    session_context["submitter-name"] = submitter_name
    session_context["submitter-version"] = submitter_version

    # Ensure the job bundle doesn't contain files that resolve outside of the bundle directory
    validate_directory_symlink_containment(job_bundle_dir)

    # Collect the pre/post-submission hook sources — environment (DEADLINE_HOOKS_DIR) and/or
    # the job bundle — in execution order (environment first, then bundle). Both sources are
    # returned as their own HookManager so they run together; an earlier single-manager merge
    # could only ever execute one source, so environment and bundle hooks never ran together.
    hook_sources = collect_submission_hook_sources(
        bundle_dir=job_bundle_dir,
        env_hooks_dir=os.environ.get("DEADLINE_HOOKS_DIR"),
        allow_bundle_hooks=config_file.str2bool(
            get_setting("settings.allow_bundle_hooks", config=config)
        ),
        allow_environment_hooks=config_file.str2bool(
            get_setting("settings.allow_environment_hooks", config=config)
        ),
        print_callback=print_function_callback,
    )

    # Show confirmation (once) if any hooks will run, listing every source's hooks.
    if hook_sources and not config_file.str2bool(
        get_setting("settings.auto_accept", config=config)
    ):
        hooks_message = "".join(
            _generate_hooks_confirmation_message(
                manager.hooks, manager._original_bundle_dir, manager.source_label
            )
            for manager in hook_sources
            if manager.hooks
        )
        if interactive_confirmation_callback is None:
            print_function_callback(hooks_message)
            print_function_callback(
                "Job submission canceled (hooks present but user confirmation not available)."
            )
            raise DeadlineOperationCanceled()
        elif not interactive_confirmation_callback(
            hooks_message + "Do you want to run these hooks?", True
        ):
            print_function_callback("Job submission canceled (user declined hooks).")
            raise UserInitiatedCancel()

    # Whether any source has pre-/post-submission hooks, so the guards below only build hook
    # metadata (parsing the template, etc.) when at least one hook will actually run.
    has_pre_submission_hooks = any(m.hooks and m.hooks.pre_submission for m in hook_sources)
    has_post_submission_hooks = any(m.hooks and m.hooks.post_submission for m in hook_sources)

    # Read in the job template
    file_contents, file_type = read_yaml_or_json(job_bundle_dir, "template", required=True)
    # With OpenJD's EXPR extension, a PATH value may be a URI that is not a local path.
    allow_uri_path_values = _has_expr_extension(
        parse_yaml_or_json_content(file_contents, file_type, job_bundle_dir, "template")
    )

    # If requested, substitute the job name in the template
    if name is not None:
        template_obj = parse_yaml_or_json_content(
            file_contents, file_type, job_bundle_dir, "template"
        )
        template_obj["name"] = name
        if file_type == "YAML":
            file_contents = deadline_yaml_dump(template_obj)
        else:
            file_contents = json.dumps(template_obj)

    deadline = api.get_boto3_client("deadline", config=config)
    queue_id = get_setting("defaults.queue_id", config=config)
    farm_id = get_setting("defaults.farm_id", config=config)

    if job_attachments_file_system is None:
        job_attachments_file_system = get_setting(
            "defaults.job_attachments_file_system", config=config
        )

    # Read force_s3_check from config if not explicitly set by caller
    if force_s3_check is None:
        force_s3_check = config_file.str2bool(get_setting("settings.force_s3_check", config=config))

    queue = deadline.get_queue(
        farmId=farm_id,
        queueId=queue_id,
    )
    if not debug_snapshot_dir:
        print_function_callback(f"Submitting to Queue: {queue['displayName']}\n")
    else:
        print_function_callback(f"Snapshotting submission to Queue: {queue['displayName']}\n")

    create_job_args: Dict[str, Any] = {
        "farmId": farm_id,
        "queueId": queue_id,
        "template": file_contents,
        "templateType": file_type,
        "priority": 50,
    }

    storage_profile_id = get_setting("settings.storage_profile_id", config=config)
    storage_profile = None
    if storage_profile_id:
        create_job_args["storageProfileId"] = storage_profile_id
        storage_profile = api.get_storage_profile_for_queue(
            farm_id, queue_id, storage_profile_id, deadline
        )

    # The job parameters
    job_bundle_parameters = read_job_bundle_parameters(job_bundle_dir)

    asset_references_obj = read_yaml_or_json_object(
        job_bundle_dir, "asset_references", required=False
    )
    asset_references = AssetReferences.from_dict(asset_references_obj)

    if queue_parameter_definitions is None:
        queue_parameter_definitions = api.get_queue_parameter_definitions(
            farmId=farm_id, queueId=queue_id
        )
    # Bind to a non-Optional local so the nested helper's closure keeps the narrowed type.
    resolved_queue_parameter_definitions = queue_parameter_definitions

    def _resolve_parameters(bundle_parameters, target_asset_references, extra_overrides=None):
        """Merge queue + bundle parameters, apply CLI (and any hook) overrides, and format
        for CreateJob. ``extra_overrides`` are applied beneath the CLI ``job_parameters``.
        Mutates ``target_asset_references`` with any PATH parameters, matching prior
        behavior. Callers that re-resolve pass a freshly-derived AssetReferences so stale
        PATH values from an earlier pass are not carried over."""
        resolved = merge_queue_job_parameters(
            queue_id=queue_id,
            job_parameters=bundle_parameters,
            queue_parameters=resolved_queue_parameter_definitions,
        )
        apply_job_parameters(
            (extra_overrides or []) + job_parameters,
            job_bundle_dir,
            resolved,
            target_asset_references,
            allow_uri_path_values=allow_uri_path_values,
        )
        return resolved, split_parameter_args(resolved, job_bundle_dir)

    parameters, (app_parameters_formatted, job_parameters_formatted) = _resolve_parameters(
        job_bundle_parameters, asset_references
    )

    # Extend known_asset_paths with all paths that are treated as known. These are
    # paths provided explicitly by the call to submit the job bundle:
    #   * Paths in the known_asset_paths parameter to this function call
    #   * Paths contained inside the job bundle.
    #   * Paths configured in the locally configured storage profile as LOCAL (not SHARED).
    #   * Paths configured in the local config file settings.known_asset_paths
    #   * Paths provided within the job_parameters parameter to this function call
    # Paths that are treated as unknown (unless in one of the above categories). These can be
    # absolute paths referencing anywhere in the file system, not explicitly provided by the call,
    # so require that they be marked as known in the local configuration file or the associated
    # Storage Profile in the AWS account:
    #   * Paths provided in the job bundle via the parameter_values.json/.yaml file
    #   * Paths provided in the job bundle via the asset_references.json/.yaml files
    known_asset_paths = list(known_asset_paths) + [os.path.abspath(job_bundle_dir)]
    # Add the configured storage profile paths
    if storage_profile:
        known_asset_paths.extend(
            [
                fsl.path
                for fsl in storage_profile.fileSystemLocations
                if fsl.type == FileSystemLocationType.LOCAL
            ]
        )
    # Add the configured known asset paths
    configured_known_asset_paths = config_file.get_setting(
        "settings.known_asset_paths", config=config
    ).strip()
    if configured_known_asset_paths:
        known_asset_paths.extend(configured_known_asset_paths.split(os.pathsep))
    # Use the parameter names from job_parameters, but the values from parameters. If a value was provided
    # in job_parameters, it has been applied into parameters and normalized as necessary.
    known_parameter_names = {job_param.get("name") for job_param in job_parameters}

    def _path_parameter_known_paths(resolved_parameters):
        """Return the known-asset-path contributions from PATH parameters in
        ``resolved_parameters`` (values that were explicitly provided in job_parameters)."""
        contributed: list[str] = []
        for job_param in resolved_parameters:
            if job_param.get("name") not in known_parameter_names:
                continue
            if job_param.get("type") == "PATH":
                paths = [job_param.get("value")]
            elif job_param.get("type") == "LIST[PATH]":
                # Each item of a LIST[PATH] counts as known, as a PATH value does.
                paths = _parse_path_list(job_param.get("value")) or []
            else:
                continue
            for job_param_value in paths:
                # A URI is not a local path, so it cannot mark a local path as known.
                if job_param_value and not (allow_uri_path_values and is_uri(job_param_value)):
                    if job_param.get("objectType") == "FILE":
                        # If the job parameter is a file, use its directory as the known
                        # path. When collecting outputs for upload, only that directory is
                        # used, not the file path.
                        contributed.append(os.path.dirname(job_param_value))
                    else:
                        contributed.append(job_param_value)
        return contributed

    # Base known paths (call args, bundle, storage profile, config) without PATH-parameter
    # contributions — those are folded in per parameter resolution so they can be recomputed
    # if a pre-submission hook changes a PATH parameter.
    base_known_asset_paths = list(known_asset_paths)
    known_asset_paths.extend(_path_parameter_known_paths(parameters))

    # Filter known_asset_paths to remove any paths that have another one as a prefix. This can
    # reduce the amount of processing needed later, and produces a shorter warning message when presenting
    # to users.
    known_asset_paths = _filter_redundant_known_paths(known_asset_paths)

    # The bundle's own asset references plus any a hook adds. PATH parameter references are
    # left out, since they are derived again from the parameter values on re-submission.
    submitted_asset_references = AssetReferences.from_dict(asset_references_obj)

    # Execute pre-submission hooks before hashing/uploading
    if has_pre_submission_hooks:
        template_obj = parse_yaml_or_json_content(
            file_contents, file_type, job_bundle_dir, "template"
        )
        hook_metadata = HookMetadata(
            job_name=template_obj.get("name", ""),
            priority=priority if priority is not None else 50,
            farm_id=farm_id,
            queue_id=queue_id,
            job_bundle_dir=os.path.abspath(job_bundle_dir),
            parameters={p["name"]: p.get("value") for p in parameters if "name" in p},
            submitter_name=submitter_name,
            asset_references=asset_references_obj or {},
            submission_payload={},  # Not yet built
            storage_profile_id=storage_profile_id if storage_profile_id else None,
        )
        # Thread the payload through every source in order (environment first, then bundle),
        # so a later source's hooks see — and can override — an earlier source's changes.
        hook_result: dict = {}
        for manager in hook_sources:
            hook_result = manager.execute_pre_submission_hooks(hook_metadata, hook_result)

        # Apply template modifications from hooks via stdout output
        if "template" in hook_result:
            file_contents = hook_result["template"]
            create_job_args["template"] = file_contents
        else:
            # Re-read template in case a hook modified it on disk
            updated_contents, _ = read_yaml_or_json(job_bundle_dir, "template", required=True)
            if updated_contents != file_contents:
                file_contents = updated_contents
                create_job_args["template"] = file_contents

        # Apply priority modifications from hooks
        if "priority" in hook_result:
            priority = hook_result["priority"]
            create_job_args["priority"] = priority

        # Apply parameter modifications from hooks. A hook may change parameter values
        # two ways, both of which are honored here:
        #   1. Rewriting parameter_values.yaml/.json on disk (re-read below).
        #   2. Emitting a "parameters" map on stdout (applied on top of the disk values).
        # CLI-supplied job_parameters still take precedence, matching pre-GUI behavior.
        #
        # The bundle parameters read earlier (before the hook block) reflect the state of
        # parameter_values.yaml *before* the hook ran, so they cannot capture an on-disk
        # rewrite. Re-read here — after the hook has executed — to pick up any change, then
        # re-resolve. This is only extra work when a hook actually modified parameters.
        hook_stdout_parameters = hook_result.get("parameters") or {}
        updated_bundle_parameters = read_job_bundle_parameters(job_bundle_dir)
        if updated_bundle_parameters != job_bundle_parameters or hook_stdout_parameters:
            job_bundle_parameters = updated_bundle_parameters
            # Layer hook stdout parameters beneath the CLI-supplied job_parameters so the
            # CLI keeps the final say, then re-resolve with the same logic as the initial pass.
            #
            # A hook's stdout parameters are layered as job_parameters overrides, which follow
            # CLI --parameter semantics: a relative PATH would be resolved against the current
            # working directory. But a hook does not run from — and does not control — the
            # submitting shell's cwd, so a relative PATH from a hook is ambiguous (unlike an
            # on-disk parameter_values.yaml rewrite, which resolves against the bundle dir).
            # Reject relative PATH values here and require hooks to emit absolute paths.
            _reject_relative_hook_path_values(
                hook_stdout_parameters,
                job_bundle_parameters,
                path_module=os.path,
                allow_uri_path_values=allow_uri_path_values,
            )
            hook_parameter_overrides = [
                {"name": name, "value": value}
                for name, value in hook_stdout_parameters.items()
                if name not in {p.get("name") for p in job_parameters}
            ]
            # Re-derive asset_references from the original bundle refs so PATH values from
            # the first pass are not retained. Otherwise a hook that *changes* a PATH
            # parameter would leave both the stale and the new path in asset_references and
            # upload both. The initial-pass object is replaced here; hook-supplied
            # attachments (merged below) are applied to this fresh object.
            asset_references = AssetReferences.from_dict(asset_references_obj)
            parameters, (app_parameters_formatted, job_parameters_formatted) = _resolve_parameters(
                job_bundle_parameters, asset_references, hook_parameter_overrides
            )
            # Recompute known_asset_paths from the re-resolved parameters so a hook that
            # redirected a PATH parameter keeps its new location recognized as known (rather
            # than triggering the unknown-path warning / cancellation). Hook-supplied
            # parameter names count as known here, alongside the original job_parameters.
            known_parameter_names = known_parameter_names | {
                o["name"] for o in hook_parameter_overrides
            }
            known_asset_paths = _filter_redundant_known_paths(
                base_known_asset_paths + _path_parameter_known_paths(parameters)
            )

        # Merge any asset references from hooks into asset_references
        if "attachments" in hook_result and "assetReferences" in hook_result["attachments"]:
            hook_refs = hook_result["attachments"]["assetReferences"]
            hook_asset_references = AssetReferences(
                input_filenames=set(hook_refs.get("inputFilenames", [])),
                input_directories=set(hook_refs.get("inputDirectories", [])),
                output_directories=set(hook_refs.get("outputDirectories", [])),
                referenced_paths=set(hook_refs.get("referencedPaths", [])),
            )
            asset_references = asset_references.union(hook_asset_references)
            submitted_asset_references = submitted_asset_references.union(hook_asset_references)

    telemetry_client = api.get_deadline_cloud_library_telemetry_client()

    # Hash and upload job attachments if there are any
    files_processed = False
    # Only assigned when there are attachments to process, but referenced
    # unconditionally by the debug-snapshot path below, so initialize it here.
    asset_manager: Optional[S3AssetManager] = None
    if asset_references and "jobAttachmentSettings" in queue:
        # Extend input_filenames with all the files in the input_directories
        missing_directories: set[str] = set()
        for directory in asset_references.input_directories:
            if not os.path.isdir(directory):
                if require_paths_exist:
                    missing_directories.add(directory)
                else:
                    logger.warning(
                        f"Input path '{directory}' does not exist. Adding to referenced paths."
                    )
                    asset_references.referenced_paths.add(directory)
                continue

            is_dir_empty = True
            for root, _, files in os.walk(directory):
                if not files:
                    continue
                is_dir_empty = False
                asset_references.input_filenames.update(
                    os.path.normpath(os.path.join(root, file)) for file in files
                )
            # Empty directories just become references since the current asset manifest spec
            # version cannot represent them.
            if is_dir_empty:
                logger.info(f"Input directory '{directory}' is empty. Adding to referenced paths.")
                asset_references.referenced_paths.add(directory)
        asset_references.input_directories.clear()

        if missing_directories:
            all_missing_directories = "\n\t".join(sorted(list(missing_directories)))
            misconfigured_directories_msg = (
                "Job submission contains misconfigured input directories and cannot be submitted."
                " All input directories must exist."
                f"\nNon-existent directories:\n\t{all_missing_directories}"
            )

            raise MisconfiguredInputsError(misconfigured_directories_msg)

        queue_role_session = api.get_queue_user_boto3_session(
            deadline=deadline,
            config=config,
            farm_id=farm_id,
            queue_id=queue_id,
            queue_display_name=queue["displayName"],
        )

        s3_max_pool_connections = int(config_file.get_setting("settings.s3_max_pool_connections"))
        small_file_threshold_multiplier = int(
            config_file.get_setting("settings.small_file_threshold_multiplier")
        )

        asset_manager = S3AssetManager(
            farm_id=farm_id,
            queue_id=queue_id,
            job_attachment_settings=_job_attachment_settings_from_queue(queue),
            session=queue_role_session,
            s3_max_pool_connections=s3_max_pool_connections,
            small_file_threshold_multiplier=small_file_threshold_multiplier,
        )

        upload_group = asset_manager.prepare_paths_for_upload(
            input_paths=sorted(asset_references.input_filenames),
            output_paths=sorted(asset_references.output_directories),
            referenced_paths=sorted(asset_references.referenced_paths),
            storage_profile=storage_profile,
            require_paths_exist=require_paths_exist,
        )

        if upload_group.asset_groups:
            has_transfer_paths = any(
                group.inputs or group.outputs for group in upload_group.asset_groups
            )
            if has_transfer_paths:
                asset_path_message, default_prompt_response = _generate_message_for_asset_paths(
                    upload_group, storage_profile, known_asset_paths
                )

                confirmation_prompt = (
                    "\nPress OK to approve." if from_gui else "\nDo you wish to proceed?"
                )
                if interactive_confirmation_callback is None:
                    print_function_callback(asset_path_message)
                    if not default_prompt_response:
                        print_function_callback(
                            "\nJob submission canceled (user input not enabled)."
                        )
                        raise DeadlineOperationCanceled()
                elif config_file.str2bool(get_setting("settings.auto_accept", config=config)):
                    if not default_prompt_response:
                        if from_gui:
                            if not interactive_confirmation_callback(
                                asset_path_message + confirmation_prompt,
                                default_prompt_response,
                            ):
                                print_function_callback("Job submission canceled (user input).")
                                raise UserInitiatedCancel()
                        else:
                            print_function_callback(
                                f"{asset_path_message}\nJob submission canceled "
                                "(settings.auto_accept enabled and there were unknown paths)."
                            )
                            raise DeadlineOperationCanceled()
                    else:
                        print_function_callback(asset_path_message)
                elif not interactive_confirmation_callback(
                    asset_path_message + confirmation_prompt,
                    default_prompt_response,
                ):
                    print_function_callback("Job submission canceled (user input).")
                    raise UserInitiatedCancel()

            hash_cache_dir = config_file.get_cache_directory()

            _, asset_manifests = _hash_attachments(
                asset_manager=asset_manager,
                asset_groups=upload_group.asset_groups,
                total_input_files=upload_group.total_input_files,
                total_input_bytes=upload_group.total_input_bytes,
                print_function_callback=print_function_callback,
                hashing_progress_callback=hashing_progress_callback,
                hash_cache_dir=hash_cache_dir,
                telemetry_callback=hashing_telemetry_callback,
            )

            if not debug_snapshot_dir:
                attachment_settings = _upload_attachments(  # type: ignore
                    asset_manager,
                    asset_manifests,
                    print_function_callback,
                    upload_progress_callback,
                    config=config,
                    from_gui=from_gui,
                    force_s3_check=force_s3_check,
                )
            else:
                attachment_settings = _snapshot_attachments(  # type: ignore
                    debug_snapshot_dir,
                    asset_manager,
                    asset_manifests,
                    print_function_callback,
                    upload_progress_callback,
                    config=config,
                    from_gui=from_gui,
                )

            attachment_settings["fileSystem"] = JobAttachmentsFileSystem(
                job_attachments_file_system
            )
            create_job_args["attachments"] = attachment_settings

            files_processed = True

    if not files_processed:
        # Call each callback once indicating nothing to do.
        # Use progress=100 to ensure the progress bar is properly closed
        # and a newline is emitted. (See https://github.com/aws-deadline/deadline-cloud/issues/1008)
        if hashing_progress_callback is not None:
            hashing_progress_callback(
                ProgressReportMetadata(
                    status=ProgressStatus.PREPARING_IN_PROGRESS,
                    progress=100,
                    transferRate=0,
                    progressMessage="No files to hash",
                    processedFiles=0,
                )
            )
        if upload_progress_callback is not None:
            upload_progress_callback(
                ProgressReportMetadata(
                    status=ProgressStatus.UPLOAD_IN_PROGRESS,
                    progress=100,
                    transferRate=0,
                    progressMessage="No files to upload",
                    processedFiles=0,
                )
            )

    create_job_args.update(app_parameters_formatted)

    if job_parameters_formatted:
        create_job_args["parameters"] = job_parameters_formatted

    if priority is not None:
        create_job_args["priority"] = priority
    if max_worker_count is not None:
        create_job_args["maxWorkerCount"] = max_worker_count
    if max_failed_tasks_count is not None:
        create_job_args["maxFailedTasksCount"] = max_failed_tasks_count
    elif "maxFailedTasksCount" not in create_job_args:
        create_job_args["maxFailedTasksCount"] = int(
            config_file.get_setting("settings.max_failed_tasks_count", config=config)
        )
    if max_retries_per_task is not None:
        create_job_args["maxRetriesPerTask"] = max_retries_per_task
    elif "maxRetriesPerTask" not in create_job_args:
        create_job_args["maxRetriesPerTask"] = int(
            config_file.get_setting("settings.max_retries_per_task", config=config)
        )
    if target_task_run_status is not None:
        create_job_args["targetTaskRunStatus"] = target_task_run_status

    if logging.DEBUG >= logger.getEffectiveLevel():
        logger.debug(json.dumps(create_job_args, indent=1))

    telemetry_client.record_event(
        event_type="com.amazon.rum.deadline.submission",
        event_details={"submitter_name": submitter_name},
        from_gui=from_gui,
    )

    if debug_snapshot_dir:
        return _save_debug_snapshot(
            debug_snapshot_dir,
            create_job_args,
            asset_manager,
            queue,
            storage_profile_id,
            storage_profile,
        )

    create_job_response = deadline.create_job(**create_job_args)
    logger.debug("CreateJob Response %r", create_job_response)

    if create_job_response and "jobId" in create_job_response:
        job_id = create_job_response["jobId"]

        if as_submitted_bundle_dir and has_pre_submission_hooks:
            # The job already exists, so a failure here must not fail the submission.
            try:
                _save_as_submitted_bundle(
                    as_submitted_bundle_dir,
                    job_bundle_dir=job_bundle_dir,
                    template_contents=file_contents,
                    file_type=file_type,
                    parameters=parameters,
                    create_job_args=create_job_args,
                    asset_references=submitted_asset_references,
                )
            except Exception as e:
                logger.warning(
                    f"Failed to save the as-submitted job bundle to {as_submitted_bundle_dir}: {e}"
                )

        print_function_callback("Waiting for Job to be created...")

        # If using the default config, set the default job id so it holds the
        # most-recently submitted job.
        if config is None:
            set_setting("defaults.job_id", job_id)

        def _default_create_job_result_callback() -> bool:
            return True

        if not create_job_result_callback:
            create_job_result_callback = _default_create_job_result_callback

        success, status_message = wait_for_create_job_to_complete(
            farm_id,
            queue_id,
            job_id,
            deadline,
            create_job_result_callback,
        )

        telemetry_client.record_event(
            event_type="com.amazon.rum.deadline.create_job",
            event_details={"is_success": success},
            from_gui=from_gui,
        )

        if not success:
            raise DeadlineOperationError(status_message)

        print_function_callback("Submitted job bundle:")
        print_function_callback(f"   {job_bundle_dir}")
        print_function_callback(status_message + f"\n{job_id}")

        # When the credentials came from Deadline Cloud monitor, also surface the
        # monitor URL for the job so it can be shared (e.g. in a notification).
        # This is best-effort and never affects the submission result. The submission
        # client is intentionally not reused here: it is scoped to the farm's region,
        # while the GetMonitor lookup must go to the monitor's own (profile) region.
        job_url = _get_job_monitor_url(
            config=config,
            farm_id=farm_id,
            queue_id=queue_id,
            job_id=job_id,
        )
        if job_url:
            print_function_callback(f"Job URL: {job_url}")

        # Execute post-submission hooks
        if has_post_submission_hooks:
            template_obj = parse_yaml_or_json_content(
                file_contents, file_type, job_bundle_dir, "template"
            )
            hook_metadata = HookMetadata(
                job_name=template_obj.get("name", ""),
                priority=create_job_args.get("priority", 50),
                farm_id=farm_id,
                queue_id=queue_id,
                job_bundle_dir=os.path.abspath(job_bundle_dir),
                parameters={p["name"]: p.get("value") for p in parameters if "name" in p},
                submitter_name=submitter_name,
                asset_references=asset_references_obj or {},
                submission_payload=create_job_args,
                storage_profile_id=storage_profile_id if storage_profile_id else None,
                job_id=job_id,
            )
            # Run every source's post-submission hooks in order (environment first, then bundle).
            for manager in hook_sources:
                manager.execute_post_submission_hooks(hook_metadata)

        return job_id
    else:
        raise DeadlineOperationError("CreateJob response was empty, or did not contain a Job ID.")


def wait_for_create_job_to_complete(
    farm_id: str,
    queue_id: str,
    job_id: str,
    deadline_client: BaseClient,
    continue_callback: Callable,
) -> Tuple[bool, str]:
    """
    Wait until a job exits the CREATE_IN_PROGRESS state.
    """

    initial_delay = 0.3
    max_delay = 5.0
    timeout_seconds = 300
    creating_statuses = {
        "CREATE_IN_PROGRESS",
    }
    failure_statuses = {"CREATE_FAILED"}

    start_time = time.time()
    delay = initial_delay

    # Initial wait before first attempt
    time.sleep(initial_delay)

    while time.time() - start_time < timeout_seconds:
        if not continue_callback():
            raise CreateJobWaiterCanceled()

        try:
            job = deadline_client.get_job(jobId=job_id, queueId=queue_id, farmId=farm_id)
        except ClientError as exc:
            # The job exists; a throttled status check means wait, not fail.
            if exc.response.get("Error", {}).get("Code") != "ThrottlingException":
                raise
            time.sleep(delay)
            delay = min(delay * 2, max_delay)
            continue

        current_status = job["lifecycleStatus"] if "lifecycleStatus" in job else job["state"]
        if current_status in creating_statuses:
            time.sleep(delay)
            delay = min(delay * 2, max_delay)
        elif current_status in failure_statuses:
            return False, job.get("lifecycleStatusMessage", "")
        else:
            return True, job.get("lifecycleStatusMessage", "")

    raise TimeoutError(
        f"Timed out after {timeout_seconds} seconds while waiting for Job to be created: {job_id}"
    )
