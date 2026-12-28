# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

"""
Run the Deadline Cloud GUI against seeded mock data, without AWS credentials or a real farm.

Starts the in-memory ``MockDeadlineBackend`` used by the UI tests, seeds it with a demo
farm and queues, points an isolated Deadline config at it, and runs the ``deadline`` CLI
in-process. Use it to try UI changes and take before/after screenshots for PRs.

    hatch run python scripts/demo_gui.py                       # submitter dialog
    hatch run python scripts/demo_gui.py -- config gui         # any other deadline command
    hatch run python scripts/demo_gui.py --queue empty         # queue without storage profiles
    hatch run python scripts/demo_gui.py --screenshot out.png  # save a PNG and exit

Seeded data: farm "Demo Farm" with queue "Demo Queue" (Linux, Windows, and macOS storage
profiles; the one for this OS is selected) and queue "Empty Queue" (no storage profiles).
Add more seeding in ``_seed``.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import tempfile
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent

SAMPLE_TEMPLATE = {
    "specificationVersion": "jobtemplate-2023-09",
    "name": "Demo Render Job",
    "parameterDefinitions": [
        {"name": "Frames", "type": "STRING", "default": "1-10"},
    ],
    "steps": [
        {
            "name": "RenderStep",
            "script": {"actions": {"onRun": {"command": "echo", "args": ["hello"]}}},
        }
    ],
}

# Like the Conda queue environment Deadline Cloud creates for new queues.
CONDA_QUEUE_ENVIRONMENT = {
    "specificationVersion": "environment-2023-09",
    "parameterDefinitions": [
        {
            "name": "CondaPackages",
            "type": "STRING",
            "description": "A list of conda packages to install for the job.",
            "default": "",
            "userInterface": {
                "control": "LINE_EDIT",
                "label": "Conda Packages",
                "groupLabel": "Software Environment",
            },
        },
        {
            "name": "CondaChannels",
            "type": "STRING",
            "description": "A list of conda channels to get packages from.",
            "default": "deadline-cloud",
            "userInterface": {
                "control": "LINE_EDIT",
                "label": "Conda Channels",
                "groupLabel": "Software Environment",
            },
        },
    ],
    "environment": {
        "name": "Conda",
        "script": {"actions": {"onEnter": {"command": "echo", "args": ["conda"]}}},
    },
}


def _seed(backend) -> dict[str, str]:
    farm_id = backend.create_farm(displayName="Demo Farm", description="Mock demo farm")["farmId"]
    queue_id = backend.create_queue(farmId=farm_id, displayName="Demo Queue")["queueId"]
    profile_ids = {
        os_family: backend.create_storage_profile(
            farmId=farm_id, queueId=queue_id, displayName=name, osFamily=os_family
        )["storageProfileId"]
        for name, os_family in [
            ("Linux Workstation", "LINUX"),
            ("Windows Workstation", "WINDOWS"),
            ("macOS Workstation", "MACOS"),
        ]
    }
    backend.create_queue_environment(
        farmId=farm_id,
        queueId=queue_id,
        priority=1,
        templateType="JSON",
        template=json.dumps(CONDA_QUEUE_ENVIRONMENT),
    )
    empty_queue_id = backend.create_queue(farmId=farm_id, displayName="Empty Queue")["queueId"]
    return {
        "farm": farm_id,
        "demo": queue_id,
        "empty": empty_queue_id,
        "storage_profile": profile_ids[_os_family()],
    }


def _os_family() -> str:
    if sys.platform.startswith("darwin"):
        return "MACOS"
    if sys.platform.startswith("win"):
        return "WINDOWS"
    return "LINUX"


def _write_config(path: Path, farm_id: str, queue_id: str) -> None:
    path.write_text(
        "[defaults]\n"
        "aws_profile_name = (default)\n"
        "\n"
        "[profile-(default) defaults]\n"
        f"farm_id = {farm_id}\n"
        "\n"
        f"[profile-(default) {farm_id} defaults]\n"
        f"queue_id = {queue_id}\n"
        "\n"
        "[profile-(default) settings]\n"
        # HOME is the workdir; "~" paths keep the dialog from flagging them as edited.
        "job_history_dir = ~/job_history\n"
        "job_bundle_default_directory = ~/bundles\n"
    )


def _isolate_environment(endpoint_url: str, config_path: Path, workdir: Path) -> None:
    """Point boto3/deadline at the mock server, away from the user's real AWS setup."""
    for var in (
        "AWS_PROFILE",
        "AWS_DEFAULT_PROFILE",
        "AWS_SESSION_TOKEN",
        "AWS_ENDPOINT_URL",
        "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS",
    ):
        os.environ.pop(var, None)
    os.environ.update(
        {
            "HOME": str(workdir),
            "USERPROFILE": str(workdir),
            "AWS_ENDPOINT_URL_DEADLINE": endpoint_url,
            "AWS_ACCESS_KEY_ID": "testing",
            "AWS_SECRET_ACCESS_KEY": "testing",
            "AWS_DEFAULT_REGION": "us-west-2",
            "AWS_CONFIG_FILE": str(workdir / "aws_config"),
            "AWS_SHARED_CREDENTIALS_FILE": str(workdir / "aws_credentials"),
            "DEADLINE_CONFIG_FILE_PATH": str(config_path),
            "DEADLINE_CLOUD_TELEMETRY_OPT_OUT": "true",
        }
    )

    # Deadline APIs use a "management." host prefix, which can't resolve to 127.0.0.1.
    from botocore import awsrequest

    orig_urljoin = awsrequest._urljoin
    awsrequest._urljoin = lambda endpoint_url, url_path, host_prefix: orig_urljoin(
        endpoint_url, url_path, None
    )


def _schedule_screenshot(path: Path, delay_ms: int, workdir: Path) -> None:
    """Once the app starts, wait for data to load, save the top-level window, and exit."""
    os.environ.setdefault("QT_API", "pyside6")
    from qtpy.QtCore import QTimer
    from qtpy.QtWidgets import QApplication

    def capture() -> None:
        windows = [w for w in QApplication.topLevelWidgets() if w.isVisible()]
        if not windows:
            print("demo_gui: no visible window to capture", file=sys.stderr)
        else:
            window = max(windows, key=lambda w: w.width() * w.height())
            window.grab().save(str(path))
            print(f"demo_gui: saved screenshot to {path}")
        # Exit hard: QApplication.quit() doesn't end a modal dialog's exec() loop.
        sys.stdout.flush()
        shutil.rmtree(workdir, ignore_errors=True)
        os._exit(0)

    orig_init = QApplication.__init__

    def init(self, *args, **kwargs):
        orig_init(self, *args, **kwargs)
        QTimer.singleShot(delay_ms, capture)

    QApplication.__init__ = init  # type: ignore[method-assign]


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawTextHelpFormatter
    )
    parser.add_argument(
        "--queue",
        choices=["demo", "empty"],
        default="demo",
        help="Default queue: 'demo' has storage profiles and a Conda queue environment, "
        "'empty' has neither.",
    )
    parser.add_argument("--screenshot", type=Path, help="Save a PNG of the window, then exit.")
    parser.add_argument(
        "--delay", type=int, default=3000, help="Milliseconds to wait before the screenshot."
    )
    parser.add_argument(
        "deadline_args",
        nargs="*",
        help="deadline CLI arguments (after --). Default: bundle gui-submit <demo bundle>",
    )
    args = parser.parse_args()

    sys.path.insert(0, str(REPO_ROOT / "test"))
    from _common.mock_deadline_backend import MockDeadlineBackend, start_server

    workdir = Path(tempfile.mkdtemp(prefix="deadline-demo-"))
    for subdir in ("bundles", ".aws", ".deadline"):
        (workdir / subdir).mkdir()
    bundle_dir = workdir / "demo_bundle"
    bundle_dir.mkdir()
    (bundle_dir / "template.json").write_text(json.dumps(SAMPLE_TEMPLATE, indent=2))

    backend = MockDeadlineBackend()
    ids = _seed(backend)
    server, endpoint_url, _ = start_server(backend)
    config_path = workdir / "deadline.config"
    _write_config(config_path, ids["farm"], ids[args.queue])
    _isolate_environment(endpoint_url, config_path, workdir)
    if args.queue == "demo":
        from deadline.client.config import config_file

        config_file.set_setting("settings.storage_profile_id", ids["storage_profile"])

    if args.screenshot:
        _schedule_screenshot(args.screenshot.resolve(), args.delay, workdir)

    deadline_args = args.deadline_args or ["bundle", "gui-submit", str(bundle_dir)]
    print(f"demo_gui: mock backend at {endpoint_url}, config at {config_path}")

    from deadline.client.cli import main as deadline_main

    try:
        deadline_main(deadline_args, standalone_mode=False)
    finally:
        server.shutdown()
        shutil.rmtree(workdir, ignore_errors=True)


if __name__ == "__main__":
    main()
