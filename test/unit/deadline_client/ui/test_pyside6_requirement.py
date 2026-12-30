# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

import importlib.util
import re
import shutil
import subprocess
import sys
from pathlib import Path
from unittest.mock import Mock

import pytest
from packaging.requirements import Requirement

from deadline.client.ui import _utils

REPO_ROOT = Path(__file__).parents[4]


@pytest.mark.parametrize("filename", ["pyproject.toml", "requirements-testing.txt"])
def test_declared_ranges_match_auto_install_requirement(filename):
    contents = (REPO_ROOT / filename).read_text(encoding="utf-8")
    declared = re.findall(r'^[\s"]*(PySide6-essentials[^"\n]*)', contents, re.MULTILINE | re.I)

    assert [Requirement(line).specifier for line in declared] == [
        Requirement(_utils._PYSIDE6_REQUIREMENT).specifier
    ]


@pytest.mark.parametrize("executable", ["/usr/bin/python3", "/opt/deadline/deadline"])
def test_auto_install_uses_requirement(executable, monkeypatch):
    class StopAfterInstall(Exception):
        pass

    run = Mock(side_effect=StopAfterInstall)
    monkeypatch.setattr(importlib.util, "find_spec", lambda name: None)
    monkeypatch.setattr(sys, "executable", executable)
    monkeypatch.setattr(shutil, "which", lambda name: "/usr/bin/python3")
    monkeypatch.setattr(subprocess, "run", run)

    with pytest.raises(StopAfterInstall):
        with _utils.gui_context_for_cli(automatically_install_dependencies=True):
            pass

    assert _utils._PYSIDE6_REQUIREMENT in run.call_args.args[0]
