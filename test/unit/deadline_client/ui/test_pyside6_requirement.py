# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

import importlib.metadata
import importlib.util
import shutil
import subprocess
import sys
from pathlib import Path
from unittest.mock import Mock

import pytest
from packaging.requirements import Requirement

from deadline.client.ui import _utils

REPO_ROOT = Path(__file__).parents[4]


def _pyside6_specifiers(requirements):
    parsed = [Requirement(line) for line in requirements]
    return [r.specifier for r in parsed if r.name.lower() == "pyside6-essentials"]


def test_auto_install_requirement_matches_gui_extra():
    gui_extra = _pyside6_specifiers(importlib.metadata.requires("deadline") or [])
    assert gui_extra == [Requirement(_utils._PYSIDE6_REQUIREMENT).specifier]


def test_testing_requirement_matches_auto_install_requirement():
    lines = (REPO_ROOT / "requirements-testing.txt").read_text(encoding="utf-8").splitlines()
    testing = _pyside6_specifiers(
        line for line in lines if line.lower().startswith("pyside6-essentials")
    )
    assert testing == [Requirement(_utils._PYSIDE6_REQUIREMENT).specifier]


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
