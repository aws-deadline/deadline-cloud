# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

import importlib.util
from pathlib import Path

import pytest


@pytest.fixture
def make_exe(monkeypatch, tmp_path):
    path = Path(__file__).absolute().parents[2] / "scripts/pyinstaller/make_exe.py"
    spec = importlib.util.spec_from_file_location("_installer_make_exe", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    requirements = tmp_path / "requirements-installer.txt"
    requirements.write_text("# Comment\nPySide6-Essentials == 6.12.0\n", encoding="utf-8")
    monkeypatch.setattr(module, "INSTALLER_REQUIREMENTS_PATH", requirements)
    monkeypatch.setattr(module.sys, "version_info", (3, 14, 0))
    monkeypatch.setattr(module, "version", lambda name: "6.12.0")
    return module


def test_accepts_matching_environment(make_exe):
    make_exe.check_build_environment()


def test_rejects_other_package_version(make_exe, monkeypatch):
    monkeypatch.setattr(make_exe, "version", lambda name: "6.10.3")

    with pytest.raises(RuntimeError, match="6.10.3 is installed"):
        make_exe.check_build_environment()


def test_rejects_other_python_version(make_exe, monkeypatch):
    monkeypatch.setattr(make_exe.sys, "version_info", (3, 13, 0))

    with pytest.raises(RuntimeError, match="this is Python 3.13"):
        make_exe.check_build_environment()
