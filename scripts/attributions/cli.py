# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

import argparse

import difflib
import hashlib
import json
import os
import platform
import re
import subprocess
import sys
import tempfile

from pathlib import Path
from typing import Optional

_PYTHON_VERSION_REGEX = re.compile(r"Python (\d+)\.(\d+)\.(\d+)")

# pip-licenses reports each package's license files by name (its "LicenseFiles"
# field), as listed in the package metadata. Files are sorted by name:
# NOTICE* files are notice text, AUTHORS* files are skipped, and every other
# file is license text. A package must end up with at most one license file and
# one notice file. These overrides pick the file, by its pip-licenses name, for
# packages that ship several license or notice files, such as dual licensed packages.
_LICENSE_FILE_OVERRIDES = {
    "packaging": "LICENSE.APACHE",
    # tzdata's top-level LICENSE is a copyright header that points at the full
    # Apache-2.0 text in licenses/LICENSE_APACHE, so the full text is the license
    # and the header is attributed as the notice.
    "tzdata": "licenses/LICENSE_APACHE",
}

# Same as _LICENSE_FILE_OVERRIDES but for notice files
_NOTICE_FILE_OVERRIDES = {
    "tzdata": "LICENSE",
}

_NOTICE_FILE_PREFIXES = ("NOTICE",)
_SKIPPED_FILE_PREFIXES = ("AUTHORS",)

# Run with the target venv's interpreter. Reads {name: [license file names]} as
# JSON on stdin and writes {name: {file name: text}}. Since PEP 639, license files
# live under .dist-info/licenses/; older wheels put them at the .dist-info root.
_READ_LICENSE_FILES_SCRIPT = """
import importlib.metadata, json, sys
out = {}
for name, files in json.load(sys.stdin).items():
    dist = importlib.metadata.distribution(name)
    texts = {}
    for f in files:
        text = dist.read_text("licenses/" + f)
        if text is None:
            text = dist.read_text(f)
        if text is None:
            raise RuntimeError(f"Could not read license file {f} for package {name}")
        texts[f] = text
    out[name] = texts
json.dump(out, sys.stdout)
"""

# SPDX Identifier Strings
_APACHE_2_0 = "Apache-2.0"
_BSD_2_CLAUSE = "BSD-2-Clause"
_BSD_3_CLAUSE = "BSD-3-Clause"
_MIT = "MIT"
_PSF_2_0 = "PSF-2.0"


# Packages that we're expecting pip-licenses to find with sha256 hashes of the known license
# file. If the package has a notice file as well, the sha256 of that should be included as well.
# SPDX License identifiers are also included for informational purposes.
_ATTRIBUTIONS_ALLOW_LIST = {
    "PyYAML": {
        "license_sha256": "8d3928f9dc4490fd635707cb88eb26bd764102a7282954307d3e5167a577e8a4",
        "spdx": _MIT,
    },
    "QtPy": {
        "license_sha256": "59ec4225bd380e349a82e6482437ff9475eeb1c2e676a2d1185bb53315d45bf9",
        "spdx": _MIT,
    },
    "awscrt": {
        "license_sha256": "cfc7749b96f63bd31c3c42b5c471bf756814053e847c10f3eb003417bc523d30",
        "notice_sha256": "067810db3be5d23e3e2be0e01edf86414174092a01bdcb387930fe0f11bf4152",
        "spdx": _APACHE_2_0,
    },
    "boto3": {
        "license_sha256": "0d542e0c8804e39aa7f37eb00da5a762149dc682d7829451287e11b938e94594",
        "notice_sha256": "04fb1e61484a7810f1ba09bb42bc01ca58c9af33927d7c5a21556e4c4d1c7fa4",
        "spdx": _APACHE_2_0,
    },
    "botocore": {
        "license_sha256": "0d542e0c8804e39aa7f37eb00da5a762149dc682d7829451287e11b938e94594",
        "notice_sha256": "1d1c5a6f3d68cb11f4fad1afa86a7450d0286f15c176ef0ea048f255b46d95b0",
        "spdx": _APACHE_2_0,
    },
    "click": {
        "license_sha256": "9a8ad106a394e853bfe21f42f4e72d592819a22805d991b5f3275029292b658d",
        "spdx": _BSD_3_CLAUSE,
    },
    "colorama": {
        "license_sha256": "cac35c02686e5d04a5a7140bfb3b36e73aed496656e891102e428886d7930318",
        "spdx": _BSD_3_CLAUSE,
    },
    "jmespath": {
        "license_sha256": "6eefacfa4d71b82d08408c751470ac8d9854538da2142cb27be0287fb13d0ab9",
        "spdx": _MIT,
    },
    "packaging": {
        "license_sha256": "0d542e0c8804e39aa7f37eb00da5a762149dc682d7829451287e11b938e94594",
        "spdx": _APACHE_2_0,
    },
    "psutil": {
        "license_sha256": "b89c063b3786e28e0c0a38f1931db61fed35e69dd2a2966fbecffee0f46c8d10",
        "spdx": _BSD_3_CLAUSE,
    },
    # Parts are BSD-3-Clause and parts are Apache-2.0
    "python-dateutil": {
        "license_sha256": "ba00f51a0d92823b5a1cde27d8b5b9d2321e67ed8da9bc163eff96d5e17e577e",
    },
    "s3transfer": {
        "license_sha256": "cfc7749b96f63bd31c3c42b5c471bf756814053e847c10f3eb003417bc523d30",
        "notice_sha256": "d8354e0fa7fb762da7bc054a8a6774a0b310dfbbc78006393ee573a0e57612b5",
        "spdx": _APACHE_2_0,
    },
    "six": {
        "license_sha256": "4375ba20e2b9c6c4e7cad2940a628fd90e95cc3d50ee92aae755715d8ba1fbd0",
        "spdx": _MIT,
    },
    "typing_extensions": {
        "license_sha256": "3b2f81fe21d181c499c59a256c8e1968455d6689d269aa85373bfb6af41da3bf",
        "spdx": _PSF_2_0,
    },
    "tzdata": {
        "license_sha256": "c71d239df91726fc519c6eb72d318ec65820627232b2f796219e87dcf35d0ab4",
        "notice_sha256": "df58f69ea88683035d720b5375bcef0cf5aeaa98a1d098d572e0992c378deb46",
        "spdx": _APACHE_2_0,
    },
    "urllib3": {
        "license_sha256": "130e3a64d5fdd5d096a752694634a7d9df284469de86e5732100268041e3d686",
        "license_sha256_3.9": "c37bf186e27cf9dbe9619e55edfe3cea7b30091ceb3da63c7dacbe0e6d77907b",
        "spdx": _MIT,
    },
    "xxhash": {
        "license_sha256": "b3c620adc9a8812cc0c3c7fc09567fa9a9930d3546de955dfb955b168cf989ac",
        "spdx": _BSD_2_CLAUSE,
    },
}

# Some packages don't work with pip-licenses and we need to attribute them
# manually.
# "attribution_path" is the path of the license file for the package relative to
# the "additional" directory which is in the same directory as this file.
_ADDITIONAL_ATTRIBUTIONS = [
    {
        "name": "python",
        "attribution_path": "PYTHON_LICENSE.txt",
        "spdx": _PSF_2_0,
        "url": "https://github.com/python/cpython",
    },
    {
        "name": "pyinstaller",
        "attribution_path": "PYINSTALLER_LICENSE.txt",
        # Only the runtime hooks are distributed which are licensed under Apache-2.0
        "spdx": _APACHE_2_0,
        "url": "https://github.com/pyinstaller/pyinstaller",
    },
    {
        "name": "openssl",
        "attribution_path": "OPENSSL_LICENSE.txt",
        "spdx": _APACHE_2_0,
        "url": "https://github.com/openssl/openssl",
    },
    {
        "name": "sqlite",
        "attribution_path": "SQLITE_ACKNOWLEDGEMENT.txt",
        "spdx": "blessing",
        "url": "https://github.com/sqlite/sqlite",
    },
    {
        "name": "VCRedist",
        "attribution_path": "VCREDIST_ACKNOWLEDGEMENT.txt",
        "platforms": ["Windows"],
    },
    {
        "name": "WindowsSDK",
        "attribution_path": "WINDOWS_SDK_ACKNOWLEDGEMENT.txt",
        "platforms": ["Windows"],
    },
    {
        "name": "pywin32",
        "attribution_path": "PYWIN32_LICENSE.txt",
        "spdx": _PSF_2_0,
        "url": "https://github.com/mhammond/pywin32",
        "platforms": ["Windows"],
        "exclude_from_inventory": True,
    },
    {
        "name": "libffi",
        "attribution_path": "LIBFFI_LICENSE.txt",
        "spdx": _MIT,
        "url": "https://github.com/libffi/libffi",
    },
    {
        "name": "ncurses",
        "attribution_path": "NCURSES_LICENSE.txt",
        "spdx": "X11",
        "url": "https://invisible-island.net/ncurses/",
        "platforms": ["Linux", "Darwin"],
    },
    {
        "name": "liblzma",
        "attribution_path": "LZMA_ACKNOWLEDGEMENT.txt",
        "url": "https://tukaani.org/xz/",
    },
    {
        "name": "libmpdec",
        "attribution_path": "MPDEC_LICENSE.txt",
        "spdx": _BSD_2_CLAUSE,
        "url": "https://www.bytereef.org/mpdecimal/index.html",
    },
    {
        "name": "tcl",
        "attribution_path": "TCL_LICENSE.txt",
        "url": "https://github.com/tcltk/tcl",
        "platforms": ["Windows", "Darwin"],
    },
    {
        "name": "tk",
        "attribution_path": "TK_LICENSE.txt",
        "url": "https://github.com/tcltk/tk",
        "platforms": ["Windows", "Darwin"],
    },
    {
        "name": "zlib",
        "attribution_path": "ZLIB_LICENSE.txt",
        "url": "https://github.com/madler/zlib",
        "spdx": "Zlib",
    },
    {
        "name": "libzstd",
        "attribution_path": "LIBZSTD_LICENSE.txt",
        "url": "https://github.com/facebook/zstd/",
        "spdx": _BSD_3_CLAUSE,
        "platforms": ["Linux"],
    },
    {
        "name": "bzip2",
        "attribution_path": "BZIP2_LICENSE.txt",
        "url": "https://gitlab.com/bzip2/bzip2",
        "spdx": "bzip2-1.0.6",
    },
    {
        "name": "libexpat",
        "attribution_path": "LIBEXPAT_LICENSE.txt",
        "url": "https://github.com/libexpat/libexpat",
        "spdx": _MIT,
    },
    {
        "name": "ICU",
        "attribution_path": "ICU_LICENSE.txt",
        "url": "https://github.com/unicode-org/icu",
        "spdx": "Unicode-DFS-2016",
        "platforms": ["Linux"],
    },
    {
        "name": "PySide6",
        "sort_key": "Qt.PySide6",
        "attribution_path": "PYSIDE6_LICENSE.txt",
        "url": "https://code.qt.io/cgit/pyside/pyside-setup.git/",
        "spdx": "LGPL-3.0-only",
    },
    {
        "name": "Qt",
        "sort_key": "Qt",
        "attribution_path": "QT_LICENSE.txt",
        "url": "https://code.qt.io/",
        "spdx": "LGPL-3.0-only",
    },
    {
        "name": "Shiboken6",
        "sort_key": "Qt.Shiboken6",
        "attribution_path": "SHIBOKEN6_LICENSE.txt",
        "url": "https://code.qt.io/cgit/pyside/pyside-setup.git/",
        "spdx": "LGPL-3.0-only",
    },
]

# Some packages specify their license but do not include it in the repository/package
# We attribute these manually using _ADDITIONAL_ATTRIBUTIONS
_EXPECTED_MISSING_LICENSE: set[str] = {"pywin32"}

# Mapping from import/module names used in the PyInstaller allowlist's DEPENDENCIES
# to the package names used in attributions. Only needed when they differ.
_BUNDLED_IMPORT_TO_PACKAGE_NAME = {
    "dateutil": "python-dateutil",
    "yaml": "PyYAML",
    "qtpy": "QtPy",
    "PySide6": "PySide6",
    "shiboken6": "Shiboken6",
}

# Dependencies that are our own packages and don't need third-party attribution
_BUNDLED_OWN_PACKAGES = {"deadline", "deadline_job_attachments"}


def _get_desired_python_version() -> str:
    if platform.system() == "Darwin":
        return "3.13"
    elif platform.system() == "Windows":
        return "3.13"
    elif platform.system() == "Linux":
        return "3.13"
    raise RuntimeError("Platform not supported")


class PythonInstall:
    _interpreter_path: Optional[Path]
    _version: str
    _dev: bool

    def __init__(self, arg: str, version: str, dev: bool):
        """
        Create a python installation based in the passed in --python argument
        If the argument was "mise", query mise for an installed python interpreter of the desired version (only allowed in dev mode)
        If the argument was "uv", let uv install the desired python version (only allowed in dev mode)
        If the argument is "current", use the current Python interpreter
        If the argument is anything else, check to see if it is a path to a file, if it is, assume this is the path to a Python interpreter
        """
        if arg == "mise":
            interpreter_path = PythonInstall._get_mise_interpreter_path(version, dev)
        elif arg == "uv":
            if not dev:
                raise RuntimeError("Cannot use uv for Python interpreter outside of dev mode")
            interpreter_path = None
        elif arg == "current":
            interpreter_path = Path(sys.executable)
        else:
            interpreter_path = Path(arg)

        if interpreter_path is not None:
            if not interpreter_path.is_file():
                raise RuntimeError(
                    "Specified python interpreter path either doesn't exist or is not a file"
                )
            python_version_output = subprocess.check_output(
                [interpreter_path, "--version"], text=True
            )
            version_match = _PYTHON_VERSION_REGEX.match(python_version_output)
            if version_match is None:
                raise RuntimeError(
                    f"Python interpreter candidate at {interpreter_path} is not a Python interpreter"
                )
            interpreter_version = f"{version_match.group(1)}.{version_match.group(2)}"
            if interpreter_version != version:
                raise RuntimeError(
                    f"Python interpreter candidate at {interpreter_path} has version {interpreter_version} which does not match specified version {version}"
                )

        self._interpreter_path = interpreter_path
        self._version = version
        self._dev = dev

    @staticmethod
    def _get_mise_interpreter_path(version: str, dev: bool) -> Path:
        if not dev:
            raise RuntimeError("Cannot use mise for Python interpreter outside of dev mode")

        python_install_path = Path(
            subprocess.check_output(["mise", "where", f"python@{version}"], text=True).strip()
        )
        if not python_install_path.is_dir():
            raise RuntimeError(
                f"mise where python@{version} returned {python_install_path} which is not a directory."
            )
        if platform.system() == "Windows":
            python_exe_name = "python.exe"
        else:
            python_exe_name = "python"
        return python_install_path / "bin" / python_exe_name

    def get_uv_venv_python_args(self) -> list[str]:
        if self._dev:
            if self._interpreter_path is None:
                return ["--python", self._version]
            else:
                return [
                    "--python",
                    str(self._interpreter_path),
                    "--python-preference",
                    "only-system",
                    "--no-python-downloads",
                ]
        else:
            return [
                "--python",
                str(self._interpreter_path),
                "--python-preference",
                "only-system",
                "--no-python-downloads",
            ]


def get_pip_index_url() -> Optional[str]:
    try:
        result = subprocess.check_output(
            ["pip", "config", "get", "global.index-url"], text=True, stderr=subprocess.STDOUT
        )
        return result.strip()
    except subprocess.CalledProcessError as e:
        if "No such key" in e.output:
            return None
        raise


def uv_pip(args: list[str], venv: Path, dev: bool) -> None:
    """
    Convenience function that calls `uv pip [args]` against the virtual envrionment at a given Path
    """
    index_args = []
    pip_index_url = get_pip_index_url()
    if pip_index_url is not None:
        index_args = ["--default-index", pip_index_url]
    else:
        if not dev:
            raise RuntimeError("Expected a pip index url to be configured outside of dev mode.")
    subprocess.check_call(
        ["uv", "pip", *args, *index_args], env={**os.environ, "VIRTUAL_ENV": str(venv)}
    )


def _get_sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf8")).hexdigest()


class _PackageLicenseInfo:
    name: str
    version: str
    license_text: str
    notice_text: Optional[str]
    expect_missing_license: bool
    url: Optional[str]
    license: Optional[str]

    def __init__(self, pip_license_info: dict[str, str]):
        name = pip_license_info["Name"]
        version = pip_license_info["Version"]
        url = pip_license_info["URL"]
        license = pip_license_info["License"]

        if name == "UNKNOWN":
            raise RuntimeError("Package missing name")
        self.name = name

        if version == "UNKNOWN":
            raise RuntimeError(f"Package {name} missing version")
        self.version = version

        if url == "UNKNOWN":
            self.url = None
        else:
            self.url = url

        if name in _ATTRIBUTIONS_ALLOW_LIST and "spdx" in _ATTRIBUTIONS_ALLOW_LIST[name]:
            self.license = _ATTRIBUTIONS_ALLOW_LIST[name]["spdx"]
        elif license == "UNKNOWN":
            self.license = None
        else:
            self.license = license

        license_text = pip_license_info["LicenseText"]
        notice_text = pip_license_info["NoticeText"]

        if license_text == "UNKNOWN" and name not in _EXPECTED_MISSING_LICENSE:
            raise RuntimeError(f"Package {name} missing license text")
        self.license_text = license_text

        if notice_text == "UNKNOWN":
            self.notice_text = None
        else:
            self.notice_text = notice_text

    def check_against_attributions_allow_list(self) -> None:
        if self.name not in _ATTRIBUTIONS_ALLOW_LIST:
            raise RuntimeError(
                f"Package {self.name} is not in the allow list for the attributions document"
            )

        license_sha256 = self.get_license_sha256()
        license_sha256_version_key = f"license_sha256_{_get_desired_python_version()}"
        if license_sha256_version_key in _ATTRIBUTIONS_ALLOW_LIST[self.name]:
            expected_sha256 = _ATTRIBUTIONS_ALLOW_LIST[self.name][license_sha256_version_key]
        else:
            expected_sha256 = _ATTRIBUTIONS_ALLOW_LIST[self.name]["license_sha256"]
        if license_sha256 != expected_sha256:
            raise RuntimeError(
                f"Package {self.name} has had a change to its license text since added to the allow list. Computed sha256 is {license_sha256}"
            )

        notice_sha256 = self.get_notice_sha256()
        if notice_sha256 is None and "notice_sha256" not in _ATTRIBUTIONS_ALLOW_LIST[self.name]:
            return
        if notice_sha256 is None and "notice_sha256" in _ATTRIBUTIONS_ALLOW_LIST[self.name]:
            raise RuntimeError(
                f"No notice file found for package {self.name} but the allow list has a sha256 for a notice file for {self.name}"
            )
        if notice_sha256 is not None and "notice_sha256" not in _ATTRIBUTIONS_ALLOW_LIST[self.name]:
            raise RuntimeError(
                f"Found notice file with sha256 {notice_sha256} for package {self.name}, but {self.name} does not have a notice file sha256 in teh allow list."
            )
        if notice_sha256 != _ATTRIBUTIONS_ALLOW_LIST[self.name]["notice_sha256"]:
            raise RuntimeError(
                f"Package {self.name} has had a change to its notice text since added to the allow list"
            )

    def get_attribution_text(self) -> str:
        if self.notice_text is None:
            notice_text = "\n"
        else:
            notice_text = f"\n{self.notice_text}\n"

        return f"{self.name}\n\n{self.license_text}{notice_text}"

    def get_license_sha256(self) -> str:
        return _get_sha256(self.license_text)

    def get_notice_sha256(self) -> Optional[str]:
        if self.notice_text is not None:
            return _get_sha256(self.notice_text)
        return None


_ALL_PLATFORMS = ["Darwin", "Linux", "Windows"]

# Packages that are only installed on certain platforms as transitive
# dependencies. When generating attributions, these are always installed
# so that a single venv can produce output for all platforms.
_PLATFORM_CONDITIONAL_PACKAGES: dict[str, list[str]] = {
    "Windows": ["colorama"],
}

# Packages that can only be installed on Windows (have native extensions)
_WINDOWS_ONLY_PACKAGES: set[str] = {"pywin32"}

# Inverse lookup: package name -> set of platforms it belongs to
_PACKAGE_PLATFORMS: dict[str, set[str]] = {}
for _plat, _pkgs in _PLATFORM_CONDITIONAL_PACKAGES.items():
    for _pkg in _pkgs:
        _PACKAGE_PLATFORMS.setdefault(_pkg, set()).add(_plat)


def _get_license_file_names(package: dict) -> list[str]:
    files = package["LicenseFiles"]
    if files == "UNKNOWN":
        return []
    if not isinstance(files, list):
        raise RuntimeError(
            f"Expected a list of license files from pip-licenses for {package['Name']}, got {files!r}"
        )
    return files


def _select_license_files(name: str, files: list[str]) -> tuple[list[str], Optional[str]]:
    """
    Sorts a package's license files into license and notice files. Returns the
    license files (at most one, unless the package is in _EXPECTED_MISSING_LICENSE)
    and the notice file, if any.
    """

    def has_prefix(f: str, prefixes: tuple[str, ...]) -> bool:
        return Path(f).name.upper().startswith(prefixes)

    for override in (_LICENSE_FILE_OVERRIDES, _NOTICE_FILE_OVERRIDES):
        if name in override and override[name] not in files:
            raise RuntimeError(
                f"Override file {override[name]} for package {name} is not one of its license files {files}"
            )

    if name in _NOTICE_FILE_OVERRIDES:
        notice_file: Optional[str] = _NOTICE_FILE_OVERRIDES[name]
    else:
        notice_files = [f for f in files if has_prefix(f, _NOTICE_FILE_PREFIXES)]
        if len(notice_files) > 1:
            raise RuntimeError(
                f"Package {name} has several notice files {notice_files}. Pick one in _NOTICE_FILE_OVERRIDES."
            )
        notice_file = notice_files[0] if notice_files else None

    if name in _LICENSE_FILE_OVERRIDES:
        return [_LICENSE_FILE_OVERRIDES[name]], notice_file

    license_files = [
        f
        for f in files
        if f != notice_file
        and not has_prefix(f, _NOTICE_FILE_PREFIXES)
        and not has_prefix(f, _SKIPPED_FILE_PREFIXES)
    ]
    if len(license_files) > 1 and name not in _EXPECTED_MISSING_LICENSE:
        raise RuntimeError(
            f"Package {name} has several license files {license_files}. Pick one in _LICENSE_FILE_OVERRIDES."
        )
    return license_files, notice_file


def _add_license_texts(pip_licenses_parsed: list[dict], python_path: Path) -> None:
    """
    Sets "LicenseText" and "NoticeText" on each pip-licenses entry, to the text
    of the selected file or "UNKNOWN". The files are read with the target venv's
    interpreter, since pip-licenses reports their names but not reliably their text.
    """
    selected = {
        package["Name"]: _select_license_files(package["Name"], _get_license_file_names(package))
        for package in pip_licenses_parsed
    }
    to_read = {
        name: [*license_files, *([notice_file] if notice_file else [])]
        for name, (license_files, notice_file) in selected.items()
    }
    texts = json.loads(
        subprocess.check_output(
            [python_path, "-I", "-c", _READ_LICENSE_FILES_SCRIPT],
            input=json.dumps(to_read),
            text=True,
            encoding="utf-8",
        )
    )
    for package in pip_licenses_parsed:
        name = package["Name"]
        license_files, notice_file = selected[name]
        package["LicenseText"] = (
            "\n".join(texts[name][f] for f in license_files) if license_files else "UNKNOWN"
        )
        package["NoticeText"] = texts[name][notice_file] if notice_file else "UNKNOWN"


def _get_license_info(python_interpreter: PythonInstall, dev: bool) -> list[_PackageLicenseInfo]:
    repository_root = Path(__file__).parent.parent.parent
    with tempfile.TemporaryDirectory() as td:
        temp = Path(td)
        venv = temp / ".venv"
        python_args = python_interpreter.get_uv_venv_python_args()
        uv_venv_args = ["uv", "venv", venv, *python_args]
        subprocess.check_call(uv_venv_args)
        # The "console" extra is installed because the frozen installer bundles it
        # (see scripts/pyinstaller/allowlist.py), so awscrt has to reach
        # pip-licenses for its license text to land in THIRD_PARTY_LICENSES.
        uv_pip(["install", f"{repository_root}[console]"], venv, dev)
        # Install all platform-conditional packages so pip-licenses discovers
        # them regardless of which OS we're running on.
        # Skip Windows-only packages when not on Windows.
        all_conditional = [
            pkg
            for pkgs in _PLATFORM_CONDITIONAL_PACKAGES.values()
            for pkg in pkgs
            if platform.system() == "Windows" or pkg not in _WINDOWS_ONLY_PACKAGES
        ]
        if all_conditional:
            uv_pip(["install", *all_conditional], venv, dev)
        if platform.system() == "Windows":
            python_path = venv / "Scripts" / "python.exe"
        else:
            python_path = venv / "bin" / "python"

        pip_licenses_output = subprocess.check_output(
            [
                "pip-licenses",
                "--from=meta",
                "--with-urls",
                "--with-license-files",
                "--format=json",
                f"--python={python_path}",
            ],
            text=True,
            encoding="utf-8",
        )
        pip_licenses_parsed = json.loads(pip_licenses_output)
        _add_license_texts(pip_licenses_parsed, python_path)

        # Check for Unicode corruption
        for package in pip_licenses_parsed:
            license_text = package["LicenseText"]
            if "�" in license_text:
                raise RuntimeError(
                    f"Corrupted Unicode detected in license text for package {package['Name']}"
                )

        for package in pip_licenses_parsed:
            name = package["Name"]
            license_text = package["LicenseText"]
            notice_text = package["NoticeText"]
            # Skip "expected missing but found" check for Windows-only packages on Windows
            # (they use _ADDITIONAL_ATTRIBUTIONS for their license text)
            if name in _EXPECTED_MISSING_LICENSE and license_text != "UNKNOWN":
                if name not in _WINDOWS_ONLY_PACKAGES or platform.system() != "Windows":
                    raise RuntimeError(
                        f"Expected pip-licenses to not find a license for {name} but one was found."
                    )
            if license_text == "UNKNOWN" and notice_text != "UNKNOWN":
                raise RuntimeError(
                    f"pip-licenses found a notices file for {name} but no license file. This case is not handled."
                )
            if license_text == "UNKNOWN" and name not in _EXPECTED_MISSING_LICENSE:
                raise RuntimeError(
                    f"pip-licenses did not find a license file for {name} but it was expected to."
                )

        return [
            _PackageLicenseInfo(pip_license_info)
            for pip_license_info in pip_licenses_parsed
            if pip_license_info["Name"] not in _BUNDLED_OWN_PACKAGES
            and pip_license_info["Name"].replace("-", "_") not in _BUNDLED_OWN_PACKAGES
        ]


def packages_to_markdown_table(
    packages: list[_PackageLicenseInfo],
    additional: list[dict[str, str]],
) -> str:
    lines = ["| Name | Version | License | URL |", "| --- | --- | --- | --- |"]
    for pkg in packages:
        url = pkg.url or ""
        license_name = pkg.license or ""
        lines.append(f"| {pkg.name} | {pkg.version} | {license_name} | {url} |")
    for pkg in additional:
        if "platforms" not in pkg or platform.system() in pkg["platforms"]:
            if pkg.get("exclude_from_inventory", False):
                spdx = pkg.get("spdx", "")
                url = pkg.get("url", "")
                version = pkg.get("version", "")
                lines.append(f"| {pkg['name']} | {version} | {spdx} | {url} |")
    return "\n".join(lines)


def _validate_bundled_attributions() -> None:
    """
    Validates that every dependency in the PyInstaller allowlist has a
    corresponding entry in _ATTRIBUTIONS_ALLOW_LIST or _ADDITIONAL_ATTRIBUTIONS.
    """
    pyinstaller_dir = Path(__file__).parent.parent / "pyinstaller"
    sys.path.insert(0, str(pyinstaller_dir))
    from allowlist import DEPENDENCIES

    attributed_names = set(_ATTRIBUTIONS_ALLOW_LIST.keys())
    for entry in _ADDITIONAL_ATTRIBUTIONS:
        attributed_names.add(entry["name"])
    attributed_lower = {n.lower() for n in attributed_names}

    errors = []
    for dep in DEPENDENCIES:
        if dep in _BUNDLED_OWN_PACKAGES:
            continue
        package_name = _BUNDLED_IMPORT_TO_PACKAGE_NAME.get(dep, dep)
        if package_name not in attributed_names and package_name.lower() not in attributed_lower:
            errors.append(
                f"Bundled dependency '{dep}' (package: '{package_name}') has no attribution entry. "
                f"Add it to _ATTRIBUTIONS_ALLOW_LIST or _ADDITIONAL_ATTRIBUTIONS."
            )

    if errors:
        print("ERROR: Bundled dependencies missing attributions:", file=sys.stderr)
        for error in errors:
            print(f"  - {error}", file=sys.stderr)
        sys.exit(1)


def generate_attributions_document(
    out_file: Path,
    python_arg: Optional[str],
    dev: bool,
    inventory_file: Optional[Path],
    versions_file: Optional[Path],
    update_approved_text: bool = False,
) -> None:
    """
    Generate an attributions document for this package and write it to `out_file`.
    Validates (or updates) the approved text golden files for all platforms.
    """
    _validate_bundled_attributions()
    desired_python_version = _get_desired_python_version()
    python_install = PythonInstall(python_arg, desired_python_version, dev)
    license_info = _get_license_info(python_install, dev)
    versions: dict[str, str] = {}

    for package in sorted(license_info, key=lambda info: info.name):
        versions[package.name] = package.version
        if package.name not in _EXPECTED_MISSING_LICENSE:
            package.check_against_attributions_allow_list()

    if inventory_file is not None:
        inventory = packages_to_markdown_table(license_info, _ADDITIONAL_ATTRIBUTIONS)
        with open(inventory_file, "w", encoding="utf8") as f:
            f.write(inventory)

    if versions_file is not None:
        with open(versions_file, "w", encoding="utf8") as f:
            json.dump(versions, f, indent=2)

    for target_platform in _ALL_PLATFORMS:
        # Filter packages to those relevant to this platform
        platform_packages = [
            pkg
            for pkg in license_info
            if pkg.name not in _PACKAGE_PLATFORMS or target_platform in _PACKAGE_PLATFORMS[pkg.name]
        ]

        attributions = []
        for package in sorted(platform_packages, key=lambda info: info.name):
            if package.name not in _EXPECTED_MISSING_LICENSE:
                attributions.append(package.get_attribution_text())

        additional_attributions_path = Path(__file__).parent / "additional"
        for attribution in sorted(
            _ADDITIONAL_ATTRIBUTIONS,
            key=lambda attribution: attribution.get("sort_key", attribution["name"]),
        ):
            if "platforms" not in attribution or target_platform in attribution["platforms"]:
                with open(
                    additional_attributions_path / attribution["attribution_path"],
                    "r",
                    encoding="utf8",
                ) as f:
                    attributions.append(f"{attribution['name']}\n\n{f.read()}\n")

        attributions_text = "".join(attributions)

        approved_text_path = (
            Path(__file__).parent / "approved_text" / target_platform / "THIRD_PARTY_LICENSES"
        )

        if update_approved_text:
            approved_text_path.parent.mkdir(parents=True, exist_ok=True)
            with open(approved_text_path, "w", encoding="utf8") as f:
                f.write(attributions_text)
            print(f"Updated approved text for {target_platform}")
        else:
            # Read as bytes first, then decode explicitly
            # because otherwise certain unicode characters
            # are not decoded properly on Windows
            with open(approved_text_path, "rb") as f:
                raw_bytes = f.read()
            approved_text = raw_bytes.decode("utf-8").replace("\r\n", "\n").replace("\r", "\n")

            if approved_text != attributions_text:
                diff = "".join(
                    difflib.unified_diff(
                        approved_text.splitlines(keepends=True),
                        attributions_text.replace("\r\n", "\n")
                        .replace("\r", "\n")
                        .splitlines(keepends=True),
                        lineterm="",
                    )
                )
                print(
                    f"ERROR: Attributions for {target_platform} did not match approved text:",
                    file=sys.stderr,
                )
                print(diff, file=sys.stderr)
                sys.exit(1)

        if target_platform == platform.system():
            with open(out_file, "w", encoding="utf8") as f:
                f.write(attributions_text)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "-o",
        "--out-file",
        type=Path,
        required=True,
        help="The path to output the attributions document to",
    )
    parser.add_argument(
        "--python",
        type=str,
        required=True,
        help="Argument to pass to `uv venv --python <arg>` when creating a venv",
    )
    parser.add_argument(
        "--dev",
        action="store_true",
        required=False,
        help="If set, `--python-preference only-system --no-python-downloads` will not be passed to `uv venv` so that uv can download python.",
    )
    parser.add_argument(
        "--inventory-file",
        type=Path,
        required=False,
        help="The path to output the package inventory to",
    )
    parser.add_argument(
        "--versions-file",
        type=Path,
        required=False,
        help="The path to output the versions file to",
    )
    parser.add_argument(
        "--update-approved-text",
        action="store_true",
        required=False,
        help="Update the approved text golden files instead of diffing against them.",
    )
    args = parser.parse_args()

    generate_attributions_document(
        args.out_file,
        args.python,
        args.dev,
        args.inventory_file,
        args.versions_file,
        args.update_approved_text,
    )
