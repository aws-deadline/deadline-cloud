# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

import ctypes
import sys
from ctypes import wintypes
from pathlib import Path

# Stops mypy from type checking this module on other platforms.
assert sys.platform == "win32"

_TOKEN_QUERY = 0x0008
_TOKEN_USER_CLASS = 1
_SDDL_REVISION_1 = 1
_DACL_SECURITY_INFORMATION = 0x00000004

# Private library instances, so these prototypes can't clash with other ctypes users in the process.
_kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
_advapi32 = ctypes.WinDLL("advapi32", use_last_error=True)

_kernel32.GetCurrentProcess.argtypes = []
_kernel32.GetCurrentProcess.restype = wintypes.HANDLE
_kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
_kernel32.CloseHandle.restype = wintypes.BOOL
_kernel32.LocalFree.argtypes = [ctypes.c_void_p]
_kernel32.LocalFree.restype = ctypes.c_void_p

_advapi32.OpenProcessToken.argtypes = [
    wintypes.HANDLE,
    wintypes.DWORD,
    ctypes.POINTER(wintypes.HANDLE),
]
_advapi32.OpenProcessToken.restype = wintypes.BOOL
_advapi32.GetTokenInformation.argtypes = [
    wintypes.HANDLE,
    ctypes.c_int,
    ctypes.c_void_p,
    wintypes.DWORD,
    ctypes.POINTER(wintypes.DWORD),
]
_advapi32.GetTokenInformation.restype = wintypes.BOOL
_advapi32.ConvertSidToStringSidW.argtypes = [ctypes.c_void_p, ctypes.POINTER(wintypes.LPWSTR)]
_advapi32.ConvertSidToStringSidW.restype = wintypes.BOOL
_advapi32.ConvertStringSecurityDescriptorToSecurityDescriptorW.argtypes = [
    wintypes.LPCWSTR,
    wintypes.DWORD,
    ctypes.POINTER(ctypes.c_void_p),
    ctypes.POINTER(wintypes.ULONG),
]
_advapi32.ConvertStringSecurityDescriptorToSecurityDescriptorW.restype = wintypes.BOOL
_advapi32.SetFileSecurityW.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, ctypes.c_void_p]
_advapi32.SetFileSecurityW.restype = wintypes.BOOL


class _SidAndAttributes(ctypes.Structure):
    _fields_ = [("Sid", ctypes.c_void_p), ("Attributes", wintypes.DWORD)]


class _TokenUser(ctypes.Structure):
    _fields_ = [("User", _SidAndAttributes)]


def _last_error() -> OSError:
    return ctypes.WinError(ctypes.get_last_error())


def _get_process_user_sid() -> str:
    """Returns the SID of the user running this process, like "S-1-5-21-...-1001"."""
    token = wintypes.HANDLE()
    if not _advapi32.OpenProcessToken(
        _kernel32.GetCurrentProcess(), _TOKEN_QUERY, ctypes.byref(token)
    ):
        raise _last_error()
    try:
        size = wintypes.DWORD()
        # Fails by design: a call without a buffer only reports the size needed.
        _advapi32.GetTokenInformation(token, _TOKEN_USER_CLASS, None, 0, ctypes.byref(size))
        buffer = ctypes.create_string_buffer(size.value)
        if not _advapi32.GetTokenInformation(
            token, _TOKEN_USER_CLASS, buffer, size, ctypes.byref(size)
        ):
            raise _last_error()

        # The SID is stored in the buffer, so the buffer must outlive this conversion.
        sid = _TokenUser.from_buffer(buffer).User.Sid
        sid_string = wintypes.LPWSTR()
        if not _advapi32.ConvertSidToStringSidW(sid, ctypes.byref(sid_string)):
            raise _last_error()
        try:
            return ctypes.wstring_at(sid_string)
        finally:
            _kernel32.LocalFree(sid_string)
    finally:
        _kernel32.CloseHandle(token)


def reset_directory_permissions(directory: Path) -> None:
    """
    Replaces the directory's access control list so that only the user running this process,
    the Administrators group, and SYSTEM have access. Each gets full control, inherited by
    the directory's files and subdirectories.

    Raises:
        OSError: If the permissions can't be changed.
    """
    # SDDL: https://learn.microsoft.com/en-us/windows/win32/secauthz/ace-strings
    # A = allow, OICI = inherited by files and subdirectories, FA = full control,
    # BA = Administrators, SY = SYSTEM
    trustees = (_get_process_user_sid(), "BA", "SY")
    sddl = "D:" + "".join(f"(A;OICI;FA;;;{trustee})" for trustee in trustees)

    descriptor = ctypes.c_void_p()
    if not _advapi32.ConvertStringSecurityDescriptorToSecurityDescriptorW(
        sddl, _SDDL_REVISION_1, ctypes.byref(descriptor), None
    ):
        raise _last_error()
    try:
        if not _advapi32.SetFileSecurityW(
            str(directory.resolve()), _DACL_SECURITY_INFORMATION, descriptor
        ):
            raise _last_error()
    finally:
        _kernel32.LocalFree(descriptor)
