"""Whether a pid names a live process, asked without signalling it on any OS.

WHY THIS EXISTS. ``os.kill(pid, 0)`` is not a probe on Windows: signal 0 is
``CTRL_C_EVENT`` and any other number calls ``TerminateProcess``, so it could interrupt or
kill the process it was asked about, and a stale pid raised [WinError 87] and crashed the
caller.
"""

from __future__ import annotations

import calendar
import os
import re
import select
import subprocess
import sys
import time
from pathlib import Path

ALIVE = "alive"
GONE = "gone"
DENIED = "denied"
UNKNOWN = "unknown"

_PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
_WINDOWS_ERROR_ACCESS_DENIED = 5
_WINDOWS_ERROR_INVALID_PARAMETER = 87
_WINDOWS_STILL_ACTIVE = 259
_WINDOWS_MAX_PID = 0xFFFFFFFF


class _Kernel32:
    """The three kernel32 calls a Windows liveness read needs, behind one seam.

    The tests replace it through ``_windows_kernel32`` with a scripted fake.
    """

    def __init__(self) -> None:
        import ctypes
        from ctypes import wintypes

        self._ctypes = ctypes
        self._wintypes = wintypes
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.OpenProcess.argtypes = (
            wintypes.DWORD,
            wintypes.BOOL,
            wintypes.DWORD,
        )
        kernel32.OpenProcess.restype = wintypes.HANDLE
        kernel32.GetExitCodeProcess.argtypes = (
            wintypes.HANDLE,
            ctypes.POINTER(wintypes.DWORD),
        )
        kernel32.GetExitCodeProcess.restype = wintypes.BOOL
        kernel32.CloseHandle.argtypes = (wintypes.HANDLE,)
        kernel32.CloseHandle.restype = wintypes.BOOL
        self._kernel32 = kernel32

    def open_process(self, pid: int) -> tuple[object | None, int]:
        handle = self._kernel32.OpenProcess(
            _PROCESS_QUERY_LIMITED_INFORMATION, False, pid
        )
        if handle:
            return handle, 0
        return None, self._ctypes.get_last_error()

    def exit_code(self, handle: object) -> int | None:
        code = self._wintypes.DWORD()
        if not self._kernel32.GetExitCodeProcess(handle, self._ctypes.byref(code)):
            return None
        return int(code.value)

    def close(self, handle: object) -> None:
        self._kernel32.CloseHandle(handle)


def _windows_kernel32() -> _Kernel32:
    return _Kernel32()


def _windows_pid_state(pid: int) -> str:
    """Ask Windows about ``pid`` with a query-only handle; never signal it.

    ``os.kill(pid, 0)`` is not a probe on Windows. Signal 0 is ``CTRL_C_EVENT``, any other
    value calls ``TerminateProcess``, and MEASURED on Windows a DEAD pid raised
    ``PermissionError`` ([WinError 5]) exactly as a live process owned by someone else
    does, while another stale pid raised [WinError 87] and crashed its caller.
    ``OpenProcess`` with ``PROCESS_QUERY_LIMITED_INFORMATION`` reads the process without
    touching it, needs no third-party module (an interpreter without psutil can call it)
    and starts no ``tasklist`` child, so no console window opens.
    """
    if not 0 <= pid <= _WINDOWS_MAX_PID:
        raise OverflowError(f"pid {pid} is outside the Windows process-id range")
    try:
        kernel32 = _windows_kernel32()
    except (AttributeError, ImportError, OSError):
        return UNKNOWN
    handle, error = kernel32.open_process(pid)
    if handle is None:
        if error == _WINDOWS_ERROR_ACCESS_DENIED:
            return DENIED
        if error == _WINDOWS_ERROR_INVALID_PARAMETER:
            return GONE
        return UNKNOWN
    try:
        code = kernel32.exit_code(handle)
    finally:
        kernel32.close(handle)
    if code is None:
        return UNKNOWN
    return ALIVE if code == _WINDOWS_STILL_ACTIVE else GONE


def pid_state(pid: int) -> str:
    """:data:`ALIVE`, :data:`GONE`, :data:`DENIED` or :data:`UNKNOWN` for ``pid``.

    POSIX: ``os.kill(pid, 0)``, unchanged. ESRCH is GONE and EPERM is DENIED, which is a
    process that exists and is not ours. ``kill(2)`` with signal 0 fails with nothing
    else, so UNKNOWN is unreachable there in practice. Windows: see
    :func:`_windows_pid_state`; ``os.kill`` is never called.

    An out-of-range pid raises ``OverflowError`` on both, for the caller to decide.
    """
    if sys.platform == "win32":
        return _windows_pid_state(pid)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return GONE
    except PermissionError:
        return DENIED
    except OSError:
        return UNKNOWN
    return ALIVE


def pid_alive(pid: int, *, denied: bool = True, unknown: bool = True) -> bool:
    """True if ``pid`` names a live process.

    POSIX keeps ``os.kill(pid, 0)``, one syscall on one pid. Windows asks
    ``OpenProcess`` instead -- see :func:`_windows_pid_state`.

    ``denied`` is the answer for a process that exists and is not ours (EPERM, or
    ``ERROR_ACCESS_DENIED``), and ``unknown`` the answer when the probe cannot say. Both
    default to ALIVE: every default caller uses this to gate a delete, a repair write or a
    restart, so an unknown answer must not authorize the action. A caller that mirrors the
    shell's ``kill -0``, where any refusal reads as gone, passes ``denied=False``.

    An out-of-range pid raises ``OverflowError`` for the caller to decide.
    """
    state = pid_state(pid)
    if state == ALIVE:
        return True
    if state == GONE:
        return False
    return denied if state == DENIED else unknown


def _linux_start(pid):
    # The command name may hold spaces and brackets, so count fields from its last one.
    fields = Path(f"/proc/{pid}/stat").read_text().rpartition(")")[2].split()
    if fields[0] == "Z":
        return None
    boot = re.search(r"^btime (\d+)$", Path("/proc/stat").read_text(), re.M)
    return int(boot[1]) + int(fields[19]) / os.sysconf("SC_CLK_TCK")


def _windows_start(pid):
    import win32api
    import win32process

    handle = win32api.OpenProcess(_PROCESS_QUERY_LIMITED_INFORMATION, False, pid)
    try:
        return win32process.GetProcessTimes(handle)["CreationTime"].timestamp()
    finally:
        handle.Close()


def _ps_start(pid):
    shown = subprocess.run(
        ["ps", "-o", "stat=,lstart=", "-p", str(pid)],
        env={**os.environ, "LC_ALL": "C", "TZ": "UTC"},
        capture_output=True,
        text=True,
        check=True,
        timeout=5,
    ).stdout
    state, _, started = shown.strip().partition(" ")
    if state.startswith("Z"):
        return None
    return calendar.timegm(time.strptime(started.strip(), "%a %b %d %H:%M:%S %Y"))


def process_start(pid: int) -> float | None:
    """When the process began, in epoch seconds; None if there is none, or it is a zombie."""
    if sys.platform == "win32":
        read = _windows_start
    else:
        read = _linux_start if sys.platform.startswith("linux") else _ps_start
    try:
        return None if pid_state(pid) == GONE else read(pid)
    except Exception:  # noqa: BLE001 - each OS fails in its own way for a gone process
        return None


def exit_handle(pid: int):
    """A handle that turns readable when the process ends, for ``wait_readable``.

    None where the process is gone already or the OS has no such descriptor (Windows).
    """
    try:
        if hasattr(os, "pidfd_open"):
            return open(os.pidfd_open(pid), "rb", buffering=0)
        if hasattr(select, "KQ_FILTER_PROC"):
            queue = select.kqueue()
            ends = select.kevent(
                pid,
                filter=select.KQ_FILTER_PROC,
                flags=select.KQ_EV_ADD,
                fflags=select.KQ_NOTE_EXIT,
            )
            try:
                queue.control([ends], 0)
            except OSError:
                queue.close()
                raise
            return queue
    except OSError:
        pass
    return None
