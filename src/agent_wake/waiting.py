"""Native readiness waits: descriptors, sockets, process handles and a wake signal.

Each wait blocks in the kernel until a handle is readable or the timeout passes; none
samples on a timer.
"""

import contextlib
import errno
import operator
import os
import selectors
import socket
import stat
import threading
from concurrent.futures import Future


def wait_for_result(operation, timeout):
    """Bound a CLI's wait for blocking work that cannot be cancelled in the driver."""
    result = Future()

    def run():
        try:
            result.set_result(operation())
        except Exception as exc:
            result.set_exception(exc)

    threading.Thread(target=run, daemon=True).start()
    return result.result(timeout=timeout)


def _always_readable(fd):
    """A regular file or directory, which POSIX readiness reports readable at once.

    The kernel selectors disagree about them: epoll refuses both with EPERM, and macOS
    kqueue refuses a directory with EINVAL and reports an empty file unreadable, while
    poll there marks a directory POLLNVAL. fstat also raises EBADF for a closed one.
    """
    if os.name == "nt":
        return False  # Winsock waits on sockets only.
    mode = os.fstat(fd).st_mode
    return stat.S_ISREG(mode) or stat.S_ISDIR(mode)


def _waitable(handle):
    """A process sentinel (an int handle) or a multiprocessing pipe: not a Winsock socket."""
    from multiprocessing import connection

    kinds = (int, connection.Connection, getattr(connection, "PipeConnection", int))
    return isinstance(handle, kinds)


def wait_handles(handles, timeout):
    """Wait on process sentinels and pipes with ``multiprocessing.connection.wait``.

    Windows: a child process's sentinel is a process handle and a worker's pipe a named
    pipe, and Winsock select takes sockets only. ``connection.wait``
    waits on handles, pipes and sockets together. Returns entries in input order, duplicates
    included, as ``wait_readable`` does.
    """
    from multiprocessing import connection

    def key(handle):
        return ("handle", handle) if isinstance(handle, int) else ("object", id(handle))

    unique = list({key(handle): handle for handle in handles}.values())
    ready = {key(handle) for handle in connection.wait(unique, timeout)}
    return [handle for handle in handles if key(handle) in ready]


def wait_readable(handles, timeout):
    """Return the readable entries in input order, including duplicate handles."""
    if timeout is not None and timeout < 0:
        raise ValueError("timeout must be non-negative")
    if os.name == "nt" and any(_waitable(handle) for handle in handles):
        return wait_handles(handles, timeout)
    entries = []
    for handle in handles:
        fd = handle if isinstance(handle, int) else handle.fileno()
        if fd < 0:
            raise ValueError(f"file descriptor cannot be a negative integer ({fd})")
        entries.append((fd, handle))

    if not entries and os.name == "nt":
        # Winsock select requires at least one socket.
        threading.Event().wait(timeout)
        return []

    fds = {fd for fd, _ in entries}
    always = {fd for fd in fds if _always_readable(fd)}
    with selectors.DefaultSelector() as selector:
        fileno = getattr(selector, "fileno", None)
        if fileno is not None and fileno() in fds:
            # The selector took the number of a closed input descriptor.
            raise OSError(errno.EBADF, os.strerror(errno.EBADF))
        for fd in fds - always:
            selector.register(fd, selectors.EVENT_READ)
        ready = always | {
            key.fd for key, _ in selector.select(0 if always else timeout)
        }
    return [handle for fd, handle in entries if fd in ready]


class WatchFd(int):
    """Distinct descriptor token so a reused numeric fd carries a fresh identity."""

    __slots__ = ()


def _fd_is_open(fd, handle=None):
    if os.name == "nt":
        if handle is None or isinstance(handle, int):
            return False
        try:
            if handle.fileno() != fd:
                return False
            if hasattr(handle, "getsockopt"):
                handle.getsockopt(socket.SOL_SOCKET, socket.SO_TYPE)
            return True
        except (ValueError, OSError):
            return False
    try:
        os.fstat(fd)
    except OSError:
        return False
    return True


class ReadableWaiter:
    """Persistent selector that keeps watches registered across repeated waits.

    Maintains one ``selectors.DefaultSelector`` per loop or source, diffing only
    handles that enter, leave, close, or change identity so steady-state waits
    stay O(ready) instead of rebuilding an epoll/kqueue set on every call.
    """

    def __init__(self, selector_factory=selectors.DefaultSelector):
        self._selector_factory = selector_factory
        self._selector = None
        self._selector_fd = None
        self._pid = None
        self._registered = {}
        self._always = {}
        self._cache_valid = False
        self._last_handles = ()
        self._last_entries = ()
        self._last_non_ints = ()
        self._fd_handles = {}
        self._closed = False

    def _clear_cache(self):
        self._cache_valid = False
        self._last_handles = ()
        self._last_entries = ()
        self._last_non_ints = ()
        self._fd_handles = {}

    def _ensure_selector(self):
        pid = os.getpid()
        if self._selector is not None and self._pid != pid:
            inherited = self._selector
            self._selector = None
            self._selector_fd = None
            self._registered.clear()
            self._always.clear()
            self._clear_cache()
            with contextlib.suppress(OSError, ValueError):
                inherited.close()
        if self._selector is None:
            if self._closed:
                raise ValueError("ReadableWaiter is closed")
            selector = self._selector_factory()
            fileno = getattr(selector, "fileno", None)
            self._selector = selector
            self._selector_fd = fileno() if fileno is not None else None
            self._pid = pid
        return self._selector

    def _unregister_fd(self, fd):
        if self._registered.pop(fd, None) is not None and self._selector is not None:
            with contextlib.suppress(KeyError, ValueError, OSError):
                self._selector.unregister(fd)
        self._always.pop(fd, None)

    def _non_ints_unchanged(self):
        for fd, handle in self._last_non_ints:
            try:
                if handle.fileno() != fd:
                    return False
            except (ValueError, OSError):
                return False
        return True

    def _resolve_handles(self, handles_tuple):
        entries = []
        desired = {}
        fd_handles = {}
        non_ints = []
        for handle in handles_tuple:
            if isinstance(handle, int):
                fd = int(handle)
                if fd < 0:
                    continue
            else:
                try:
                    fd = handle.fileno()
                except (ValueError, OSError):
                    continue
                if fd < 0:
                    continue
                non_ints.append((fd, handle))
            if fd == self._selector_fd:
                continue
            entries.append((fd, handle))
            fd_handles.setdefault(fd, []).append(handle)
            if fd not in desired or type(desired[fd]) is int:
                desired[fd] = handle
        return entries, desired, fd_handles, non_ints

    def _sync(self, handles_tuple):
        selector = self._ensure_selector()
        entries, desired, fd_handles, non_ints = self._resolve_handles(handles_tuple)
        stale_reg = [
            fd
            for fd, prev in self._registered.items()
            if fd not in desired or prev is not desired[fd]
        ]
        for fd in stale_reg:
            self._unregister_fd(fd)
        stale_always = [
            fd
            for fd, prev in self._always.items()
            if fd not in desired or prev is not desired[fd]
        ]
        for fd in stale_always:
            self._always.pop(fd, None)
        dropped = set()
        for fd, handle in desired.items():
            if fd in self._registered or fd in self._always:
                continue
            try:
                if _always_readable(fd):
                    self._always[fd] = handle
                    continue
                selector.register(fd, selectors.EVENT_READ)
            except (ValueError, KeyError, OSError):
                dropped.add(fd)
            else:
                self._registered[fd] = handle
        if dropped:
            entries = [(fd, handle) for fd, handle in entries if fd not in dropped]
            non_ints = [(fd, handle) for fd, handle in non_ints if fd not in dropped]
            for fd in dropped:
                fd_handles.pop(fd, None)
        self._last_handles = handles_tuple
        self._cache_valid = not dropped
        self._last_entries = tuple(entries)
        self._last_non_ints = tuple(non_ints)
        self._fd_handles = fd_handles
        return self._last_entries

    def _purge_closed(self, handles_tuple):
        for fd, handle in list(self._registered.items()):
            if not _fd_is_open(fd, handle):
                self._unregister_fd(fd)
        for fd, handle in list(self._always.items()):
            if not _fd_is_open(fd, handle):
                self._always.pop(fd, None)
        self._clear_cache()
        entries = []
        fd_handles = {}
        non_ints = []
        for handle in handles_tuple:
            if isinstance(handle, int):
                fd = int(handle)
            else:
                try:
                    fd = handle.fileno()
                except (ValueError, OSError):
                    continue
            if fd in self._registered or fd in self._always:
                entries.append((fd, handle))
                fd_handles.setdefault(fd, []).append(handle)
                if not isinstance(handle, int):
                    non_ints.append((fd, handle))
        self._last_handles = handles_tuple
        self._last_entries = tuple(entries)
        self._last_non_ints = tuple(non_ints)
        self._fd_handles = fd_handles
        return self._last_entries

    def _collect_ready_handles(self, entries, always, events):
        if not always and not events:
            return []
        ready = set(always)
        ready.update(key.fd for key, _ in events)
        if len(ready) == 1:
            fd = next(iter(ready))
            return list(self._fd_handles.get(fd, ()))
        return [handle for fd, handle in entries if fd in ready]

    def wait_readable(self, handles, timeout):
        """Return the readable entries in input order, including duplicate handles."""
        if timeout is not None and timeout < 0:
            raise ValueError("timeout must be non-negative")
        seq = handles if isinstance(handles, (tuple, list)) else tuple(handles)
        if os.name == "nt" and any(_waitable(handle) for handle in seq):
            return wait_handles(seq, timeout)
        if (
            self._cache_valid
            and len(seq) == len(self._last_handles)
            and all(map(operator.is_, seq, self._last_handles))
            and self._non_ints_unchanged()
        ):
            entries = self._last_entries
        else:
            entries = self._sync(seq if type(seq) is tuple else tuple(seq))
        if not entries:
            if os.name == "nt":
                threading.Event().wait(timeout)
                return []
            selector = self._ensure_selector()
            always = ()
            selector.select(0 if always else timeout)
            return []
        selector = self._ensure_selector()
        always = self._always
        try:
            events = selector.select(0 if always else timeout)
        except OSError as exc:
            if exc.errno != errno.EBADF:
                raise
            entries = self._purge_closed(seq if type(seq) is tuple else tuple(seq))
            always = self._always
            if not entries:
                if os.name == "nt":
                    threading.Event().wait(timeout)
                return []
            events = selector.select(0 if always else timeout)
        return self._collect_ready_handles(entries, always, events)

    def discard(self, handle):
        """Drop a descriptor or handle from the persistent selector if registered."""
        if isinstance(handle, int):
            self._unregister_fd(int(handle))
        else:
            fd = None
            with contextlib.suppress(ValueError, OSError):
                fd = handle.fileno()
            if fd is not None and fd >= 0:
                self._unregister_fd(fd)
            for reg_fd, reg_handle in list(self._registered.items()):
                if reg_handle is handle:
                    self._unregister_fd(reg_fd)
            for always_fd, always_handle in list(self._always.items()):
                if always_handle is handle:
                    self._always.pop(always_fd, None)
        self._clear_cache()

    def reset(self):
        """Unregister every tracked descriptor so the next wait re-registers fresh."""
        for fd in list(self._registered):
            self._unregister_fd(fd)
        self._always.clear()
        self._clear_cache()

    def close(self):
        """Close the persistent selector and release all tracked references."""
        self._closed = True
        self._registered.clear()
        self._always.clear()
        self._clear_cache()
        selector, self._selector, self._selector_fd = self._selector, None, None
        self._pid = None
        if selector is not None:
            with contextlib.suppress(OSError, ValueError):
                selector.close()

    def __enter__(self):
        return self

    def __exit__(self, _exc_type, _exc, _tb):
        self.close()

    def __del__(self):
        with contextlib.suppress(Exception):
            self.close()


class WakeSignal:
    """Interrupt a native wait. POSIX pipes also work with network-denied sandboxes.

    ``close`` closes each end once and clears both, under the same lock ``notify`` and
    ``consume`` take, so neither can reach a descriptor number another file has reused.
    """

    def __init__(self):
        self._lock = threading.Lock()
        self.sockets = os.name == "nt"
        if self.sockets:
            self.reader, self.writer = socket.socketpair()
            self.reader.setblocking(False)
            self.writer.setblocking(False)
        else:
            reader, self.writer = os.pipe()
            self.reader = WatchFd(reader)
            os.set_blocking(self.reader, False)
            os.set_blocking(self.writer, False)

    def notify(self):
        with self._lock, contextlib.suppress(BlockingIOError, OSError):
            if self.writer is None:
                return
            if self.sockets:
                self.writer.send(b"1")
            else:
                os.write(self.writer, b"1")

    def consume(self):
        with self._lock:
            if self.reader is None:
                raise OSError(errno.EBADF, os.strerror(errno.EBADF))
            if self.sockets:
                self.reader.recv(65536)
            else:
                os.read(self.reader, 65536)

    def close(self):
        with self._lock:
            handles, self.reader, self.writer = (self.reader, self.writer), None, None
            for handle in handles:
                if handle is None:
                    continue
                if self.sockets:
                    handle.close()
                else:
                    os.close(handle)
