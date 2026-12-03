"""Durable, crash-safe storage for the published-round state.

The store keeps an append-only journal.  Every successful publication appends a
single self-contained snapshot record (seq, effective drop rules and the
published rounds with their admission results) and ``fsync``s it before the
commit is acknowledged.  A record is framed as::

    <sha256 of the JSON body as hex> <JSON body>\\n

Reading the journal only accepts records whose checksum verifies and whose
line is newline-terminated.  A process killed while appending therefore leaves
a partial tail that is ignored on the next start: only fully written commits
are restored.  The partial tail is truncated while loading so a new record can
never be glued onto it.

The journal is occasionally rewritten (atomically, via a temp file and
``os.replace``) to a single record.  Compaction is best-effort: the appended
record is already durable, so a failed compaction never turns a successful
publication into a failure.

Only one process may own a journal directory at a time.  An advisory lock is
taken on ``published-state.lock`` when the store is created and released by
:meth:`StateStore.close`; a second console process fails fast instead of
interleaving appends with the first.
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import tempfile
import threading
from typing import Any, Dict, Optional

SCHEMA_VERSION = 1
JOURNAL_NAME = "published-state.log"
LOCK_NAME = "published-state.lock"

try:  # pragma: no cover - not available on Windows
    import fcntl
except ImportError:  # pragma: no cover
    fcntl = None  # type: ignore[assignment]


class StoreError(RuntimeError):
    """The state could not be read from or durably written to the data volume."""


def _fsync_dir(path: str) -> None:
    try:
        fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


class StateStore:
    """A journal of complete state snapshots in ``data_dir``.

    ``data_dir`` is created lazily.  ``path`` points at the journal file.
    """

    def __init__(self, data_dir: str, compact_bytes: int = 2 * 1024 * 1024) -> None:
        if not data_dir:
            raise ValueError("data_dir is required")
        self.data_dir = os.path.abspath(os.fspath(data_dir))
        self.path = os.path.join(self.data_dir, JOURNAL_NAME)
        self._compact_bytes = max(4096, int(compact_bytes))
        self._lock = threading.Lock()
        self._log = logging.getLogger(__name__)
        self._lock_fd: Optional[int] = None
        # Set when a torn tail could not be truncated (e.g. a read-only volume);
        # the next append then starts on a fresh line so the fragment is never
        # glued to a valid record.
        self._torn_tail = False
        self._acquire_dir_lock()

    # -- process ownership --------------------------------------------------

    def _acquire_dir_lock(self) -> None:
        """Advisory lock so two console processes never share one journal."""
        try:
            os.makedirs(self.data_dir, exist_ok=True)
        except OSError:
            # The directory may still be created by append(); only a lock we
            # cannot take at all is fatal here.
            return
        if fcntl is None:  # pragma: no cover - platform fallback
            return
        lock_path = os.path.join(self.data_dir, LOCK_NAME)
        try:
            fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
        except OSError as exc:
            # A read-only or unwritable volume must not stop the console from
            # starting: it can still serve whatever was restored, and writes
            # will fail (and be reported) at publication time.
            self._log.warning("state directory %s is not lockable (%s); starting without the journal lock", self.data_dir, exc)
            return
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            os.close(fd)
            raise StoreError(
                f"state directory {self.data_dir} is already owned by another console process"
            ) from exc
        self._lock_fd = fd

    def close(self) -> None:
        """Release the directory lock (used by tests and clean shutdowns)."""
        with self._lock:
            fd, self._lock_fd = self._lock_fd, None
        if fd is not None:
            try:
                if fcntl is not None:
                    fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)

    # -- encoding -----------------------------------------------------------

    @staticmethod
    def _encode(state: Dict[str, Any]) -> bytes:
        envelope = json.dumps(
            {"version": SCHEMA_VERSION, "state": state},
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        digest = hashlib.sha256(envelope).hexdigest().encode("ascii")
        return digest + b" " + envelope + b"\n"

    @staticmethod
    def _decode(line: bytes) -> Optional[Dict[str, Any]]:
        """Return the state carried by one journal line, or None if incomplete."""
        if not line:
            return None
        digest, sep, body = line.partition(b" ")
        if not sep or len(digest) != 64:
            return None
        if hashlib.sha256(body).hexdigest().encode("ascii") != digest:
            return None
        try:
            envelope = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            return None
        if not isinstance(envelope, dict) or envelope.get("version") != SCHEMA_VERSION:
            return None
        state = envelope.get("state")
        return state if isinstance(state, dict) else None

    # -- loading ------------------------------------------------------------

    def load(self) -> Optional[Dict[str, Any]]:
        """Return the most recent complete snapshot, or None when empty.

        A torn trailing record (no final newline, or a bad checksum) is ignored
        and truncated away.  Raises :class:`StoreError` if the journal exists
        but cannot be read at all.
        """
        with self._lock:
            try:
                with open(self.path, "rb") as handle:
                    raw = handle.read()
            except FileNotFoundError:
                return None
            except OSError as exc:
                raise StoreError(f"cannot read state journal {self.path}: {exc}") from exc

            if raw and not raw.endswith(b"\n"):
                cut = raw.rfind(b"\n") + 1
                self._torn_tail = True
                self._log.warning(
                    "discarding incomplete state journal tail (%d bytes) at %s",
                    len(raw) - cut,
                    self.path,
                )
                raw = raw[:cut]
                try:
                    with open(self.path, "r+b") as handle:
                        handle.truncate(cut)
                        handle.flush()
                        os.fsync(handle.fileno())
                    self._torn_tail = False
                except OSError as exc:
                    # Read-only volume: keep serving, and let append() isolate
                    # the fragment on its next write instead of failing startup.
                    self._log.warning("could not truncate torn journal tail: %s", exc)

            state: Optional[Dict[str, Any]] = None
            for line in raw.split(b"\n"):
                if not line.strip():
                    continue
                decoded = self._decode(line)
                if decoded is not None:
                    state = decoded
            return state

    # -- writing ------------------------------------------------------------

    def append(self, state: Dict[str, Any]) -> None:
        """Durably append one complete state snapshot.

        The call returns only after the record has been written and ``fsync``ed.
        Any failure is surfaced as :class:`StoreError`; the caller must treat
        the publication as failed.
        """
        record = self._encode(state)
        with self._lock:
            try:
                os.makedirs(self.data_dir, exist_ok=True)
                fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
                try:
                    if self._torn_tail:
                        self._write_all(fd, b"\n")
                        self._torn_tail = False
                    self._write_all(fd, record)
                    os.fsync(fd)
                finally:
                    os.close(fd)
            except OSError as exc:
                raise StoreError(f"cannot persist state to {self.path}: {exc}") from exc
            try:
                size = os.path.getsize(self.path)
            except OSError:
                size = 0
            if size > self._compact_bytes:
                self._compact(state)

    @staticmethod
    def _write_all(fd: int, data: bytes) -> None:
        view = memoryview(data)
        while view:
            written = os.write(fd, view)
            if written <= 0:
                raise OSError("short write while persisting state")
            view = view[written:]

    def _compact(self, state: Dict[str, Any]) -> None:
        """Rewrite the journal to one record; failures are non-fatal."""
        try:
            os.makedirs(self.data_dir, exist_ok=True)
            fd, tmp = tempfile.mkstemp(prefix=".published-state.", suffix=".tmp", dir=self.data_dir)
            try:
                with os.fdopen(fd, "wb") as handle:
                    handle.write(self._encode(state))
                    handle.flush()
                    os.fsync(handle.fileno())
                os.replace(tmp, self.path)
                _fsync_dir(self.data_dir)
            except BaseException:
                try:
                    os.unlink(tmp)
                except OSError:
                    pass
                raise
        except Exception as exc:  # noqa: BLE001 - compaction is best effort
            self._log.warning("state journal compaction failed (record already durable): %s", exc)


__all__ = ["JOURNAL_NAME", "LOCK_NAME", "SCHEMA_VERSION", "StateStore", "StoreError"]
