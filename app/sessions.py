"""Per-session stores recovered on independent background threads.

A session's WAL may be large, and replaying it (CRC + SHA-1 over every
record) can take a while.  The old design opened stores lazily from
request handlers under a global lock, so one slow recovery stalled
every other session -- including the one currently recording.

Here each session gets a `SessionHandle` that owns its own recovery
thread.  The registry lock only guards the name -> handle map; it is
never held while a WAL is being replayed.  A handle becomes `ready`
only after its store (index + torn-tail truncation) is complete; until
then request handlers answer 503 + Retry-After instead of blocking.
"""

from __future__ import annotations

import logging
import os
import threading
import time

from store import SegmentStore

log = logging.getLogger("pcm-ingest.sessions")


class SessionAlreadyOpened(Exception):
    """Debug helper tried to delay a session that already started opening."""


class SessionHandle:
    """One session's store plus the recovery state machine behind it."""

    def __init__(
        self,
        name: str,
        session_dir: str,
        segment_bytes: int,
        recovery_delay_ms: int = 0,
    ):
        self.name = name
        self.session_dir = session_dir
        self.segment_bytes = segment_bytes
        # DEBUG ONLY: burn deterministic wall-clock time before scanning,
        # so a reproduction can observe other sessions being served while
        # this session is still recovering.
        self.recovery_delay_ms = max(0, int(recovery_delay_ms))

        self.store: SegmentStore | None = None
        self.state = "pending"  # pending -> recovering -> ready | failed
        self.error: str | None = None
        self.recovery_started_at: float | None = None
        self.scan_started_at: float | None = None
        self.recovery_finished_at: float | None = None
        self.recovered_records = 0
        self.recovered_truncated_bytes = 0
        self.valid_bytes = 0

        self._ready = threading.Event()
        self._meta_lock = threading.Lock()
        self._thread: threading.Thread | None = None

    # ---------------------------------------------------------- lifecycle
    def start(self) -> None:
        """Kick off recovery. Idempotent; never blocks the caller."""
        with self._meta_lock:
            if self._thread is not None:
                return
            self.state = "recovering"
            self.recovery_started_at = time.time()
            self._thread = threading.Thread(
                target=self._recover,
                name=f"recover-{self.name}",
                daemon=True,
            )
            self._thread.start()

    def _recover(self) -> None:
        try:
            if self.recovery_delay_ms:
                log.info(
                    "session %r: delaying recovery %d ms (debug)",
                    self.name, self.recovery_delay_ms,
                )
                time.sleep(self.recovery_delay_ms / 1000.0)
            self.scan_started_at = time.time()
            store = SegmentStore(self.session_dir, self.segment_bytes)
            store.open()  # validates every record, truncates torn tail
            self.store = store
            self.recovered_records = store.recovered_records
            self.recovered_truncated_bytes = store.recovered_truncated_bytes
            self.valid_bytes = store.wal.write_offset
            self.recovery_finished_at = time.time()
            self.state = "ready"
        except Exception as exc:  # noqa: BLE001 - surfaced to clients
            self.error = f"{type(exc).__name__}: {exc}"
            self.recovery_finished_at = time.time()
            self.state = "failed"
            log.exception("session %r: recovery failed", self.name)
        finally:
            self._ready.set()
        log.info(
            "session %r: recovered %d WAL records, discarded %d torn "
            "tail bytes (%.1f ms)",
            self.name,
            self.recovered_records,
            self.recovered_truncated_bytes,
            self.duration_ms() or 0.0,
        )

    def wait_ready(self, timeout: float | None = None) -> bool:
        """Test helper: block until recovery finishes (not used by handlers)."""
        return self._ready.wait(timeout)

    # -------------------------------------------------------------- views
    def is_ready(self) -> bool:
        return self._ready.is_set() and self.state == "ready"

    def elapsed_ms(self) -> float:
        """Time spent recovering so far (0 before start)."""
        return self.duration_ms(live=True) or 0.0

    def duration_ms(self, live: bool = False) -> float | None:
        """Total recovery time; ``live`` falls back to "so far" if unfinished."""
        if self.recovery_started_at is None:
            return None
        end = self.recovery_finished_at
        if end is None:
            if not live:
                return None
            end = time.time()
        return round((end - self.recovery_started_at) * 1000, 1)

    def snapshot(self) -> dict:
        """Recovery metadata safe to read at any time (also while recovering)."""
        scan_ms = None
        if self.scan_started_at is not None and self.recovery_finished_at is not None:
            scan_ms = round(
                (self.recovery_finished_at - self.scan_started_at) * 1000, 1
            )
        return {
            "state": self.state,
            "started_at": self.recovery_started_at,
            "scan_started_at": self.scan_started_at,
            "finished_at": self.recovery_finished_at,
            "duration_ms": self.duration_ms(live=True),
            "elapsed_ms": self.duration_ms(live=True),
            "scan_ms": scan_ms,
            "simulated_delay_ms": self.recovery_delay_ms,
            "recovered_records": self.recovered_records,
            "recovered_truncated_bytes": self.recovered_truncated_bytes,
            "valid_bytes": self.valid_bytes,
            "error": self.error,
        }


class SessionRegistry:
    """Thread-safe map of session name -> handle, with per-session recovery."""

    def __init__(
        self,
        data_dir: str,
        segment_bytes: int,
        slow_session: str = "",
        slow_delay_ms: int = 0,
    ):
        self.data_dir = data_dir
        self.segment_bytes = segment_bytes
        # DEBUG ONLY (ENABLE_DEBUG_RECOVERY): every recovery of a session
        # named ``slow_session`` sleeps ``slow_delay_ms`` before scanning.
        self.slow_session = slow_session
        self.slow_delay_ms = max(0, int(slow_delay_ms))
        self._lock = threading.Lock()
        self._handles: dict[str, SessionHandle] = {}

    def _delay_for(self, name: str) -> int:
        if self.slow_session and name == self.slow_session:
            return self.slow_delay_ms
        return 0

    def _new_handle(self, name: str, delay_ms: int) -> SessionHandle:
        return SessionHandle(
            name,
            os.path.join(self.data_dir, name),
            self.segment_bytes,
            recovery_delay_ms=delay_ms,
        )

    def get(self, name: str) -> SessionHandle:
        """Return the handle for ``name``, starting recovery on first touch.

        The returned handle may still be recovering; callers must check
        ``is_ready()`` and answer 503 rather than wait on the event.
        """
        with self._lock:
            handle = self._handles.get(name)
            if handle is None:
                handle = self._new_handle(name, self._delay_for(name))
                self._handles[name] = handle
                handle.start()
            return handle

    def delayed_open(self, name: str, delay_ms: int) -> SessionHandle:
        """DEBUG ONLY: register a session whose recovery sleeps first.

        Refuses to touch a session that was already opened, so the delay
        is deterministic for the reproduction scripts.
        """
        with self._lock:
            if name in self._handles:
                raise SessionAlreadyOpened(name)
            handle = self._new_handle(name, delay_ms)
            self._handles[name] = handle
            handle.start()
            return handle

    def snapshots(self) -> dict[str, dict]:
        with self._lock:
            handles = list(self._handles.items())
        return {name: handle.snapshot() for name, handle in handles}

    def close_all(self) -> None:
        """Test helper: stop handles' WAL descriptors."""
        with self._lock:
            handles = list(self._handles.values())
            self._handles.clear()
        for handle in handles:
            if handle.store is not None:
                handle.store.wal.close()
