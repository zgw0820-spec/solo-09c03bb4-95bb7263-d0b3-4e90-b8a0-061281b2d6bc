"""Bounded pool of per-session WAL file descriptors.

The service is a single process and keeps one ``wal.log`` per session.
Without a bound, every session ever opened leaves one WAL fd open for
the whole process lifetime (including the fd used by startup recovery).

``WalFdPool`` caps the number of WAL fds that may be open at the same
time (``WAL_MAX_OPEN``; ``0`` means unlimited).  Access to a session goes
through :meth:`WalFdPool.lease`, which:

* guarantees the session's WAL fd is open for the whole operation -- a
  WAV mix spans many ``pread`` calls and must not have its fd evicted
  mid-read;
* counts the operation as a busy lease, so an fd whose session has work
  in flight is never closed;
* when the cap is reached, evicts the least-recently-used *idle*
  session (close its fd but keep the in-memory index -- reopening the
  session just opens the file again and keeps serving);
* if every slot is held by an operation in flight, waits up to
  ``wait_timeout`` for a lease to drain; on timeout raises
  :class:`WalCapacityError`, which the API maps to ``503`` with
  ``Retry-After``.

File opens and recovery runs while holding the pool condition lock, so
the pool's accounting always matches the fds visible in ``/proc/<pid>/fd``
at every instant.
"""

from __future__ import annotations

import logging
import os
import threading
import time
from dataclasses import dataclass

from store import SegmentStore

log = logging.getLogger("pcm-ingest.pool")


class WalCapacityError(Exception):
    """Raised when no WAL fd slot can be secured before the wait timeout."""

    def __init__(self, max_open: int, wait_timeout: float):
        self.max_open = max_open
        self.wait_timeout = wait_timeout
        # Suggest a retry cadence no longer than the server-side wait.
        self.retry_after_seconds = max(1.0, wait_timeout)
        super().__init__(
            f"WAL fd limit of {max_open} reached and every open session "
            f"has an operation in flight; waited {wait_timeout:g}s"
        )


@dataclass
class SessionState:
    session: str
    store: SegmentStore
    fd_open: bool = False
    ever_opened: bool = False
    leases: int = 0
    last_used: float = 0.0


class Lease:
    """Context manager holding one session's WAL slot for an operation."""

    __slots__ = ("pool", "state", "_held")

    def __init__(self, pool: "WalFdPool", state: SessionState):
        self.pool = pool
        self.state = state
        self._held = True

    def __enter__(self) -> SegmentStore:
        return self.state.store

    def __exit__(self, exc_type, exc, tb) -> bool:
        if self._held:
            self._held = False
            self.pool._release(self.state)
        return False


class WalFdPool:
    """Owns the mapping ``session -> SegmentStore`` and the fd budget."""

    def __init__(self, data_dir: str, segment_bytes: int,
                 max_open: int = 16, wait_timeout: float = 10.0):
        self.data_dir = data_dir
        self.segment_bytes = segment_bytes
        # max_open == 0 disables the cap (legacy unbounded behaviour).
        self.max_open = max(0, int(max_open))
        self.wait_timeout = max(0.0, float(wait_timeout))
        self._cond = threading.Condition(threading.Lock())
        self._states: dict[str, SessionState] = {}
        self._open_count = 0

    # ------------------------------------------------------------- leasing
    def lease(self, session: str) -> Lease:
        """Acquire a lease on ``session``; blocks/raises per capacity."""
        return self._acquire(session, self.wait_timeout)

    def _acquire(self, session: str, timeout: float) -> Lease:
        deadline = time.monotonic() + timeout
        with self._cond:
            st = self._states.get(session)
            if st is None:
                st = SessionState(
                    session=session,
                    store=SegmentStore(
                        os.path.join(self.data_dir, session),
                        self.segment_bytes,
                    ),
                    last_used=time.monotonic(),
                )
                self._states[session] = st
            st.last_used = time.monotonic()

            # Fast path: the WAL fd is already open and stays reserved
            # for the duration of this lease.
            if st.fd_open:
                st.leases += 1
                return Lease(self, st)

            # Need an fd slot (brand-new session or an evicted one).
            while True:
                if self.max_open == 0 or self._open_count < self.max_open:
                    break  # a free slot exists

                victim = self._pick_evictable_locked()
                if victim is not None:
                    self._evict_locked(victim)
                    break  # the eviction freed exactly one slot

                # All open sessions are busy: wait for an operation to
                # finish so its session becomes evictable.
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise WalCapacityError(self.max_open, self.wait_timeout)
                self._cond.wait(timeout=min(remaining, 0.25))

            # Slot secured. Account for the fd before opening so the
            # bookkeeping stays truthful even if open/recover raises.
            self._open_count += 1
            try:
                if st.ever_opened:
                    # Index and recovery stats live in the store; only
                    # the fd was closed by eviction.
                    st.store.reopen_wal()
                else:
                    # First access: open + torn-tail recovery. The fd
                    # opened here is part of the budget too.
                    st.store.open()
                    st.ever_opened = True
                    log.info(
                        "session %r: recovered %d WAL records, discarded %d "
                        "torn-tail bytes (wal_fd=%s, pool cap=%s, "
                        "open_fds=%d)",
                        session,
                        st.store.recovered_records,
                        st.store.recovered_truncated_bytes,
                        st.store.wal.fd_no,
                        self.max_open if self.max_open else "unlimited",
                        self._open_count,
                    )
            except BaseException:
                self._open_count -= 1
                raise
            st.fd_open = True
            st.leases += 1
            return Lease(self, st)

    def _release(self, st: SessionState) -> None:
        with self._cond:
            st.leases = max(0, st.leases - 1)
            st.last_used = time.monotonic()
            # Waking waiters lets them re-scan for the now-idle LRU
            # victim instead of waiting out the poll interval.
            self._cond.notify_all()

    # ----------------------------------------------------------- eviction
    def _pick_evictable_locked(self) -> SessionState | None:
        """Least-recently-used session with an open fd and no leases."""
        victim: SessionState | None = None
        for st in self._states.values():
            if st.fd_open and st.leases == 0:
                if victim is None or st.last_used < victim.last_used:
                    victim = st
        return victim

    def _evict_locked(self, st: SessionState) -> None:
        st.store.wal.close()
        st.fd_open = False
        self._open_count -= 1
        log.info(
            "WAL fd evicted for session %r (cap=%d, open_fds=%d); "
            "index retained, reopen on next access",
            st.session, self.max_open, self._open_count,
        )

    def close_all(self) -> None:
        """Close every open WAL fd (used by tests/shutdown)."""
        with self._cond:
            for st in self._states.values():
                if st.fd_open:
                    st.store.wal.close()
                    st.fd_open = False
            self._open_count = 0

    # ------------------------------------------------------------ observability
    def summary(self) -> dict:
        with self._cond:
            return {
                "max_open": self.max_open,
                "open_fds": self._open_count,
                "sessions": len(self._states),
            }

    def snapshot(self) -> dict:
        with self._cond:
            now = time.monotonic()
            return {
                "max_open": self.max_open,
                "wait_timeout_seconds": self.wait_timeout,
                "open_fd_count": self._open_count,
                "states": [
                    {
                        "session": st.session,
                        "fd_open": st.fd_open,
                        "leases": st.leases,
                        "wal_fd": st.store.wal.fd_no if st.fd_open else None,
                        "last_used_age_seconds": round(now - st.last_used, 3),
                        "recovered_records": st.store.recovered_records,
                    }
                    for st in sorted(
                        self._states.values(), key=lambda s: s.last_used
                    )
                ],
            }


class MixGate:
    """Controllable barrier that freezes WAV synthesis per session.

    Debug/test hook used by the local reproduction: arming a session
    makes the synthesis checkpoint block until :meth:`release`.  The
    blocked mix keeps its pool lease (and therefore its WAL fd), which
    proves that one stalled synthesis never blocks ingestion into
    another session while a slot remains.

    The gate is a no-op for sessions that were never armed, so normal
    playback latency is unaffected.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._events: dict[str, threading.Event] = {}
        self._armed: set[str] = set()
        self._waiting: dict[str, int] = {}

    def arm(self, session: str) -> None:
        with self._lock:
            self._events[session] = threading.Event()
            self._armed.add(session)
            self._waiting[session] = 0

    def release(self, session: str) -> bool:
        with self._lock:
            event = self._events.get(session)
            self._armed.discard(session)
        if event is not None:
            event.set()
            return True
        return False

    def checkpoint(self, session: str) -> None:
        """Block at a synthesis checkpoint while the gate is armed."""
        with self._lock:
            event = self._events.get(session) if session in self._armed else None
        if event is None:
            return
        with self._lock:
            self._waiting[session] = self._waiting.get(session, 0) + 1
        try:
            event.wait()
        finally:
            with self._lock:
                self._waiting[session] = max(0, self._waiting.get(session, 1) - 1)

    def state(self, session: str | None = None) -> dict:
        with self._lock:
            keys = [session] if session else sorted(self._armed | set(self._events))
            return {
                key: {
                    "armed": key in self._armed,
                    "waiting": self._waiting.get(key, 0),
                    "released": key in self._events
                    and self._events[key].is_set(),
                }
                for key in keys
            }
