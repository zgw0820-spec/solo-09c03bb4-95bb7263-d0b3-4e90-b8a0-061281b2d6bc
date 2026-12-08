"""FastAPI ingest + on-demand stereo mix for a two-track field recording.

Left and right tracks arrive as separate fixed-length PCM segments,
numbered from 1, possibly out of order. Every accepted segment is
appended to the session WAL and fsynced before the ACK goes out.

All access to a session's WAL goes through :class:`WalFdPool`, which
bounds the number of concurrently open WAL file descriptors (including
the one used by recovery) and leases each session for the duration of
an operation so eviction can never close an fd in use.
"""

from __future__ import annotations

import io
import logging
import math
import os
import re
import wave

from fastapi import FastAPI, HTTPException, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import FileResponse, JSONResponse, Response

from fd_pool import MixGate, WalCapacityError, WalFdPool
from store import ConflictError, TRACKS

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("pcm-ingest")

# ------------------------------------------------------------------ config
SAMPLE_RATE = int(os.environ.get("SAMPLE_RATE", "16000"))
SEGMENT_SECONDS = float(os.environ.get("SEGMENT_SECONDS", "1"))
SAMPLE_WIDTH = 2  # bytes, 16-bit little-endian mono per track
SEGMENT_BYTES = int(SAMPLE_RATE * SEGMENT_SECONDS) * SAMPLE_WIDTH
DATA_DIR = os.environ.get("DATA_DIR", "./data")
ENABLE_DEBUG_CRASH = os.environ.get("ENABLE_DEBUG_CRASH", "") == "1"

# Cap on WAL fds open at once in this single process. Counts every
# session WAL fd, including ones opened during startup recovery.
# 0 disables the cap (one fd per touched session, legacy behaviour).
WAL_MAX_OPEN = int(os.environ.get("WAL_MAX_OPEN", "16"))
# When the cap is full and every open session is busy, a request for
# another session waits this many seconds for a slot before 503.
WAL_OPEN_WAIT_TIMEOUT = float(os.environ.get("WAL_OPEN_WAIT_TIMEOUT", "10"))
if WAL_MAX_OPEN < 0:
    raise RuntimeError("WAL_MAX_OPEN must be >= 0 (0 means unlimited)")
if WAL_OPEN_WAIT_TIMEOUT < 0:
    raise RuntimeError("WAL_OPEN_WAIT_TIMEOUT must be >= 0")

STATIC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")

app = FastAPI(title="PCM segment ingest & stereo mix")

pool = WalFdPool(
    DATA_DIR,
    SEGMENT_BYTES,
    max_open=WAL_MAX_OPEN,
    wait_timeout=WAL_OPEN_WAIT_TIMEOUT,
)
mix_gate = MixGate()

_SESSION_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


def validate_session(session: str) -> None:
    if not _SESSION_RE.match(session):
        raise HTTPException(400, "invalid session name")


def capacity_http(exc: WalCapacityError) -> HTTPException:
    """Map pool exhaustion to 503 with a Retry-After hint."""
    retry_after = str(max(1, int(math.ceil(exc.retry_after_seconds))))
    return HTTPException(
        status_code=503,
        detail={
            "error": "wal_fd_capacity",
            "message": str(exc),
            "max_open": exc.max_open,
            "wait_timeout_seconds": exc.wait_timeout,
            "retry_after_seconds": exc.retry_after_seconds,
        },
        headers={"Retry-After": retry_after},
    )


# ------------------------------------------------------------------ ingest
def _put_in_lease(session: str, track: int, seq: int, payload: bytes) -> str:
    # The lease (and thus the WAL fd) stays held for the whole
    # append+fsync critical section; eviction cannot touch it.
    with pool.lease(session) as store:
        return store.put(track, seq, payload)


@app.post("/sessions/{session}/segments/{track}/{seq}", status_code=201)
async def put_segment(session: str, track: str, seq: int, request: Request):
    validate_session(session)
    t = TRACKS.get(track.upper())
    if t is None:
        raise HTTPException(400, "track must be L or R")
    if seq < 1:
        raise HTTPException(422, "segment numbers start at 1")
    payload = await request.body()
    if len(payload) != SEGMENT_BYTES:
        raise HTTPException(
            422,
            f"segment must be exactly {SEGMENT_BYTES} bytes "
            f"({SAMPLE_RATE} Hz x {SEGMENT_SECONDS}s x {SAMPLE_WIDTH}B), "
            f"got {len(payload)}",
        )
    try:
        result = await run_in_threadpool(_put_in_lease, session, t, seq, payload)
    except WalCapacityError as exc:
        raise capacity_http(exc)
    except ConflictError as exc:
        raise HTTPException(409, str(exc))
    body = {"session": session, "track": track.upper(), "seq": seq}
    if result == "duplicate":
        return JSONResponse({**body, "status": "duplicate"}, status_code=200)
    return {**body, "status": "stored"}


# -------------------------------------------------------------------- mix
def _interleave(left: bytes, right: bytes) -> bytearray:
    """Interleave two mono 16-bit LE tracks into stereo frames."""
    frame = bytearray(len(left) * 2)
    frame[0::4] = left[0::2]
    frame[1::4] = left[1::2]
    frame[2::4] = right[0::2]
    frame[3::4] = right[1::2]
    return frame


def _build_wav(store, entries, session: str) -> bytes:
    # Controlled-pause hook (no-op unless the session gate is armed).
    # Runs inside the pool lease, so a paused mix keeps its WAL fd.
    mix_gate.checkpoint(session)
    stereo = bytearray()
    for l_entry, r_entry in entries:
        stereo += _interleave(
            store.read_payload(l_entry), store.read_payload(r_entry)
        )
    buf = io.BytesIO()
    with wave.open(buf, "wb") as wav:
        wav.setnchannels(2)
        wav.setsampwidth(SAMPLE_WIDTH)
        wav.setframerate(SAMPLE_RATE)
        wav.writeframes(bytes(stereo))
    return buf.getvalue()


@app.get("/sessions/{session}/mix")
def mix(session: str, start: int = 1):
    validate_session(session)
    if start < 1:
        raise HTTPException(422, "start segment must be >= 1")
    try:
        with pool.lease(session) as store:
            segs, entries, next_seg, missing = store.continuous_run(start)
            headers = {
                "X-Mix-Next-Segment": str(next_seg),
                "X-Mix-Next-Missing-Channels": ",".join(missing),
            }
            if not segs:
                return JSONResponse(
                    {
                        "detail": f"no complete segments from {start}",
                        "next_segment": next_seg,
                        "missing_channels": missing,
                    },
                    status_code=404,
                    headers=headers,
                )
            # The lease spans the whole build: every pread below is safe
            # against fd eviction for the duration of this request.
            wav_bytes = _build_wav(store, entries, session)
            headers.update({
                "X-Mix-Start-Segment": str(segs[0]),
                "X-Mix-End-Segment": str(segs[-1]),
                "X-Mix-Segment-Count": str(len(segs)),
            })
            return Response(content=wav_bytes, media_type="audio/wav", headers=headers)
    except WalCapacityError as exc:
        raise capacity_http(exc)


# ------------------------------------------------------------------ status
@app.get("/sessions/{session}/status")
def status(session: str):
    validate_session(session)
    try:
        with pool.lease(session) as store:
            left = store.segments(0)
            right = store.segments(1)
            both = set(left) & set(right)
            prefix = 0
            while prefix + 1 in both:
                prefix += 1
            return {
                "session": session,
                "spec": {
                    "sample_rate": SAMPLE_RATE,
                    "segment_seconds": SEGMENT_SECONDS,
                    "sample_width": SAMPLE_WIDTH,
                    "segment_bytes": SEGMENT_BYTES,
                },
                "tracks": {"L": left, "R": right},
                "complete_prefix_from_1": prefix,
                "wal": {
                    "valid_bytes": store.wal.write_offset,
                    "recovered_records": store.recovered_records,
                    "recovered_truncated_bytes": store.recovered_truncated_bytes,
                },
                "fd_pool": pool.summary(),
            }
    except WalCapacityError as exc:
        raise capacity_http(exc)


# ------------------------------------------------------------------ health
@app.get("/healthz")
def healthz():
    return {
        "ok": True,
        "wal_max_open": WAL_MAX_OPEN,
        "wal_open_wait_timeout": WAL_OPEN_WAIT_TIMEOUT,
        "fd_pool": pool.summary(),
        "debug_crash": ENABLE_DEBUG_CRASH,
    }


# ----------------------------------------------------------- debug controls
if ENABLE_DEBUG_CRASH:
    @app.post("/debug/crash")
    def debug_crash(session: str, track: str, seq: int, cut: int = 10):
        """Write a torn WAL record, fsync, then die (simulated power cut)."""
        validate_session(session)
        t = TRACKS.get(track.upper())
        if t is None:
            raise HTTPException(400, "track must be L or R")
        try:
            with pool.lease(session) as store:
                payload = bytes((i * 31 + seq) & 0xFF for i in range(SEGMENT_BYTES))
                offset = store.wal.simulate_torn_append(t, seq, payload, cut)
        except WalCapacityError as exc:
            raise capacity_http(exc)
        log.warning(
            "simulated crash: wrote %d torn bytes at WAL offset %d, exiting",
            cut, offset,
        )
        os._exit(1)

    @app.post("/debug/mix-gate")
    def debug_mix_gate_control(session: str, action: str = "pause"):
        """Arm/release a controllable pause inside one session's WAV mix.

        ``pause`` arms the gate (the next mix for the session blocks at
        its synthesis checkpoint); ``resume`` releases it; ``status``
        reports armed/waiting counts.
        """
        validate_session(session)
        if action == "pause":
            mix_gate.arm(session)
            log.warning("mix gate armed for session %r", session)
            return {"session": session, "action": action, "gate": mix_gate.state(session)[session]}
        if action == "resume":
            released = mix_gate.release(session)
            log.warning("mix gate released for session %r (existed=%s)", session, released)
            return {"session": session, "action": action, "released": released}
        if action == "status":
            return {"session": session, "gate": mix_gate.state(session).get(session)}
        raise HTTPException(400, "action must be pause, resume or status")

    @app.get("/debug/mix-gate")
    def debug_mix_gate_status(session: str | None = None):
        if session is not None:
            validate_session(session)
        return {"gates": mix_gate.state(session)}

    @app.get("/debug/fd-pool")
    def debug_fd_pool():
        """Detailed WAL fd pool state (fds, leases, LRU ages)."""
        return pool.snapshot()


# ------------------------------------------------------------------- page
@app.get("/")
def index():
    return FileResponse(os.path.join(STATIC_DIR, "index.html"))
