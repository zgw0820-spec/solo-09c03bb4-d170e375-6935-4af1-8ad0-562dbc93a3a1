"""FastAPI ingest + on-demand stereo mix for a two-track field recording.

Left and right tracks arrive as separate fixed-length PCM segments,
numbered from 1, possibly out of order. Every accepted segment is
appended to the session WAL and fsynced before the ACK goes out.

Session stores are recovered on per-session background threads (see
``sessions.py``): a large old session replaying its WAL must not stop a
different session from acknowledging new segments or serving its mix.
Requests that land on a session that is still recovering get ``503`` +
``Retry-After`` immediately instead of blocking on the recovery.
"""

from __future__ import annotations

import io
import logging
import os
import re
import time
import wave

from fastapi import FastAPI, HTTPException, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import FileResponse, JSONResponse, Response

from sessions import SessionAlreadyOpened, SessionRegistry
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
ENABLE_DEBUG_RECOVERY = os.environ.get("ENABLE_DEBUG_RECOVERY", "") == "1"
DEBUG_RECOVERY_DELAY_MS = int(os.environ.get("DEBUG_RECOVERY_DELAY_MS", "0"))
DEBUG_SLOW_SESSION = os.environ.get("DEBUG_SLOW_SESSION", "")
# How long an ingest/mix request may wait for its OWN session's WAL replay
# before answering 503 + Retry-After. A session never waits on another
# session's recovery, so a slow old session cannot delay the live one.
RECOVERY_WAIT_MS = int(os.environ.get("RECOVERY_WAIT_MS", "250"))

STATIC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")

app = FastAPI(title="PCM segment ingest & stereo mix")

_registry = SessionRegistry(
    DATA_DIR,
    SEGMENT_BYTES,
    slow_session=DEBUG_SLOW_SESSION if ENABLE_DEBUG_RECOVERY else "",
    slow_delay_ms=DEBUG_RECOVERY_DELAY_MS if ENABLE_DEBUG_RECOVERY else 0,
)
_SESSION_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


@app.middleware("http")
async def _stamp_server_time(request: Request, call_next):
    """Stamp every response with the server's wall clock (epoch seconds).

    Verification compares ACK / mix response times against the old
    session's recorded recovery-finish time without relying on client
    clock skew.
    """
    response = await call_next(request)
    response.headers["X-Server-Time"] = f"{time.time():.3f}"
    return response


def get_handle(session: str):
    if not _SESSION_RE.match(session):
        raise HTTPException(400, "invalid session name")
    return _registry.get(session)


def ready_store(session: str, wait_ms: int | None = None):
    """Return a fully recovered store, failing fast if it is not ready.

    Waiting (bounded, default ``RECOVERY_WAIT_MS``) is only ever on the
    requested session's own recovery thread: a fresh or small session is
    usually ready in a few milliseconds, and a huge WAL gets a quick
    503 + Retry-After instead of a hung request. Crucially this never
    waits for *another* session, which is what used to let one old
    session's replay stall the session currently recording.
    """
    handle = get_handle(session)
    if not handle.is_ready():
        if wait_ms is None:
            wait_ms = RECOVERY_WAIT_MS
        if wait_ms > 0:
            handle.wait_ready(wait_ms / 1000.0)
    if not handle.is_ready():
        detail = {
            "detail": "session is recovering after restart; retry shortly",
            "session": session,
            "state": handle.state,
            "recovery": handle.snapshot(),
        }
        raise HTTPException(
            503,
            detail=detail,
            headers={"Retry-After": "1"},
        )
    return handle.store


# ------------------------------------------------------------------ ingest
@app.post("/sessions/{session}/segments/{track}/{seq}", status_code=201)
async def put_segment(session: str, track: str, seq: int, request: Request):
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
        # Resolve the store in the threadpool: the bounded wait for this
        # session's own recovery must not block the event loop (that
        # would stall every other session's HTTP traffic).
        store = await run_in_threadpool(ready_store, session)
        result = await run_in_threadpool(store.put, t, seq, payload)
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


def _build_wav(store, entries) -> bytes:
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
    if start < 1:
        raise HTTPException(422, "start segment must be >= 1")
    store = ready_store(session)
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
    wav_bytes = _build_wav(store, entries)
    headers.update({
        "X-Mix-Start-Segment": str(segs[0]),
        "X-Mix-End-Segment": str(segs[-1]),
        "X-Mix-Segment-Count": str(len(segs)),
    })
    return Response(content=wav_bytes, media_type="audio/wav", headers=headers)


# ------------------------------------------------------------------ status
@app.get("/sessions/{session}/status")
def status(session: str):
    """Always answer quickly, even mid-recovery (shows progress instead).

    The page polls this while a session is recovering, so blocking here
    would defeat the progress display. Track lists are omitted until the
    WAL replay (and torn-tail truncation) has finished.
    """
    handle = get_handle(session)
    if not handle.is_ready() and RECOVERY_WAIT_MS > 0:
        # Give this session's own (usually sub-ms) replay a short chance
        # before showing a "recovering" progress body.
        handle.wait_ready(RECOVERY_WAIT_MS / 1000.0)
    recovery = handle.snapshot()
    body = {
        "session": session,
        "spec": {
            "sample_rate": SAMPLE_RATE,
            "segment_seconds": SEGMENT_SECONDS,
            "sample_width": SAMPLE_WIDTH,
            "segment_bytes": SEGMENT_BYTES,
        },
        "state": handle.state,
        "recovery": recovery,
        "tracks": None,
        "complete_prefix_from_1": None,
        "wal": None,
    }
    if not handle.is_ready():
        body["retry_after_seconds"] = 1
        return body
    store = handle.store
    left = store.segments(0)
    right = store.segments(1)
    both = set(left) & set(right)
    prefix = 0
    while prefix + 1 in both:
        prefix += 1
    body["tracks"] = {"L": left, "R": right}
    body["complete_prefix_from_1"] = prefix
    body["wal"] = {
        "valid_bytes": store.wal.write_offset,
        "recovered_records": store.recovered_records,
        "recovered_truncated_bytes": store.recovered_truncated_bytes,
    }
    return body


@app.get("/debug/sessions")
def debug_sessions():
    """DEBUG ONLY: recovery timeline for every opened session."""
    if not (ENABLE_DEBUG_CRASH or ENABLE_DEBUG_RECOVERY):
        raise HTTPException(404, "debug endpoints are disabled")
    return {
        "sessions": _registry.snapshots(),
        "server_time": time.time(),
        "debug_crash": ENABLE_DEBUG_CRASH,
        "debug_recovery": ENABLE_DEBUG_RECOVERY,
    }


@app.post("/debug/recovery")
def debug_recovery(session: str, delay_ms: int | None = None):
    """DEBUG ONLY: register ``session`` with a slow WAL replay.

    Must be called before anything else touches the session. It returns
    immediately; recovery spends ``delay_ms`` sleeping and only then
    scans the WAL, so other sessions keep serving throughout.
    """
    if not ENABLE_DEBUG_RECOVERY:
        raise HTTPException(404, "debug recovery endpoint is disabled")
    if not _SESSION_RE.match(session):
        raise HTTPException(400, "invalid session name")
    if delay_ms is None:
        delay_ms = DEBUG_RECOVERY_DELAY_MS
    try:
        handle = _registry.delayed_open(session, delay_ms)
    except SessionAlreadyOpened:
        raise HTTPException(
            409,
            f"session {session!r} is already open; use a fresh session name",
        )
    return {"session": session, "state": handle.state,
            "simulated_delay_ms": handle.recovery_delay_ms}


# ----------------------------------------------------------- debug: crash
if ENABLE_DEBUG_CRASH:
    @app.post("/debug/crash")
    def debug_crash(session: str, track: str, seq: int, cut: int = 10):
        """Write a torn WAL record, fsync, then die (simulated power cut)."""
        t = TRACKS.get(track.upper())
        if t is None:
            raise HTTPException(400, "track must be L or R")
        store = ready_store(session)
        payload = bytes((i * 31 + seq) & 0xFF for i in range(SEGMENT_BYTES))
        offset = store.wal.simulate_torn_append(t, seq, payload, cut)
        log.warning(
            "simulated crash: wrote %d torn bytes at WAL offset %d, exiting",
            cut, offset,
        )
        os._exit(1)


# ------------------------------------------------------------------- page
@app.get("/")
def index():
    return FileResponse(os.path.join(STATIC_DIR, "index.html"))
