#!/usr/bin/env python3
"""Shared HTTP helpers for the reproduction / verification scripts.

Stdlib only, so it runs on the host without installing app dependencies.
Every request records the response's ``X-Server-Time`` header (the
server's own epoch clock), which is how the reproduction proves that an
ACK or a mix response really landed before the old session finished its
WAL recovery -- without comparing against the client's clock.
"""

import json
import os
import time
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
SAMPLES = os.path.join(HERE, "..", "samples")


def _req(method, url, data=None, headers=None, timeout=30.0):
    req = urllib.request.Request(
        url, data=data, method=method,
        headers=headers or {},
    )
    started = time.time()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read()
            return {
                "status": resp.status,
                "headers": {k.lower(): v for k, v in resp.headers.items()},
                "body": body,
                "wall": started,
                "server_time": float(resp.headers["X-Server-Time"])
                if "X-Server-Time" in resp.headers else None,
            }
    except urllib.error.HTTPError as e:
        body = e.read()
        return {
            "status": e.code,
            "headers": {k.lower(): v for k, v in e.headers.items()},
            "body": body,
            "wall": started,
            "server_time": float(e.headers["X-Server-Time"])
            if "X-Server-Time" in e.headers else None,
        }


def post_segment(base, session, track, seq, payload, timeout=30.0):
    return _req(
        "POST",
        f"{base}/sessions/{session}/segments/{track}/{seq}",
        data=payload,
        headers={"Content-Type": "application/octet-stream"},
        timeout=timeout,
    )


def get_mix(base, session, start=1, timeout=30.0):
    return _req("GET", f"{base}/sessions/{session}/mix?start={start}",
                timeout=timeout)


def get_status(base, session, timeout=30.0):
    return _req("GET", f"{base}/sessions/{session}/status", timeout=timeout)


def get_debug_sessions(base, timeout=30.0):
    return _req("GET", f"{base}/debug/sessions", timeout=timeout)


def sample_payload(track, seq):
    path = os.path.join(SAMPLES, track, f"{seq:06d}.pcm")
    with open(path, "rb") as f:
        return f.read()


def as_json(resp):
    return json.loads(resp["body"].decode())


def recovery_meta(resp):
    """Pull recovery metadata out of a status or 503 body."""
    body = as_json(resp)
    if isinstance(body.get("detail"), dict):  # FastAPI HTTPException envelope
        return body["detail"].get("recovery", {}), body["detail"]
    return body.get("recovery", {}), body


def wait_ready(base, session, timeout=60.0, poll=0.05):
    """Poll /status until the session reports ready; returns the body."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        st = as_json(get_status(base, session))
        if st.get("state") == "ready":
            return st
        time.sleep(poll)
    raise TimeoutError(f"session {session!r} did not become ready in {timeout}s")


def int_header(resp, name, default=None):
    value = resp["headers"].get(name)
    if value is None:
        return default
    try:
        return int(value)
    except (TypeError, ValueError):
        return default
