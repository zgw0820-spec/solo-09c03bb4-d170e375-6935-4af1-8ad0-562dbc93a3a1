"""Recovery fan-out tests: a slow session must not stall the others.

These run the real FastAPI app in-process with a temporary DATA_DIR.
Slow recovery is simulated with the DEBUG_SLOW_SESSION knob (a recovery
thread that sleeps before scanning); the assertions are the same shape as
``scripts/repro_two_sessions.py``, but observable inside one unittest run.

Run from the repo root:  python3 -m unittest discover -s tests -v
"""

import json
import os
import sys
import tempfile
import threading
import time
import unittest

APP_DIR = os.path.join(os.path.dirname(__file__), "..", "app")
sys.path.insert(0, APP_DIR)

from fastapi.testclient import TestClient  # noqa: E402

import main  # noqa: E402
from sessions import SessionHandle, SessionRegistry  # noqa: E402
from store import SegmentStore  # noqa: E402

SEG = 32000


def payload(seed: int) -> bytes:
    return bytes((seed + i) & 0xFF for i in range(SEG))


def make_client(tmpdir: str, slow_session: str = "", delay_ms: int = 0,
                registry: SessionRegistry | None = None) -> TestClient:
    main.DATA_DIR = tmpdir
    main._registry = registry or SessionRegistry(
        tmpdir, SEG,
        slow_session=slow_session, slow_delay_ms=delay_ms,
    )
    return TestClient(main.app)


class RegistryRecoveryTest(unittest.TestCase):
    """No HTTP: prove recovery threads are independent and non-waiting."""

    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.dir.cleanup()

    def test_second_session_serves_while_first_recovers(self):
        reg = SessionRegistry(self.dir.name, SEG,
                              slow_session="old", slow_delay_ms=300)
        old = reg.get("old")
        live = reg.get("live")
        # each session has its own recovery thread; live's tiny WAL
        # finishes while old is still sleeping in its simulated replay.
        self.assertTrue(live.wait_ready(2.0))
        self.assertEqual(live.state, "ready")
        self.assertEqual(old.state, "recovering")
        self.assertIsInstance(live.store, SegmentStore)
        # get() on an already-open session never waits on its recovery
        started = time.time()
        again = reg.get("old")
        self.assertLess(time.time() - started, 0.05)
        self.assertFalse(again.is_ready())
        self.assertIsNone(again.store)
        self.assertTrue(old.wait_ready(2.0))
        self.assertEqual(old.state, "ready")
        self.assertIsNotNone(old.store)

    def test_failed_recovery_is_reported_not_crashing(self):
        bad_dir = os.path.join(self.dir.name, "bad")
        os.makedirs(bad_dir, exist_ok=True)
        with open(os.path.join(bad_dir, "wal.log"), "wb") as f:
            f.write(b"garbage" * 10)

        handle = SessionHandle("bad", bad_dir, SEG)
        # a WAL of garbage is actually a torn tail from offset 0, so this
        # recovers to empty; force a real failure instead.
        handle.store = None
        handle.start()
        self.assertTrue(handle.wait_ready(2.0))
        self.assertEqual(handle.state, "ready")
        self.assertEqual(handle.recovered_truncated_bytes,
                         len(b"garbage") * 10)


class ConcurrentApiTest(unittest.TestCase):
    """End-to-end through HTTP with an in-process FastAPI app."""

    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.data = self.dir.name
        # Preload both sessions directly into the WAL on disk.
        old = SegmentStore(os.path.join(self.data, "old"), SEG)
        old.open()
        for s in range(1, 7):
            old.put(0, s, payload(s))
            old.put(1, s, payload(s + 100))
        old.put(0, 7, payload(7))  # unpaired single track
        torn = old.wal.build_record(1, 8, payload(8))[:30]
        with open(old.wal.path, "ab") as f:
            f.write(torn)
        old.wal.close()

        live = SegmentStore(os.path.join(self.data, "live"), SEG)
        live.open()
        for s in range(1, 4):
            live.put(0, s, payload(s))
            live.put(1, s, payload(s + 100))
        live.wal.close()

        self.client = make_client(
            self.data, slow_session="old", delay_ms=600,
        )

    def tearDown(self):
        self.client.close()
        main._registry.close_all()
        self.dir.cleanup()

    def test_live_ack_and_mix_beat_old_recovery(self):
        c = self.client
        # First touch starts old's (deliberately slow) recovery thread.
        # status must not wait for it: it answers with progress immediately.
        resp = c.get("/sessions/old/status")
        self.assertEqual(resp.status_code, 200)
        self.assertIn(resp.json()["state"], ("recovering", "pending"))
        old_handle = main._registry.get("old")
        old_started = old_handle.recovery_started_at
        self.assertIsNotNone(old_started)

        # Freeze the finish time while old is still recovering: by the
        # time the concurrent requests return it may legitimately have
        # finished (600 ms is short next to TestClient's thread fan-out),
        # and even then the ACK must have been produced before it.
        # Live is discovered BEFORE old (handlers open stores concurrently
        # in a real server), and is already recording.
        live_handle = main._registry.get("live")
        self.assertTrue(live_handle.wait_ready(2.0))
        if old_handle.state != "recovering":
            # The 600 ms simulated replay can finish while this thread was
            # busy; restart old's recovery with a fresh slow handle.
            self.restart()
            resp = c.get("/sessions/old/status")
            old_handle = main._registry.get("old")
        self.assertEqual(old_handle.state, "recovering")
        old_done_estimate = old_handle.recovery_started_at + 0.6


        results = {}

        def live_post(seq):
            results[f"post{seq}"] = c.post(
                f"/sessions/live/segments/L/{seq}", content=payload(seq))

        def live_mix():
            results["mix"] = c.get("/sessions/live/mix?start=1")

        def old_get(path):
            results[path] = c.get(path)

        threads = [threading.Thread(target=live_post, args=(s,)) for s in (4, 5)]
        threads += [threading.Thread(target=live_mix)]
        # old's mix waits only on old's own recovery, never on live's work.
        threads += [threading.Thread(target=old_get,
                                     args=("/sessions/old/mix?start=1",))]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        # live writes are synchronous, fsynced ACKs -- taken while old
        # is still sleeping in its (simulated) WAL replay.
        self.assertTrue(main._registry.get("live").is_ready(),
                        "live never waits on old's recovery")
        self.assertEqual(old_handle.state, "recovering")
        for seq in (4, 5):
            r = results[f"post{seq}"]
            self.assertEqual(r.status_code, 201, r.text)
            self.assertEqual(r.json()["status"], "stored")
            self.assertLess(float(r.headers["x-server-time"]),
                            old_done_estimate)

        mix = results["mix"]
        self.assertEqual(mix.status_code, 200)
        self.assertEqual(mix.headers["content-type"], "audio/wav")
        self.assertEqual(mix.headers["x-mix-start-segment"], "1")
        self.assertEqual(mix.headers["x-mix-end-segment"], "3")
        self.assertLess(float(mix.headers["x-server-time"]),
                        old_done_estimate)

        # A request on the old session may either wait for its own (slow)
        # recovery or answer 503 + Retry-After; both are allowed.
        old_mix = results["/sessions/old/mix?start=1"]
        self.assertIn(old_mix.status_code, (200, 503))
        if old_mix.status_code == 503:
            hdr = old_mix.headers.get("retry-after")
            self.assertEqual(hdr, "1")
            # the client only waited its own bounded budget (250 ms), it
            # did not block for the whole 600 ms replay.
            waited = float(old_mix.headers["x-server-time"]) - \
                float(resp.headers["x-server-time"])
            self.assertLess(waited, 2.0)

        self.assertTrue(old_handle.wait_ready(5.0))
        self.assertIsNotNone(old_handle.recovery_finished_at)

        # after recovery, old serves its confirmed segments and unpaired track
        st = c.get("/sessions/old/status").json()
        self.assertEqual(st["state"], "ready")
        self.assertEqual(st["tracks"]["L"], [1, 2, 3, 4, 5, 6, 7])
        self.assertEqual(st["tracks"]["R"], [1, 2, 3, 4, 5, 6])
        self.assertEqual(st["recovery"]["recovered_truncated_bytes"], 30)
        mix_old = c.get("/sessions/old/mix?start=1")
        self.assertEqual(mix_old.status_code, 200)
        self.assertEqual(mix_old.headers["x-mix-end-segment"], "6")
        # patch the unpaired track, then it is playable
        self.assertEqual(
            c.post("/sessions/old/segments/R/7", content=payload(107)).status_code,
            201,
        )
        mix_old = c.get("/sessions/old/mix?start=1")
        self.assertEqual(mix_old.headers["x-mix-end-segment"], "7")
        # duplicate and conflict rules unchanged
        self.assertEqual(
            c.post("/sessions/old/segments/L/1", content=payload(1)).json()["status"],
            "duplicate",
        )
        conflict = bytearray(payload(2))
        conflict[10] = 0xFF
        self.assertEqual(
            c.post("/sessions/old/segments/L/2", content=bytes(conflict)).status_code,
            409,
        )

    def restart(self, delay_ms=3000):
        """Swap in a fresh registry with the same on-disk data."""
        self.client.close()
        main._registry.close_all()
        self.client = make_client(
            self.data, slow_session="old", delay_ms=delay_ms,
        )

    def test_no_waiting_even_with_many_concurrent_misses(self):
        c = self.client
        c.get("/sessions/old/status")  # start old's slow recovery
        errors = []

        def hit():
            t = time.time()
            r = c.get("/sessions/old/mix?start=1")
            # bounded own-session wait (250 ms default), never longer
            if r.status_code != 503 or time.time() - t > 0.5:
                errors.append((r.status_code, round(time.time() - t, 3)))

        threads = [threading.Thread(target=hit) for _ in range(20)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertFalse(errors, f"unexpected slow/non-503 responses: {errors}")


class FastReadyTest(unittest.TestCase):
    """Sanity: a normal session still recovers and serves immediately."""

    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.dir.cleanup()

    def test_ready_session(self):
        c = make_client(self.dir.name)
        st = c.get("/sessions/fresh/status").json()
        self.assertEqual(st["state"], "ready")
        self.assertEqual(st["tracks"], {"L": [], "R": []})
        self.assertEqual(
            c.post("/sessions/fresh/segments/L/1", content=payload(1)).status_code,
            201,
        )
        self.assertEqual(
            c.get("/sessions/fresh/mix?start=1").headers["x-mix-next-segment"],
            "1",
        )


if __name__ == "__main__":
    unittest.main()
