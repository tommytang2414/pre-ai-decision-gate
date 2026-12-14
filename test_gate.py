import json
import tempfile
import unittest
from pathlib import Path

from gate import Gate, replay


def sample(n, **fields):
    return dict({"id": f"s{n}", "stream": "demo", "observed": n,
                 "healthy": True, "latency_ms": 50}, **fields)


class GateTests(unittest.TestCase):
    def setUp(self):
        self.gate = Gate()
        self.addCleanup(self.gate.db.close)
        self.gate.check(sample(1), now=1)
        self.gate.ack("demo", "s1", now=1)

    def test_replay(self):
        lines = Path(__file__).with_name("example.jsonl").read_text("utf-8").splitlines()
        self.assertEqual(replay(map(json.loads, lines)), {"samples": 12, "reviews": 3, "quiet": 9})

    def test_interval_and_threshold_boundaries(self):
        self.assertEqual(self.gate.check(sample(2, latency_ms=999), now=2)["decision"], "quiet")
        alert = self.gate.check(sample(3, latency_ms=1000), now=3)
        self.assertEqual(alert["pending"][0]["reasons"], ["slow"])
        self.gate.ack("demo", "s3", now=3)
        self.assertEqual(self.gate.check(sample(86402), now=86402)["decision"], "quiet")
        due = self.gate.check(sample(86403), now=86403)
        self.assertEqual(due["pending"][0]["reasons"], ["periodic_review"])

    def test_late_ack_and_cross_stream_isolation(self):
        self.gate.check(sample(2, healthy=False), now=2)
        self.gate.check(sample(3, healthy=False), now=3)
        self.gate.check(sample(3, stream="other"), now=3)
        self.gate.ack("demo", "s2", now=4)
        result = self.gate.check(sample(4), now=4)
        self.assertEqual(result["pending"], [{"id": "s3", "reasons": ["unhealthy"]}])
        self.gate.ack("demo", "s3", now=4)
        self.assertEqual(len(self.gate.pending("other")), 1)
        self.assertEqual(self.gate.pending("demo"), [])

    def test_invalid_or_reused_input(self):
        for data in [None, {}, sample(2, latency_ms=True), sample(2, healthy=1),
                     sample(2, latency_ms=-1), sample(3), sample(1, latency_ms=10),
                     sample(0), sample(2, extra="unknown")]:
            with self.assertRaises(ValueError):
                self.gate.check(data, now=2)
        self.assertTrue(self.gate.check(sample(1), now=2)["duplicate"])
        with self.assertRaises(ValueError):
            self.gate.ack("demo", "missing", now=2)

    def test_expired_retry_cannot_confirm_health(self):
        with self.assertRaises(ValueError):
            self.gate.check(sample(1), now=302)

    def test_stale(self):
        result = self.gate.check(sample(2), now=303)
        self.assertIn("stale", result["pending"][0]["reasons"])

    def test_pending_survives_restart(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "events.sqlite"
            gate = Gate(path)
            gate.check(sample(1), now=1)
            gate.db.close()
            reopened = Gate(path)
            try:
                self.assertEqual(reopened.check(sample(2), now=2)["decision"], "review")
            finally:
                reopened.db.close()


if __name__ == "__main__":
    unittest.main()
