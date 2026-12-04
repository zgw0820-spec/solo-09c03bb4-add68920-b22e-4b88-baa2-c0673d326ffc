"""HTTP-level tests for the tail-digest drill API and the /tail page."""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from fastapi.testclient import TestClient  # noqa: E402

from app.main import app  # noqa: E402


class TailApiTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.client = TestClient(app)

    def test_samples_endpoint(self):
        r = self.client.get("/api/tail/samples")
        self.assertEqual(r.status_code, 200)
        data = r.json()
        self.assertEqual([s["id"] for s in data["samples"]], ["T1", "T2", "T3", "M2"])
        self.assertEqual(data["body"]["size"], 2048)
        self.assertIn("sha-256=:", data["body"]["content_digest"])

    def test_page_and_assets(self):
        r = self.client.get("/tail")
        self.assertEqual(r.status_code, 200)
        self.assertIn("Content-Digest", r.text)
        r = self.client.get("/static/tail.js")
        self.assertEqual(r.status_code, 200)
        self.assertIn("guidedDemo", r.text)
        r = self.client.get("/static/tail.css")
        self.assertEqual(r.status_code, 200)
        # The original drill page is untouched and still links to the new one.
        r = self.client.get("/")
        self.assertEqual(r.status_code, 200)
        self.assertIn("/tail", r.text)

    def test_encoder_hold_flow_over_http(self):
        r = self.client.post("/api/tail/sessions", json={"cap": 2, "hold_encoder": True})
        self.assertEqual(r.status_code, 200, r.text)
        sid = r.json()["id"]
        r = self.client.post(f"/api/tail/sessions/{sid}/run")
        self.assertEqual(r.status_code, 200, r.text)
        mid = r.json()
        self.assertEqual(mid["status"], "settled")
        t2 = next(s for s in mid["streams"] if s["sample_id"] == "T2")
        self.assertEqual(t2["header"]["phase"], "blocked")
        self.assertEqual(t2["body"]["status"], "complete")
        self.assertEqual(t2["digest_status"], "pending")
        # Manifest still decodes.
        m2 = next(s for s in mid["streams"] if s["sample_id"] == "M2")
        self.assertEqual(m2["header"]["phase"], "verified")

        r = self.client.post(f"/api/tail/sessions/{sid}/gate",
                             json={"channel": "encoder", "held": False})
        self.assertEqual(r.status_code, 200, r.text)
        r = self.client.post(f"/api/tail/sessions/{sid}/run")
        final = r.json()
        self.assertEqual(final["status"], "done")
        self.assertTrue(final["all_digest_ok"])
        ledger = [(a["sid"], a["kind"]) for a in final["ack_ledger"]]
        self.assertEqual(ledger.count((3, "header")), 1)
        self.assertEqual(ledger.count((3, "trailer")), 1)

    def test_feedback_hold_flow(self):
        r = self.client.post("/api/tail/sessions",
                             json={"cap": 2, "hold_encoder": False, "hold_feedback": True})
        sid = r.json()["id"]
        mid = self.client.post(f"/api/tail/sessions/{sid}/run").json()
        t2 = next(s for s in mid["streams"] if s["sample_id"] == "T2")
        # Trailer decoded despite detained feedback.
        self.assertEqual(t2["trailer"]["phase"], "verified")
        self.assertGreaterEqual(mid["gates"]["feedback"]["queue_bytes"], 2)
        self.client.post(f"/api/tail/sessions/{sid}/gate",
                         json={"channel": "feedback", "held": False})
        final = self.client.post(f"/api/tail/sessions/{sid}/run").json()
        self.assertTrue(final["all_digest_ok"])

    def test_tamper_modes(self):
        for tamper, verdict in (("body", "mismatch"), ("digest", "mismatch"),
                                ("missing_trailer", "missing_trailer")):
            r = self.client.post("/api/tail/sessions",
                                 json={"cap": 2, "hold_encoder": False, "tamper": tamper})
            sid = r.json()["id"]
            snap = self.client.post(f"/api/tail/sessions/{sid}/run").json()
            self.assertEqual(snap["status"], "done")
            self.assertFalse(snap["all_digest_ok"])
            self.assertEqual(snap["digest_summary"]["T2"], verdict)

    def test_unknown_session_and_bad_tamper(self):
        self.assertEqual(self.client.get("/api/tail/sessions/nope").status_code, 404)
        r = self.client.post("/api/tail/sessions", json={"tamper": "nope"})
        self.assertEqual(r.status_code, 422)


if __name__ == "__main__":
    unittest.main()
