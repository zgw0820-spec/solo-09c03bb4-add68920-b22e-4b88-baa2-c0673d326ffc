"""Tests for the two-section (headers + Content-Digest trailers) engine."""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.tail_engine import (  # noqa: E402
    DIGEST_MISMATCH,
    DIGEST_MISSING,
    DIGEST_OK,
    DIGEST_PENDING,
    HEADER,
    TRAILER,
    TailSession,
)
from app.tail_samples import (  # noqa: E402
    BODY_SHA256_B64URL,
    CONTENT_DIGEST_VALUE,
    TAIL_SAMPLES,
)


def stream(snap, sample_id):
    return next(s for s in snap["streams"] if s["sample_id"] == sample_id)


class SampleDefinitionTest(unittest.TestCase):
    def test_digest_matches_body(self):
        download = next(s for s in TAIL_SAMPLES if s.has_body)
        self.assertEqual(len(download.body_chunks), 4)
        self.assertEqual(download.body_size, 2048)
        trailer = dict(download.trailer_fields)
        self.assertIn("content-digest", trailer)
        self.assertEqual(trailer["content-digest"], CONTENT_DIGEST_VALUE)
        self.assertIn(BODY_SHA256_B64URL, trailer["content-digest"])

    def test_every_download_has_two_sections(self):
        downloads = [s for s in TAIL_SAMPLES if s.kind == "download"]
        self.assertEqual([s.id for s in downloads], ["T1", "T2", "T3"])
        for s in downloads:
            self.assertTrue(s.header_fields)
            self.assertTrue(s.trailer_fields)
        manifest = next(s for s in TAIL_SAMPLES if s.kind == "manifest")
        self.assertEqual(manifest.trailer_fields, ())


class EncoderHoldScriptTest(unittest.TestCase):
    def setUp(self):
        self.s = TailSession(cap=2, hold_encoder=True, hold_feedback=False)
        self.s.run_until_idle()
        self.mid = self.s.snapshot()

    def test_body_completes_while_header_blocked(self):
        t2 = stream(self.mid, "T2")
        self.assertEqual(t2["header"]["phase"], "blocked")
        # Body delivery is independent of header decoding.
        self.assertEqual(t2["body"]["status"], "complete")
        self.assertEqual(t2["body"]["delivered_chunks"], 4)
        # Trailer cannot be handed to the decoder before the header resumes.
        self.assertEqual(t2["trailer"]["phase"], "pending")
        # Manifest decodes normally while downloads are blocked.
        self.assertEqual(stream(self.mid, "M2")["header"]["phase"], "verified")
        # No digest verdict before the trailer section decodes.
        self.assertEqual(t2["digest_status"], DIGEST_PENDING)

    def test_release_resumes_both_sections_with_per_section_acks(self):
        snap = self.s.set_gate("encoder", False)
        self.s.run_until_idle()
        snap = self.s.snapshot()
        self.assertEqual(snap["status"], "done")
        self.assertTrue(snap["all_digest_ok"])
        t2 = stream(snap, "T2")
        # Both sections of T2 really used the dynamic table at cap=2.
        self.assertTrue(t2["header"]["uses_dynamic"])
        self.assertTrue(t2["trailer"]["uses_dynamic"])
        # Each section got its own Section Ack, header before trailer.
        ledger = [(a["sid"], a["kind"]) for a in snap["ack_ledger"]]
        self.assertIn((3, HEADER), ledger)
        self.assertIn((3, TRAILER), ledger)
        self.assertLess(ledger.index((3, HEADER)), ledger.index((3, TRAILER)))
        self.assertTrue(t2["header"]["acked"])
        self.assertTrue(t2["trailer"]["acked"])
        for s in snap["streams"]:
            if s["kind"] == "download":
                self.assertEqual(s["digest_status"], DIGEST_OK)

    def test_two_stage_blocking_events(self):
        # Mid-state: the header section is blocked on missing encoder bytes.
        messages = [e["message"] for e in self.mid["events"]]
        self.assertTrue(any("StreamBlocked" in m for m in messages))
        # After release, the trailer block waits for the stream's single
        # pending slot and then blocks on its own table updates (two stages).
        self.s.set_gate("encoder", False)
        self.s.run_until_idle()
        messages = [e["message"] for e in self.s.snapshot()["events"]]
        self.assertTrue(any("每流同时只保留一个待解块" in m for m in messages))
        # Two Section Acks for the same stream prove two independent sections.
        ledger = [(a["sid"], a["kind"]) for a in self.s.snapshot()["ack_ledger"]]
        self.assertEqual(ledger.count((3, HEADER)), 1)
        self.assertEqual(ledger.count((3, TRAILER)), 1)


class OneSlotPerStreamTest(unittest.TestCase):
    def test_two_sections_share_one_slot(self):
        s = TailSession(cap=1, hold_encoder=True, hold_feedback=False)
        for _ in range(24):
            s.step()
            self.assertLessEqual(s.slot_usage, 1)
        self.assertLessEqual(s.max_slot_usage, 1)
        s.set_gate("encoder", False)
        s.run_until_idle()
        self.assertTrue(s.all_digest_ok())
        # The single sid-3 slot was held across both sections but never doubled.
        sids = {a["sid"] for a in s.snapshot()["ack_ledger"]}
        self.assertIn(3, sids)

    def test_cap_two_slot_peak_is_distinct_streams(self):
        # At cap=2 the T2 header and its outstanding trailer already account for
        # the connection's two risk streams inside ls-qpack, so T3's blocks come
        # out self-contained: only stream 3 ever rents a slot, never twice.
        s = TailSession(cap=2, hold_encoder=True, hold_feedback=False)
        s.run_until_idle()
        snap = s.snapshot()
        self.assertEqual(snap["slot_usage"], 1)
        self.assertEqual(snap["slot_streams"], [3])
        self.assertEqual(
            {(o["sid"], o["kind"]) for o in snap["outstanding"]},
            {(3, HEADER), (3, TRAILER)},
        )

    def test_cap_three_two_distinct_streams_each_one_slot(self):
        # With more headroom, ls-qpack makes both T2 and T3 header sections
        # dynamic; the controller counts two distinct stream slots.
        s = TailSession(cap=3, hold_encoder=True, hold_feedback=False)
        s.run_until_idle()
        snap = s.snapshot()
        self.assertEqual(sorted(snap["slot_streams"]), [3, 5])
        self.assertEqual(snap["slot_usage"], 2)
        blocked = [st["sample_id"] for st in snap["streams"] if st["header"]["phase"] == "blocked"]
        self.assertEqual(blocked, ["T2", "T3"])
        s.set_gate("encoder", False)
        s.run_until_idle()
        self.assertTrue(s.all_digest_ok())

    def test_header_ack_does_not_free_slot_before_trailer_ack(self):
        s = TailSession(cap=2, hold_encoder=False, hold_feedback=True)
        s.run_until_idle()
        snap = s.snapshot()
        # Both acks of stream 3 are detained; the stream still holds one slot.
        self.assertIn(3, snap["slot_streams"])
        s.set_gate("feedback", False)
        snap = s.snapshot()
        self.assertNotIn(3, snap["slot_streams"])
        kinds = [a["kind"] for a in snap["ack_ledger"] if a["sid"] == 3]
        self.assertEqual(kinds, [HEADER, TRAILER])


class FeedbackHoldScriptTest(unittest.TestCase):
    def test_feedback_gate_does_not_block_trailer_decode(self):
        s = TailSession(cap=2, hold_encoder=False, hold_feedback=True)
        s.run_until_idle()
        snap = s.snapshot()
        t2 = stream(snap, "T2")
        # Trailer decoded and digest verified even while feedback is detained.
        self.assertEqual(t2["trailer"]["phase"], "verified")
        self.assertFalse(t2["trailer"]["acked"])
        self.assertEqual(t2["digest_status"], DIGEST_OK)
        self.assertGreaterEqual(snap["gates"]["feedback"]["queue_bytes"], 2)
        s.set_gate("feedback", False)
        s.run_until_idle()
        self.assertTrue(s.all_digest_ok())
        self.assertEqual(s.snapshot()["status"], "done")


class CapZeroTest(unittest.TestCase):
    def test_literal_fallback_never_blocks(self):
        s = TailSession(cap=0, hold_encoder=True, hold_feedback=False)
        snap = s.run_until_idle()
        self.assertEqual(snap["status"], "done")
        self.assertEqual(snap["max_slot_usage"], 0)
        self.assertEqual(snap["ack_ledger"], [])
        for st in snap["streams"]:
            self.assertFalse(st["header"]["uses_dynamic"])
            if st["trailer"]:
                self.assertFalse(st["trailer"]["uses_dynamic"])
        self.assertTrue(s.all_digest_ok())


class TamperTest(unittest.TestCase):
    def test_body_corruption_is_mismatch_not_silent_ok(self):
        s = TailSession(cap=2, hold_encoder=False, hold_feedback=False, tamper="body")
        snap = s.run_until_idle()
        self.assertEqual(snap["status"], "done")
        self.assertFalse(snap["all_digest_ok"])
        for sid in ("T1", "T2", "T3"):
            self.assertEqual(stream(snap, sid)["digest_status"], DIGEST_MISMATCH)

    def test_digest_tamper_is_mismatch(self):
        s = TailSession(cap=2, hold_encoder=False, hold_feedback=False, tamper="digest")
        snap = s.run_until_idle()
        self.assertFalse(snap["all_digest_ok"])
        for sid in ("T1", "T2", "T3"):
            self.assertEqual(stream(snap, sid)["digest_status"], DIGEST_MISMATCH)
            # The codec itself round-tripped faithfully; only the digest check fails.
            self.assertTrue(stream(snap, sid)["trailer"]["verified"])

    def test_missing_trailer_stays_pending(self):
        s = TailSession(cap=2, hold_encoder=False, hold_feedback=False, tamper="missing_trailer")
        snap = s.run_until_idle()
        for sid in ("T1", "T2", "T3"):
            st = stream(snap, sid)
            self.assertEqual(st["body"]["status"], "complete")
            self.assertEqual(st["digest_status"], DIGEST_MISSING)
        self.assertFalse(snap["all_digest_ok"])


class GateInvariantTest(unittest.TestCase):
    def test_slot_never_exceeds_cap_under_toggles(self):
        s = TailSession(cap=2, hold_encoder=True, hold_feedback=True)
        for _ in range(4):
            s.step()
            self.assertLessEqual(s.slot_usage, 2)
        s.set_gate("feedback", False)
        for _ in range(4):
            s.step()
            self.assertLessEqual(s.slot_usage, 2)
        s.set_gate("encoder", False)
        s.run_until_idle()
        self.assertTrue(s.all_digest_ok())


if __name__ == "__main__":
    unittest.main()
