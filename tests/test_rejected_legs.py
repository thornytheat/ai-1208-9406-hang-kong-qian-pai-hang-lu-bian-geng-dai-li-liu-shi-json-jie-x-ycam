from pathlib import Path
import tempfile
import unittest

from flight_dispatch_stream.dispatch_store import DispatchStore
from flight_dispatch_stream.rejected_legs import (
    QuarantinePolicy,
    RejectedLegQuarantine,
    RejectionCode,
    ResyncAction,
)


class TestRejectedLegs(unittest.TestCase):
    def test_lexical_errors_request_newline_resync_while_domain_errors_keep_stream(self) -> None:
        q = RejectedLegQuarantine()
        e_lex = q.quarantine("REL-Q1", RejectionCode.MALFORMED_JSON, "bad token", 10, 22, raw_excerpt="{bad}")
        e_fuel = q.quarantine(
            "REL-Q1",
            RejectionCode.INSUFFICIENT_FUEL_MARGIN,
            "margin below 250kg",
            23,
            120,
            policy_version=1,
            expected_policy_version=1,
            amendment_id="AMD-LOW",
        )
        self.assertEqual(e_lex.resync_action, ResyncAction.ADVANCE_TO_NEWLINE)
        self.assertEqual(e_fuel.resync_action, ResyncAction.DROP_FRAME_KEEP_STREAM)

    def test_consecutive_malformed_circuit_breaker_halts_release_and_valid_resets(self) -> None:
        q = RejectedLegQuarantine(QuarantinePolicy(max_consecutive_malformed=3))
        q.quarantine("REL-Q2", RejectionCode.MALFORMED_JSON, "err1", 0, 5)
        q.quarantine("REL-Q2", RejectionCode.INVALID_UTF8, "err2", 6, 8)
        self.assertFalse(q.is_release_halted("REL-Q2"))
        q.record_valid_frame("REL-Q2")
        self.assertEqual(q.summarize("REL-Q2").consecutive_malformed, 0)

        for idx in range(3):
            entry = q.quarantine("REL-Q2", RejectionCode.MALFORMED_JSON, f"burst-{idx}", idx * 10, idx * 10 + 5)
        self.assertEqual(entry.resync_action, ResyncAction.HALT_RELEASE)
        self.assertTrue(q.is_release_halted("REL-Q2"))

    def test_bounded_retention_preserves_counts_without_unbounded_memory(self) -> None:
        q = RejectedLegQuarantine(QuarantinePolicy(max_entries_per_release=4, max_excerpt_chars=24))
        for i in range(10):
            q.quarantine("REL-Q3", RejectionCode.STALE_POLICY_VERSION, f"stale-{i}", i, i + 1, raw_excerpt="X" * 60)
        summary = q.summarize("REL-Q3")
        self.assertEqual(summary.total_rejected, 10)
        self.assertEqual(summary.retained_entries, 4)
        self.assertEqual(summary.counts_by_code["STALE_POLICY_VERSION"], 10)
        entries = q.get_entries("REL-Q3")
        self.assertTrue(entries[-1].raw_excerpt.endswith("..."))
        self.assertLessEqual(len(entries[-1].raw_excerpt), 27)

    def test_persists_quarantine_entries_to_dispatch_store(self) -> None:
        with tempfile.TemporaryDirectory(prefix="fds_q_") as tmp:
            store = DispatchStore(Path(tmp) / "q.db")
            try:
                q = RejectedLegQuarantine(store=store)
                entry = q.quarantine(
                    release_id="REL-PERSIST",
                    code=RejectionCode.TRUNCATED_EOF,
                    reason="unclosed frame at eof",
                    start_byte_offset=42,
                    end_byte_offset=99,
                    policy_version=2,
                    raw_excerpt='{"amendment_id":"PARTIAL',
                )
                self.assertIsNotNone(entry.persisted_id)
                rows = store.list_quarantined("REL-PERSIST")
                self.assertEqual(len(rows), 1)
                self.assertEqual(rows[0].error_code, "TRUNCATED_EOF")
                self.assertEqual(rows[0].start_byte_offset, 42)
            finally:
                store.close()

    def test_release_aborted_code_immediately_halts_release(self) -> None:
        q = RejectedLegQuarantine()
        entry = q.quarantine("REL-ABORT", RejectionCode.RELEASE_ABORTED, "aborted by dispatcher", 0, 10)
        self.assertEqual(entry.resync_action, ResyncAction.HALT_RELEASE)
        self.assertTrue(q.is_release_halted("REL-ABORT"))
        self.assertEqual(q.summarize("REL-ABORT").halt_reason, "aborted by dispatcher")

    def test_resync_counter_and_summarize_all(self) -> None:
        q = RejectedLegQuarantine()
        self.assertEqual(q.record_resync("REL-R1", 55), 1)
        self.assertEqual(q.record_resync("REL-R1", 120), 2)
        q.quarantine("REL-R2", RejectionCode.INVALID_WAYPOINT_OR_ICAO, "bad icao", 0, 30)
        all_sum = q.summarize_all()
        self.assertEqual(set(all_sum.keys()), {"REL-R1", "REL-R2"})
        self.assertEqual(all_sum["REL-R1"].resync_events, 2)
        self.assertEqual(all_sum["REL-R2"].total_rejected, 1)


if __name__ == "__main__":
    unittest.main()
