"""Runtime acceptance-boundary semantics: pinned policy versions, replay receipts, chunking determinism."""

import json
import tempfile
import unittest
from pathlib import Path

from flight_dispatch_stream.equivalence_lab import EquivalenceLab, build_sample_frame_dict
from flight_dispatch_stream.dispatch_store import DispatchStoreError, StoreErrorCode
from flight_dispatch_stream.runtime import FlightDispatchRuntime


def _frame_bytes(index: int, flight_no: str, policy_version: int, **kw) -> bytes:
    frame = build_sample_frame_dict(index, flight_no=flight_no, policy_version=policy_version, **kw)
    return (json.dumps(frame, ensure_ascii=False) + "\n").encode("utf-8")


class TestRuntimeAcceptanceBoundary(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="fds_boundary_")
        self.runtime = FlightDispatchRuntime(data_dir=Path(self._tmp.name))

    def tearDown(self) -> None:
        self.runtime.close()
        self._tmp.cleanup()

    def test_in_flight_release_keeps_old_rules_after_publish(self) -> None:
        rel = self.runtime.create_release("REL-OLD", "CA1831", "A320NEO")
        self.assertEqual(rel.bound_policy_version, 1)
        # v2 raises final reserve / margin / runway requirements.
        self.runtime.publish_fuel_policy(
            "A320NEO", 0.05, 1200.0, 350.0, 19500.0, 3000, updated_by="desk"
        )
        still_old = self.runtime.store.get_release("REL-OLD")
        self.assertEqual(still_old.bound_policy_version, 1)

        # A frame that would fail v2 (final_reserve=1150 < 1200) still passes under pinned v1.
        result = self.runtime.ingest_chunk("REL-OLD", _frame_bytes(1, "CA1831", 1), is_eof=True)
        self.assertEqual(len(result.committed), 1)
        self.assertEqual(result.committed[0].policy_version, 1)
        self.assertEqual(result.bound_policy_version, 1)

    def test_new_release_is_immediately_blocked_under_stricter_policy(self) -> None:
        self.runtime.publish_fuel_policy(
            "A320NEO", 0.05, 1200.0, 350.0, 19500.0, 3000, updated_by="desk"
        )
        rel = self.runtime.create_release("REL-NEW", "CA2208", "A320NEO")
        self.assertEqual(rel.bound_policy_version, 2)

        bad = self.runtime.ingest_chunk("REL-NEW", _frame_bytes(1, "CA2208", 2))
        self.assertEqual(len(bad.committed), 0)
        self.assertEqual(bad.quarantined[0].code.value, "INSUFFICIENT_FUEL_MARGIN")

        good_frame = build_sample_frame_dict(
            2,
            flight_no="CA2208",
            policy_version=2,
            block_fuel_kg=8850.0,
            alternate_icao="ZSPD",
            alternate_name="上海浦东国际机场备降场",
        )
        good_frame["leg_amendment"]["final_reserve_kg"] = 1260.0
        good = self.runtime.ingest_chunk(
            "REL-NEW",
            (json.dumps(good_frame, ensure_ascii=False) + "\n").encode("utf-8"),
            is_eof=True,
        )
        self.assertEqual(len(good.committed), 1)

    def test_replay_after_upgrade_returns_original_receipt_without_new_record(self) -> None:
        rel = self.runtime.create_release("REL-REPLAY", "CA1831", "A320NEO")
        raw = _frame_bytes(7, "CA1831", 1)
        first = self.runtime.ingest_chunk("REL-REPLAY", raw)
        self.assertEqual(len(first.committed), 1)
        original = first.committed[0]
        revisions_before = self.runtime.store.get_release("REL-REPLAY").revision
        amendments_before = len(self.runtime.store.list_amendments("REL-REPLAY"))

        self.runtime.publish_fuel_policy(
            "A320NEO", 0.05, 1200.0, 350.0, 19500.0, 3000, updated_by="desk"
        )
        # Same entry point, same payload retried: original receipt, no new dispatch record.
        replay = self.runtime.ingest_chunk("REL-REPLAY", raw, is_eof=True)
        self.assertEqual(len(replay.committed), 1)
        hit = replay.committed[0]
        self.assertTrue(hit.idempotent_hit)
        self.assertEqual(hit.release_revision, original.release_revision)
        self.assertEqual(hit.policy_version, original.policy_version)
        self.assertEqual(hit.payload_hash, original.payload_hash)
        self.assertEqual(self.runtime.store.get_release("REL-REPLAY").revision, revisions_before)
        self.assertEqual(len(self.runtime.store.list_amendments("REL-REPLAY")), amendments_before)
        self.assertEqual(rel.bound_policy_version, 1)

    def test_every_commit_is_traceable_to_its_policy_version(self) -> None:
        old_rel = self.runtime.create_release("REL-TRACE-1", "CA1831", "A320NEO")
        self.runtime.ingest_chunk("REL-TRACE-1", _frame_bytes(1, "CA1831", 1))
        self.runtime.publish_fuel_policy(
            "A320NEO", 0.05, 1200.0, 350.0, 19500.0, 3000, updated_by="desk"
        )
        new_rel = self.runtime.create_release("REL-TRACE-2", "CA2208", "A320NEO")
        good = build_sample_frame_dict(
            1, flight_no="CA2208", policy_version=2, block_fuel_kg=8850.0,
            alternate_icao="ZSPD", alternate_name="上海浦东备降",
        )
        good["leg_amendment"]["final_reserve_kg"] = 1260.0
        self.runtime.ingest_chunk(
            "REL-TRACE-2", (json.dumps(good, ensure_ascii=False) + "\n").encode("utf-8")
        )

        report_old = self.runtime.get_release_report("REL-TRACE-1")
        report_new = self.runtime.get_release_report("REL-TRACE-2")
        self.assertEqual(report_old["release"]["bound_policy_version"], 1)
        self.assertEqual(report_old["amendments"][0]["policy_version"], 1)
        self.assertEqual(report_old["policy"]["policy_version"], 1)
        self.assertEqual(report_new["release"]["bound_policy_version"], 2)
        self.assertEqual(report_new["amendments"][0]["policy_version"], 2)
        self.assertEqual(report_new["policy"]["min_final_reserve_kg"], 1200.0)
        # Stored policy rows resolve both versions independently.
        self.assertEqual(self.runtime.store.get_fuel_policy("A320NEO", 1).min_final_reserve_kg, 1100.0)
        self.assertEqual(self.runtime.store.get_fuel_policy("A320NEO", 2).min_final_reserve_kg, 1200.0)

    def test_explicit_upgrade_then_stale_frame_quarantined(self) -> None:
        self.runtime.create_release("REL-UPG", "CA1831", "A320NEO")
        _, upgraded = self.runtime.publish_fuel_policy(
            "A320NEO", 0.05, 1200.0, 350.0, 19500.0, 3000,
            updated_by="desk", upgrade_active_releases=True,
        )
        self.assertIn("REL-UPG", upgraded)
        result = self.runtime.ingest_chunk("REL-UPG", _frame_bytes(1, "CA1831", 1), is_eof=True)
        self.assertEqual(len(result.committed), 0)
        self.assertEqual(result.quarantined[0].code.value, "STALE_POLICY_VERSION")

    def test_rollback_keeps_same_batch_ingesting(self) -> None:
        self.runtime.create_release("REL-RB-A", "CA1831", "A320NEO")
        self.runtime.create_release("REL-RB-B", "CA1832", "A320NEO")

        def hook(rel_id: str) -> None:
            raise RuntimeError(f"inject failure at {rel_id}")

        with self.assertRaises(DispatchStoreError) as ctx:
            self.runtime.publish_fuel_policy(
                "A320NEO", 0.05, 1200.0, 350.0, 19500.0, 3000,
                updated_by="desk", upgrade_active_releases=True, failure_hook=hook,
            )
        self.assertEqual(ctx.exception.error_code, StoreErrorCode.POLICY_PUBLISH_ROLLED_BACK)
        for rid in ("REL-RB-A", "REL-RB-B"):
            self.assertEqual(self.runtime.store.get_release(rid).bound_policy_version, 1)
        # Same batch of flights keeps accepting messages on the original entry point.
        res_a = self.runtime.ingest_chunk("REL-RB-A", _frame_bytes(1, "CA1831", 1), is_eof=True)
        res_b = self.runtime.ingest_chunk("REL-RB-B", _frame_bytes(1, "CA1832", 1), is_eof=True)
        self.assertEqual(len(res_a.committed), 1)
        self.assertEqual(len(res_b.committed), 1)


class TestChunkBoundaryDeterminism(unittest.TestCase):
    """Verdicts must be identical for every byte cut — including cuts inside a Chinese character."""

    def _stream(self) -> bytes:
        frames = [
            build_sample_frame_dict(1, flight_no="CA1831", policy_version=1),
            build_sample_frame_dict(
                2, flight_no="CA1831", policy_version=1, block_fuel_kg=6400.0,
                alternate_name="杭州萧山国际机场备降场",
            ),
            build_sample_frame_dict(
                3, flight_no="CA1831", policy_version=1,
                alternate_icao="ZSPD", alternate_name="上海浦东国际机场备降场",
            ),
        ]
        return b"\xef\xbb\xbf" + b"".join(
            (json.dumps(f, ensure_ascii=False) + "\n").encode("utf-8") for f in frames
        )

    def test_every_byte_cut_including_inside_han_yields_same_verdict(self) -> None:
        stream = self._stream()
        lab = EquivalenceLab()
        whole = lab.run_pipeline(stream, [len(stream)], "whole")
        cuts_inside_multibyte = 0
        for cut in range(1, len(stream)):
            # A cut whose left or right edge lands inside a 3/4-byte UTF-8 sequence.
            if stream[cut] & 0xC0 == 0x80 or (cut >= 1 and stream[cut - 1] & 0xC0 == 0x80):
                cuts_inside_multibyte += 1
            trace = lab.run_pipeline(stream, [cut, len(stream) - cut], f"cut_{cut}")
            self.assertEqual(trace.approved, whole.approved, f"approved mismatch at cut {cut}")
            self.assertEqual(trace.rejected, whole.rejected, f"rejected mismatch at cut {cut}")
            self.assertEqual(trace.final_byte_offset, whole.final_byte_offset)
            self.assertEqual(trace.final_codepoint_offset, whole.final_codepoint_offset)
        self.assertGreater(cuts_inside_multibyte, 10)

    def test_runtime_half_han_split_half_around_policy_publish(self) -> None:
        with tempfile.TemporaryDirectory(prefix="fds_han_") as tmp:
            rt = FlightDispatchRuntime(data_dir=Path(tmp))
            try:
                rt.create_release("REL-HAN", "CA1831", "A320NEO")
                raw = _frame_bytes(
                    1, "CA1831", 1, alternate_name="杭州萧山国际机场备降场"
                )
                han_pos = raw.index("杭".encode("utf-8"))
                # Split exactly one byte into the 3-byte Han character.
                r1 = rt.ingest_chunk("REL-HAN", raw[: han_pos + 1])
                self.assertTrue(r1.buffered_partial_frame)
                rt.publish_fuel_policy(
                    "A320NEO", 0.05, 1200.0, 350.0, 19500.0, 3000, updated_by="desk"
                )
                r2 = rt.ingest_chunk("REL-HAN", raw[han_pos + 1 :], is_eof=True)
                # Frame was accepted before the publish and is pinned to v1, so it still commits.
                self.assertEqual(len(r2.committed), 1)
                self.assertEqual(r2.committed[0].policy_version, 1)
                self.assertEqual(
                    rt.get_release_report("REL-HAN")["amendments"][0]["payload"]["alternate"]["name"],
                    "杭州萧山国际机场备降场",
                )
            finally:
                rt.close()


if __name__ == "__main__":
    unittest.main()
