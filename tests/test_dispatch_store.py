from pathlib import Path
import tempfile
import unittest

from flight_dispatch_stream.dispatch_store import (
    DispatchStore,
    DispatchStoreError,
    ReleaseStatus,
    StoreErrorCode,
)


class TestDispatchStore(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="fds_store_")
        self.store = DispatchStore(Path(self._tmp.name) / "dispatch.db")
        self.p1 = self.store.publish_fuel_policy(
            aircraft_type="A320NEO",
            min_contingency_ratio=0.05,
            min_final_reserve_kg=1100.0,
            min_extra_margin_kg=250.0,
            max_block_fuel_kg=19500.0,
            min_runway_length_m=2800,
            updated_by="init",
        )

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_wal_mode_enabled_and_monotonic_policy_versions(self) -> None:
        self.assertEqual(self.store.journal_mode(), "wal")
        self.assertEqual(self.p1.policy_version, 1)
        p2 = self.store.publish_fuel_policy(
            aircraft_type="A320NEO",
            min_contingency_ratio=0.05,
            min_final_reserve_kg=1200.0,
            min_extra_margin_kg=350.0,
            max_block_fuel_kg=19500.0,
            min_runway_length_m=3000,
            updated_by="weather_ops",
        )
        self.assertEqual(p2.policy_version, 2)
        self.assertEqual(self.store.get_fuel_policy("A320NEO").policy_version, 2)
        self.assertEqual(self.store.get_fuel_policy("A320NEO", 1).min_extra_margin_kg, 250.0)

    def test_optimistic_lock_detects_stale_revision_on_commit_and_upgrade(self) -> None:
        rel = self.store.create_release("REL-LOCK", "CA1831", "A320NEO", "D1")
        self.assertEqual(rel.revision, 1)
        rec = self.store.commit_amendment(
            release_id="REL-LOCK",
            amendment_id="AMD-1",
            policy_version=1,
            margin_kg=400.0,
            origin="ZBAA",
            destination="ZSSS",
            alternate_icao="ZSHC",
            waypoint_count=3,
            payload={"amendment_id": "AMD-1", "fuel": 8400},
            expected_revision=1,
        )
        self.assertEqual(rec.release_revision, 2)

        with self.assertRaises(DispatchStoreError) as ctx:
            self.store.commit_amendment(
                release_id="REL-LOCK",
                amendment_id="AMD-2",
                policy_version=1,
                margin_kg=420.0,
                origin="ZBAA",
                destination="ZSSS",
                alternate_icao="ZSPD",
                waypoint_count=3,
                payload={"amendment_id": "AMD-2", "fuel": 8500},
                expected_revision=1,
            )
        self.assertEqual(ctx.exception.error_code, StoreErrorCode.REVISION_CONFLICT)

    def test_idempotent_replay_returns_hit_and_different_hash_raises_conflict(self) -> None:
        self.store.create_release("REL-IDEM", "CA1831", "A320NEO", "D1")
        payload = {"amendment_id": "AMD-IDEM", "block_fuel_kg": 8400.0}
        first = self.store.commit_amendment(
            release_id="REL-IDEM",
            amendment_id="AMD-IDEM",
            policy_version=1,
            margin_kg=410.0,
            origin="ZBAA",
            destination="ZSSS",
            alternate_icao="ZSHC",
            waypoint_count=3,
            payload=payload,
            expected_revision=1,
        )
        self.assertFalse(first.idempotent_hit)

        replay = self.store.commit_amendment(
            release_id="REL-IDEM",
            amendment_id="AMD-IDEM",
            policy_version=1,
            margin_kg=410.0,
            origin="ZBAA",
            destination="ZSSS",
            alternate_icao="ZSHC",
            waypoint_count=3,
            payload=payload,
            expected_revision=999,
        )
        self.assertTrue(replay.idempotent_hit)
        self.assertEqual(replay.release_revision, first.release_revision)

        with self.assertRaises(DispatchStoreError) as ctx:
            self.store.commit_amendment(
                release_id="REL-IDEM",
                amendment_id="AMD-IDEM",
                policy_version=1,
                margin_kg=410.0,
                origin="ZBAA",
                destination="ZSSS",
                alternate_icao="ZSHC",
                waypoint_count=3,
                payload={"amendment_id": "AMD-IDEM", "block_fuel_kg": 8999.0},
            )
        self.assertEqual(ctx.exception.error_code, StoreErrorCode.IDEMPOTENT_CONFLICT)

    def test_upgrade_policy_rejects_stale_version_amendments(self) -> None:
        rel = self.store.create_release("REL-VER", "CA1831", "A320NEO", "D1")
        p2 = self.store.publish_fuel_policy("A320NEO", 0.05, 1200.0, 350.0, 19500.0, 3000)
        upgraded = self.store.upgrade_release_policy("REL-VER", p2.policy_version, expected_revision=rel.revision)
        self.assertEqual(upgraded.bound_policy_version, 2)
        self.assertEqual(upgraded.revision, 2)

        with self.assertRaises(DispatchStoreError) as ctx:
            self.store.commit_amendment(
                release_id="REL-VER",
                amendment_id="AMD-STALE",
                policy_version=1,
                margin_kg=500.0,
                origin="ZBAA",
                destination="ZSSS",
                alternate_icao="ZSHC",
                waypoint_count=2,
                payload={"amendment_id": "AMD-STALE"},
                expected_revision=2,
            )
        self.assertEqual(ctx.exception.error_code, StoreErrorCode.STALE_POLICY_VERSION)

    def test_abort_release_rolls_back_amendments_and_writes_audit_log(self) -> None:
        self.store.create_release("REL-ABORT", "CA1831", "A320NEO", "D1")
        self.store.commit_amendment(
            release_id="REL-ABORT",
            amendment_id="AMD-A1",
            policy_version=1,
            margin_kg=400.0,
            origin="ZBAA",
            destination="ZSSS",
            alternate_icao="ZSHC",
            waypoint_count=2,
            payload={"amendment_id": "AMD-A1"},
            expected_revision=1,
        )
        aborted, rolled = self.store.abort_release("REL-ABORT", "destination_closed", expected_revision=2)
        self.assertEqual(aborted.status, ReleaseStatus.ABORTED)
        self.assertEqual(rolled, 1)
        amends = self.store.list_amendments("REL-ABORT")
        self.assertEqual(amends[0].status, "ROLLED_BACK")
        audit_events = [a.event_type for a in self.store.list_audit_log("REL-ABORT")]
        self.assertEqual(audit_events, ["RELEASE_CREATED", "AMENDMENT_COMMITTED", "RELEASE_ABORTED"])

    def test_checkpoint_persists_byte_and_codepoint_offsets(self) -> None:
        self.store.create_release("REL-CKPT", "CA1831", "A320NEO", "D1")
        saved = self.store.save_checkpoint("REL-CKPT", byte_offset=1024, codepoint_offset=910)
        self.assertEqual(saved.last_byte_offset, 1024)
        self.assertEqual(saved.last_codepoint_offset, 910)
        reloaded = self.store.get_release("REL-CKPT")
        self.assertEqual(reloaded.last_byte_offset, 1024)
        self.assertEqual(reloaded.last_codepoint_offset, 910)


if __name__ == "__main__":
    unittest.main()
