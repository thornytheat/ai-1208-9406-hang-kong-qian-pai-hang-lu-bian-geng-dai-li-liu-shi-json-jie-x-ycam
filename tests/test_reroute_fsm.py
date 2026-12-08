import json
import unittest

from flight_dispatch_stream.dispatch_store import FlightReleaseRecord, ReleaseStatus
from flight_dispatch_stream.json_cursor import CursorConfig, StreamingJsonCursor
from flight_dispatch_stream.reroute_fsm import (
    FsmErrorCode,
    FsmEventKind,
    FsmState,
    RerouteProtocolFsm,
)
from flight_dispatch_stream.stream_utf8 import IncrementalUtf8Decoder


def _valid_frame(policy_version: int = 1, amendment_id: str = "AMD-001") -> dict:
    return {
        "amendment_id": amendment_id,
        "flight_no": "CA1831",
        "policy_version": policy_version,
        "leg_amendment": {
            "origin": "ZBAA",
            "destination": "ZSSS",
            "flight_level": 351,
            "trip_fuel_kg": 4850.0,
            "contingency_fuel_kg": 290.0,
            "alternate_fuel_kg": 1450.0,
            "final_reserve_kg": 1150.0,
            "taxi_fuel_kg": 220.0,
            "block_fuel_kg": 8400.0,
            "reason": '绕飞雷雨至"东线"',
        },
        "waypoints": [
            {"code": "PANKI", "lat": 38.45, "lon": 117.12, "fl": 351, "eto_min": 28},
            {"code": "SASAN", "lat": 31.82, "lon": 121.05, "fl": 290, "eto_min": 98},
        ],
        "alternate": {
            "icao": "ZSHC",
            "name": "杭州萧山国际机场备降场",
            "min_weather_ok": True,
            "runway_length_m": 3600,
        },
    }


class TestRerouteFsm(unittest.TestCase):
    def _run_bytes(self, raw: bytes, fsm: RerouteProtocolFsm, chunk_size: int = 5):
        dec = IncrementalUtf8Decoder(strip_bom=True)
        cur = StreamingJsonCursor(CursorConfig(max_depth=12))
        events = []
        for idx in range(0, len(raw), chunk_size):
            batch = dec.feed(raw[idx : idx + chunk_size])
            for ev in fsm.feed_tokens(cur.feed_chars(batch.chars)):
                if ev.needs_cursor_resync:
                    cur.enter_resync()
                events.append(ev)
        events.extend(fsm.feed_tokens(cur.feed_chars(dec.finish().chars)))
        events.extend(fsm.feed_tokens(cur.finish()))
        events.extend(fsm.finish())
        return events

    def test_partial_frame_buffered_until_complete(self) -> None:
        raw = json.dumps(_valid_frame(), ensure_ascii=False).encode("utf-8")
        dec = IncrementalUtf8Decoder()
        cur = StreamingJsonCursor()
        fsm = RerouteProtocolFsm(bound_flight_no="CA1831", bound_policy_version=1)

        half = len(raw) // 2
        ev1 = fsm.feed_tokens(cur.feed_chars(dec.feed(raw[:half]).chars))
        self.assertEqual(ev1, [])
        self.assertTrue(fsm.is_frame_in_progress)
        self.assertEqual(fsm.snapshot().state, FsmState.PARSING_FRAME)

        ev2 = fsm.feed_tokens(cur.feed_chars(dec.feed(raw[half:]).chars))
        self.assertEqual(len(ev2), 1)
        self.assertEqual(ev2[0].kind, FsmEventKind.AMENDMENT_PARSED)
        assert ev2[0].amendment is not None
        self.assertEqual(ev2[0].amendment.alternate.name, "杭州萧山国际机场备降场")
        self.assertEqual(ev2[0].amendment.leg.reason, '绕飞雷雨至"东线"')

    def test_rejects_invalid_icao_and_non_monotonic_waypoint_eto(self) -> None:
        f1 = _valid_frame(amendment_id="AMD-BAD-ICAO")
        f1["leg_amendment"]["origin"] = "ZB1"
        f2 = _valid_frame(amendment_id="AMD-BAD-ETO")
        f2["waypoints"][1]["eto_min"] = 20
        raw = (json.dumps(f1) + "\n" + json.dumps(f2) + "\n").encode("utf-8")
        fsm = RerouteProtocolFsm(bound_flight_no="CA1831", bound_policy_version=1)
        events = self._run_bytes(raw, fsm, chunk_size=7)
        self.assertEqual(len(events), 2)
        self.assertTrue(all(e.error_code == FsmErrorCode.INVALID_WAYPOINT_OR_ICAO for e in events))

    def test_stale_policy_version_rejected_after_release_sync(self) -> None:
        fsm = RerouteProtocolFsm(bound_flight_no="CA1831", bound_policy_version=1)
        updated_rel = FlightReleaseRecord(
            release_id="REL-1",
            flight_no="CA1831",
            aircraft_type="A320NEO",
            dispatcher_id="D1",
            bound_policy_version=2,
            revision=2,
            status=ReleaseStatus.ACTIVE,
            last_byte_offset=0,
            last_codepoint_offset=0,
            updated_at="2026-12-08T00:00:00Z",
        )
        fsm.sync_release_binding(updated_rel)
        raw = (json.dumps(_valid_frame(policy_version=1)) + "\n").encode("utf-8")
        events = self._run_bytes(raw, fsm)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].error_code, FsmErrorCode.STALE_POLICY_VERSION)

    def test_truncated_eof_frame_emits_truncated_error(self) -> None:
        raw = json.dumps(_valid_frame(), ensure_ascii=False).encode("utf-8")[:-12]
        fsm = RerouteProtocolFsm(bound_flight_no="CA1831", bound_policy_version=1)
        events = self._run_bytes(raw, fsm, chunk_size=4)
        self.assertTrue(any(e.error_code == FsmErrorCode.TRUNCATED_EOF for e in events))

    def test_malformed_frame_recovers_to_parse_following_valid_frame(self) -> None:
        bad = b'{"amendment_id": "BAD", "waypoints": [1, 2,,]}\n'
        good = (json.dumps(_valid_frame(amendment_id="AMD-RECOVERED"), ensure_ascii=False) + "\n").encode("utf-8")
        fsm = RerouteProtocolFsm(bound_flight_no="CA1831", bound_policy_version=1)
        events = self._run_bytes(bad + good, fsm, chunk_size=3)
        parsed = [e for e in events if e.kind == FsmEventKind.AMENDMENT_PARSED]
        rejected = [e for e in events if e.kind == FsmEventKind.FRAME_REJECTED]
        resynced = [e for e in events if e.kind == FsmEventKind.STREAM_RESYNCED]
        self.assertEqual(len(rejected), 1)
        self.assertEqual(len(resynced), 1)
        self.assertEqual(len(parsed), 1)
        assert parsed[0].amendment is not None
        self.assertEqual(parsed[0].amendment.amendment_id, "AMD-RECOVERED")

    def test_aborted_release_halts_fsm_and_rejects_incoming_frames(self) -> None:
        fsm = RerouteProtocolFsm(bound_flight_no="CA1831", bound_policy_version=1)
        aborted = FlightReleaseRecord(
            release_id="REL-1",
            flight_no="CA1831",
            aircraft_type="A320NEO",
            dispatcher_id="D1",
            bound_policy_version=1,
            revision=3,
            status=ReleaseStatus.ABORTED,
            last_byte_offset=0,
            last_codepoint_offset=0,
            updated_at="2026-12-08T00:00:00Z",
        )
        fsm.sync_release_binding(aborted)
        raw = (json.dumps(_valid_frame()) + "\n").encode("utf-8")
        events = self._run_bytes(raw, fsm)
        self.assertEqual(fsm.snapshot().state, FsmState.HALTED)
        self.assertTrue(any(e.error_code == FsmErrorCode.RELEASE_ABORTED for e in events))


if __name__ == "__main__":
    unittest.main()
