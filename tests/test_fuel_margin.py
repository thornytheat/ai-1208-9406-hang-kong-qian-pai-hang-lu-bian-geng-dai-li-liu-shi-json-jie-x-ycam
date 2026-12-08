import unittest

from flight_dispatch_stream.dispatch_store import (
    FlightReleaseRecord,
    FuelPolicyRecord,
    ReleaseStatus,
)
from flight_dispatch_stream.fuel_margin import (
    FuelDecisionKind,
    FuelMarginEngine,
    FuelViolationCode,
)
from flight_dispatch_stream.reroute_fsm import (
    AlternateAirport,
    LegAmendment,
    LegFuelPlan,
    WaypointFix,
)


def _make_policy(version: int = 1, min_extra: float = 250.0, min_runway: int = 2800) -> FuelPolicyRecord:
    return FuelPolicyRecord(
        aircraft_type="A320NEO",
        policy_version=version,
        min_contingency_ratio=0.05,
        min_final_reserve_kg=1100.0,
        min_extra_margin_kg=min_extra,
        max_block_fuel_kg=19500.0,
        min_runway_length_m=min_runway,
        updated_by="test",
        created_at="2026-12-08T00:00:00Z",
    )


def _make_release(version: int = 1, status: ReleaseStatus = ReleaseStatus.ACTIVE) -> FlightReleaseRecord:
    return FlightReleaseRecord(
        release_id="REL-FUEL-1",
        flight_no="CA1831",
        aircraft_type="A320NEO",
        dispatcher_id="D1",
        bound_policy_version=version,
        revision=1,
        status=status,
        last_byte_offset=0,
        last_codepoint_offset=0,
        updated_at="2026-12-08T00:00:00Z",
    )


def _make_amendment(
    policy_version: int = 1,
    trip: float = 4850.0,
    contingency: float = 290.0,
    alternate_fuel: float = 1450.0,
    final_reserve: float = 1150.0,
    taxi: float = 220.0,
    block: float = 8400.0,
    weather_ok: bool = True,
    runway_m: int = 3600,
) -> LegAmendment:
    return LegAmendment(
        amendment_id="AMD-F-1",
        flight_no="CA1831",
        policy_version=policy_version,
        leg=LegFuelPlan(
            origin="ZBAA",
            destination="ZSSS",
            flight_level=351,
            trip_fuel_kg=trip,
            contingency_fuel_kg=contingency,
            alternate_fuel_kg=alternate_fuel,
            final_reserve_kg=final_reserve,
            taxi_fuel_kg=taxi,
            block_fuel_kg=block,
            reason="标准测试改航",
        ),
        waypoints=(
            WaypointFix("PANKI", 38.45, 117.12, 351, 28),
            WaypointFix("SASAN", 31.82, 121.05, 290, 98),
        ),
        alternate=AlternateAirport("ZSHC", "杭州萧山国际机场备降场", weather_ok, runway_m),
        start_byte=0,
        end_byte=400,
        start_cp=0,
        end_cp=360,
    )


class TestFuelMargin(unittest.TestCase):
    def test_valid_amendment_emitted_with_exact_margin_breakdown(self) -> None:
        engine = FuelMarginEngine()
        engine.bind_release(_make_release(1), _make_policy(1))
        decision = engine.evaluate_amendment("REL-FUEL-1", _make_amendment(1))
        self.assertEqual(decision.kind, FuelDecisionKind.EMIT)
        self.assertTrue(decision.approved)
        # required = 4850 + 290 + 1450 + 1150 + 220 = 7960; margin = 8400 - 7960 = 440
        self.assertAlmostEqual(decision.required_fuel_kg, 7960.0)
        self.assertAlmostEqual(decision.extra_margin_kg, 440.0)
        self.assertAlmostEqual(decision.reserve_surplus_kg, 50.0)

    def test_partial_frame_returns_buffer_decision(self) -> None:
        engine = FuelMarginEngine()
        engine.bind_release(_make_release(1), _make_policy(1))
        decision = engine.evaluate_partial_frame("REL-FUEL-1", buffered_depth=2)
        self.assertEqual(decision.kind, FuelDecisionKind.BUFFER)
        self.assertFalse(decision.approved)
        self.assertEqual(decision.violations[0].code, FuelViolationCode.INCOMPLETE_FRAME_BUFFERED)

    def test_rejects_insufficient_contingency_reserve_and_extra_margin(self) -> None:
        engine = FuelMarginEngine()
        engine.bind_release(_make_release(1), _make_policy(1))
        low = _make_amendment(contingency=100.0, final_reserve=900.0, block=7500.0)
        decision = engine.evaluate_amendment("REL-FUEL-1", low)
        self.assertEqual(decision.kind, FuelDecisionKind.REJECT)
        codes = {v.code for v in decision.violations}
        self.assertIn(FuelViolationCode.CONTINGENCY_BELOW_POLICY, codes)
        self.assertIn(FuelViolationCode.FINAL_RESERVE_BELOW_POLICY, codes)
        self.assertIn(FuelViolationCode.EXTRA_MARGIN_INSUFFICIENT, codes)

    def test_rejects_unsatisfactory_alternate_weather_and_short_runway(self) -> None:
        engine = FuelMarginEngine()
        engine.bind_release(_make_release(1), _make_policy(1, min_runway=3000))
        bad_alt = _make_amendment(weather_ok=False, runway_m=2400)
        decision = engine.evaluate_amendment("REL-FUEL-1", bad_alt)
        codes = {v.code for v in decision.violations}
        self.assertIn(FuelViolationCode.ALTERNATE_WEATHER_UNSAT, codes)
        self.assertIn(FuelViolationCode.ALTERNATE_RUNWAY_TOO_SHORT, codes)

    def test_rejects_stale_policy_version_after_policy_upgrade(self) -> None:
        engine = FuelMarginEngine()
        engine.bind_release(_make_release(2), _make_policy(2, min_extra=400.0))
        stale = _make_amendment(policy_version=1)
        decision = engine.evaluate_amendment("REL-FUEL-1", stale)
        self.assertEqual(decision.kind, FuelDecisionKind.REJECT)
        self.assertIn(FuelViolationCode.STALE_POLICY_VERSION, {v.code for v in decision.violations})
        self.assertEqual(engine.snapshot_metrics().stale_version_rejections, 1)

    def test_aborted_release_blocks_both_partial_and_complete_amendments(self) -> None:
        engine = FuelMarginEngine()
        engine.bind_release(_make_release(1), _make_policy(1))
        engine.mark_release_aborted("REL-FUEL-1")
        d_partial = engine.evaluate_partial_frame("REL-FUEL-1", 1)
        d_full = engine.evaluate_amendment("REL-FUEL-1", _make_amendment(1))
        self.assertEqual(d_partial.kind, FuelDecisionKind.REJECT)
        self.assertEqual(d_full.kind, FuelDecisionKind.REJECT)
        self.assertEqual(d_full.violations[0].code, FuelViolationCode.RELEASE_ABORTED)


if __name__ == "__main__":
    unittest.main()
