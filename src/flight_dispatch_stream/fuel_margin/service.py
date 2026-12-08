from dataclasses import dataclass
import math
import threading
from typing import Dict, List, Optional

from flight_dispatch_stream.dispatch_store.contracts import (
    FlightReleaseRecord,
    FuelPolicyRecord,
    ReleaseStatus,
)
from flight_dispatch_stream.fuel_margin.contracts import (
    FuelDecision,
    FuelDecisionKind,
    FuelEngineMetrics,
    FuelViolation,
    FuelViolationCode,
)
from flight_dispatch_stream.reroute_fsm.contracts import LegAmendment


@dataclass
class _ReleasePolicyBinding:
    release_id: str
    flight_no: str
    policy: FuelPolicyRecord
    status: ReleaseStatus
    revision: int


class FuelMarginEngine:
    """Emit-vs-buffer fuel margin verifier enforcing versioned aircraft fuel policies."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._bindings: Dict[str, _ReleasePolicyBinding] = {}
        self._evaluated = 0
        self._emitted = 0
        self._buffered = 0
        self._rejected = 0
        self._stale_version_rejections = 0
        self._aborted_release_rejections = 0

    def bind_release(
        self,
        release: FlightReleaseRecord,
        policy: FuelPolicyRecord,
    ) -> None:
        with self._lock:
            self._bindings[release.release_id] = _ReleasePolicyBinding(
                release_id=release.release_id,
                flight_no=release.flight_no,
                policy=policy,
                status=release.status,
                revision=release.revision,
            )

    def mark_release_aborted(self, release_id: str) -> None:
        with self._lock:
            binding = self._bindings.get(release_id)
            if binding is not None:
                binding.status = ReleaseStatus.ABORTED

    def get_bound_policy(self, release_id: str) -> Optional[FuelPolicyRecord]:
        with self._lock:
            binding = self._bindings.get(release_id)
            return binding.policy if binding is not None else None

    def evaluate_partial_frame(
        self,
        release_id: str,
        buffered_depth: int,
    ) -> FuelDecision:
        with self._lock:
            binding = self._bindings.get(release_id)
            expected_ver = binding.policy.policy_version if binding is not None else None
            if binding is not None and binding.status == ReleaseStatus.ABORTED:
                self._evaluated += 1
                self._rejected += 1
                self._aborted_release_rejections += 1
                return FuelDecision(
                    kind=FuelDecisionKind.REJECT,
                    release_id=release_id,
                    amendment_id=None,
                    policy_version=None,
                    expected_policy_version=expected_ver,
                    required_fuel_kg=0.0,
                    block_fuel_kg=0.0,
                    extra_margin_kg=0.0,
                    reserve_surplus_kg=0.0,
                    contingency_ratio_actual=0.0,
                    violations=(
                        FuelViolation(
                            code=FuelViolationCode.RELEASE_ABORTED,
                            message=f"Release {release_id} is aborted; buffered frame discarded",
                            actual=0.0,
                            required=1.0,
                        ),
                    ),
                )
            self._buffered += 1
            return FuelDecision(
                kind=FuelDecisionKind.BUFFER,
                release_id=release_id,
                amendment_id=None,
                policy_version=None,
                expected_policy_version=expected_ver,
                required_fuel_kg=0.0,
                block_fuel_kg=0.0,
                extra_margin_kg=0.0,
                reserve_surplus_kg=0.0,
                contingency_ratio_actual=0.0,
                violations=(
                    FuelViolation(
                        code=FuelViolationCode.INCOMPLETE_FRAME_BUFFERED,
                        message=f"Partial frame held in buffer (depth={buffered_depth}) until complete",
                        actual=float(buffered_depth),
                        required=0.0,
                    ),
                ),
            )

    def evaluate_amendment(
        self,
        release_id: str,
        amendment: LegAmendment,
        policy_override: Optional[FuelPolicyRecord] = None,
    ) -> FuelDecision:
        with self._lock:
            self._evaluated += 1
            binding = self._bindings.get(release_id)
            policy = policy_override or (binding.policy if binding is not None else None)

            if binding is not None and binding.status == ReleaseStatus.ABORTED:
                self._rejected += 1
                self._aborted_release_rejections += 1
                return FuelDecision(
                    kind=FuelDecisionKind.REJECT,
                    release_id=release_id,
                    amendment_id=amendment.amendment_id,
                    policy_version=amendment.policy_version,
                    expected_policy_version=binding.policy.policy_version,
                    required_fuel_kg=0.0,
                    block_fuel_kg=amendment.leg.block_fuel_kg,
                    extra_margin_kg=0.0,
                    reserve_surplus_kg=0.0,
                    contingency_ratio_actual=0.0,
                    violations=(
                        FuelViolation(
                            code=FuelViolationCode.RELEASE_ABORTED,
                            message=f"Release {release_id} is aborted; amendment blocked",
                            actual=0.0,
                            required=1.0,
                        ),
                    ),
                    amendment=amendment,
                )

            if policy is None:
                self._rejected += 1
                return FuelDecision(
                    kind=FuelDecisionKind.REJECT,
                    release_id=release_id,
                    amendment_id=amendment.amendment_id,
                    policy_version=amendment.policy_version,
                    expected_policy_version=None,
                    required_fuel_kg=0.0,
                    block_fuel_kg=amendment.leg.block_fuel_kg,
                    extra_margin_kg=0.0,
                    reserve_surplus_kg=0.0,
                    contingency_ratio_actual=0.0,
                    violations=(
                        FuelViolation(
                            code=FuelViolationCode.UNBOUND_RELEASE,
                            message=f"No fuel policy bound for release {release_id}",
                            actual=0.0,
                            required=1.0,
                        ),
                    ),
                    amendment=amendment,
                )

            violations: List[FuelViolation] = []
            if amendment.policy_version != policy.policy_version:
                self._stale_version_rejections += 1
                violations.append(
                    FuelViolation(
                        code=FuelViolationCode.STALE_POLICY_VERSION,
                        message=(
                            f"Amendment policy_version={amendment.policy_version} does not match "
                            f"active policy_version={policy.policy_version}"
                        ),
                        actual=float(amendment.policy_version),
                        required=float(policy.policy_version),
                    )
                )

            breakdown = self.compute_fuel_breakdown(amendment, policy)
            leg = amendment.leg
            alt = amendment.alternate

            fuel_values = (
                leg.trip_fuel_kg,
                leg.contingency_fuel_kg,
                leg.alternate_fuel_kg,
                leg.final_reserve_kg,
                leg.taxi_fuel_kg,
                leg.block_fuel_kg,
            )
            if any(not math.isfinite(v) for v in fuel_values) or (
                leg.trip_fuel_kg <= 0.0
                or leg.alternate_fuel_kg <= 0.0
                or leg.block_fuel_kg <= 0.0
                or leg.contingency_fuel_kg < 0.0
                or leg.final_reserve_kg < 0.0
                or leg.taxi_fuel_kg < 0.0
            ):
                violations.append(
                    FuelViolation(
                        code=FuelViolationCode.NON_POSITIVE_FUEL,
                        message="Fuel components must be finite and positive where required",
                        actual=min(fuel_values),
                        required=0.0,
                    )
                )
            else:
                if leg.block_fuel_kg > policy.max_block_fuel_kg:
                    violations.append(
                        FuelViolation(
                            code=FuelViolationCode.BLOCK_FUEL_OVER_CEILING,
                            message=(
                                f"Block fuel {leg.block_fuel_kg:.1f}kg exceeds aircraft ceiling "
                                f"{policy.max_block_fuel_kg:.1f}kg"
                            ),
                            actual=leg.block_fuel_kg,
                            required=policy.max_block_fuel_kg,
                        )
                    )

                min_contingency_kg = leg.trip_fuel_kg * policy.min_contingency_ratio
                if leg.contingency_fuel_kg + 1e-6 < min_contingency_kg:
                    violations.append(
                        FuelViolation(
                            code=FuelViolationCode.CONTINGENCY_BELOW_POLICY,
                            message=(
                                f"Contingency fuel {leg.contingency_fuel_kg:.1f}kg below policy minimum "
                                f"{min_contingency_kg:.1f}kg ({policy.min_contingency_ratio * 100:.1f}%)"
                            ),
                            actual=leg.contingency_fuel_kg,
                            required=min_contingency_kg,
                        )
                    )

                if leg.final_reserve_kg + 1e-6 < policy.min_final_reserve_kg:
                    violations.append(
                        FuelViolation(
                            code=FuelViolationCode.FINAL_RESERVE_BELOW_POLICY,
                            message=(
                                f"Final reserve {leg.final_reserve_kg:.1f}kg below policy minimum "
                                f"{policy.min_final_reserve_kg:.1f}kg"
                            ),
                            actual=leg.final_reserve_kg,
                            required=policy.min_final_reserve_kg,
                        )
                    )

                if breakdown["extra_margin_kg"] + 1e-6 < policy.min_extra_margin_kg:
                    violations.append(
                        FuelViolation(
                            code=FuelViolationCode.EXTRA_MARGIN_INSUFFICIENT,
                            message=(
                                f"Extra fuel margin {breakdown['extra_margin_kg']:.1f}kg below policy minimum "
                                f"{policy.min_extra_margin_kg:.1f}kg"
                            ),
                            actual=breakdown["extra_margin_kg"],
                            required=policy.min_extra_margin_kg,
                        )
                    )

            if not alt.min_weather_ok:
                violations.append(
                    FuelViolation(
                        code=FuelViolationCode.ALTERNATE_WEATHER_UNSAT,
                        message=f"Alternate airport {alt.icao} ({alt.name}) weather below minima",
                        actual=0.0,
                        required=1.0,
                    )
                )

            if alt.runway_length_m < policy.min_runway_length_m:
                violations.append(
                    FuelViolation(
                        code=FuelViolationCode.ALTERNATE_RUNWAY_TOO_SHORT,
                        message=(
                            f"Alternate {alt.icao} runway {alt.runway_length_m}m shorter than "
                            f"minimum {policy.min_runway_length_m}m"
                        ),
                        actual=float(alt.runway_length_m),
                        required=float(policy.min_runway_length_m),
                    )
                )

            if violations:
                self._rejected += 1
                kind = FuelDecisionKind.REJECT
            else:
                self._emitted += 1
                kind = FuelDecisionKind.EMIT

            return FuelDecision(
                kind=kind,
                release_id=release_id,
                amendment_id=amendment.amendment_id,
                policy_version=amendment.policy_version,
                expected_policy_version=policy.policy_version,
                required_fuel_kg=breakdown["required_fuel_kg"],
                block_fuel_kg=leg.block_fuel_kg,
                extra_margin_kg=breakdown["extra_margin_kg"],
                reserve_surplus_kg=breakdown["reserve_surplus_kg"],
                contingency_ratio_actual=breakdown["contingency_ratio_actual"],
                violations=tuple(violations),
                amendment=amendment,
            )

    @staticmethod
    def compute_fuel_breakdown(
        amendment: LegAmendment,
        policy: FuelPolicyRecord,
    ) -> Dict[str, float]:
        leg = amendment.leg
        required_fuel = (
            leg.trip_fuel_kg
            + leg.contingency_fuel_kg
            + leg.alternate_fuel_kg
            + leg.final_reserve_kg
            + leg.taxi_fuel_kg
        )
        extra_margin = leg.block_fuel_kg - required_fuel
        reserve_surplus = leg.final_reserve_kg - policy.min_final_reserve_kg
        contingency_ratio = (
            leg.contingency_fuel_kg / leg.trip_fuel_kg if leg.trip_fuel_kg > 0.0 else 0.0
        )
        return {
            "required_fuel_kg": round(required_fuel, 4),
            "extra_margin_kg": round(extra_margin, 4),
            "reserve_surplus_kg": round(reserve_surplus, 4),
            "contingency_ratio_actual": round(contingency_ratio, 6),
        }

    def snapshot_metrics(self) -> FuelEngineMetrics:
        with self._lock:
            return FuelEngineMetrics(
                bound_releases=len(self._bindings),
                evaluated_count=self._evaluated,
                emitted_count=self._emitted,
                buffered_count=self._buffered,
                rejected_count=self._rejected,
                stale_version_rejections=self._stale_version_rejections,
                aborted_release_rejections=self._aborted_release_rejections,
            )
