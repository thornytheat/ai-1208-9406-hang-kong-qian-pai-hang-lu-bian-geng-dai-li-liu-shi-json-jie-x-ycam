from dataclasses import dataclass
from enum import Enum
from typing import Optional, Tuple

from flight_dispatch_stream.reroute_fsm.contracts import LegAmendment


class FuelDecisionKind(str, Enum):
    EMIT = "EMIT"
    BUFFER = "BUFFER"
    REJECT = "REJECT"


class FuelViolationCode(str, Enum):
    STALE_POLICY_VERSION = "STALE_POLICY_VERSION"
    RELEASE_ABORTED = "RELEASE_ABORTED"
    NON_POSITIVE_FUEL = "NON_POSITIVE_FUEL"
    CONTINGENCY_BELOW_POLICY = "CONTINGENCY_BELOW_POLICY"
    FINAL_RESERVE_BELOW_POLICY = "FINAL_RESERVE_BELOW_POLICY"
    EXTRA_MARGIN_INSUFFICIENT = "EXTRA_MARGIN_INSUFFICIENT"
    BLOCK_FUEL_OVER_CEILING = "BLOCK_FUEL_OVER_CEILING"
    ALTERNATE_WEATHER_UNSAT = "ALTERNATE_WEATHER_UNSAT"
    ALTERNATE_RUNWAY_TOO_SHORT = "ALTERNATE_RUNWAY_TOO_SHORT"
    INCOMPLETE_FRAME_BUFFERED = "INCOMPLETE_FRAME_BUFFERED"
    UNBOUND_RELEASE = "UNBOUND_RELEASE"


@dataclass(frozen=True)
class FuelViolation:
    code: FuelViolationCode
    message: str
    actual: float
    required: float


@dataclass(frozen=True)
class FuelDecision:
    kind: FuelDecisionKind
    release_id: str
    amendment_id: Optional[str]
    policy_version: Optional[int]
    expected_policy_version: Optional[int]
    required_fuel_kg: float
    block_fuel_kg: float
    extra_margin_kg: float
    reserve_surplus_kg: float
    contingency_ratio_actual: float
    violations: Tuple[FuelViolation, ...]
    amendment: Optional[LegAmendment] = None

    @property
    def approved(self) -> bool:
        return self.kind == FuelDecisionKind.EMIT


@dataclass(frozen=True)
class FuelEngineMetrics:
    bound_releases: int
    evaluated_count: int
    emitted_count: int
    buffered_count: int
    rejected_count: int
    stale_version_rejections: int
    aborted_release_rejections: int
