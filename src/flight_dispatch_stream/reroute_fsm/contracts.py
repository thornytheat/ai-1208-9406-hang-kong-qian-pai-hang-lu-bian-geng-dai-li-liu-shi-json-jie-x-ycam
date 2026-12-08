from dataclasses import dataclass
from enum import Enum
from typing import Any, Dict, Optional, Tuple


class FsmState(str, Enum):
    IDLE = "IDLE"
    PARSING_FRAME = "PARSING_FRAME"
    AWAITING_RESYNC = "AWAITING_RESYNC"
    HALTED = "HALTED"


class FsmEventKind(str, Enum):
    AMENDMENT_PARSED = "AMENDMENT_PARSED"
    FRAME_REJECTED = "FRAME_REJECTED"
    STREAM_RESYNCED = "STREAM_RESYNCED"


class FsmErrorCode(str, Enum):
    MALFORMED_JSON = "MALFORMED_JSON"
    DEPTH_LIMIT_EXCEEDED = "DEPTH_LIMIT_EXCEEDED"
    TOKEN_LIMIT_EXCEEDED = "TOKEN_LIMIT_EXCEEDED"
    TRUNCATED_EOF = "TRUNCATED_EOF"
    SCHEMA_VIOLATION = "SCHEMA_VIOLATION"
    INVALID_WAYPOINT_OR_ICAO = "INVALID_WAYPOINT_OR_ICAO"
    STALE_POLICY_VERSION = "STALE_POLICY_VERSION"
    RELEASE_ABORTED = "RELEASE_ABORTED"


@dataclass(frozen=True)
class WaypointFix:
    code: str
    lat: float
    lon: float
    flight_level: int
    eto_min: int

    def to_dict(self) -> Dict[str, Any]:
        return {
            "code": self.code,
            "lat": self.lat,
            "lon": self.lon,
            "fl": self.flight_level,
            "eto_min": self.eto_min,
        }


@dataclass(frozen=True)
class AlternateAirport:
    icao: str
    name: str
    min_weather_ok: bool
    runway_length_m: int

    def to_dict(self) -> Dict[str, Any]:
        return {
            "icao": self.icao,
            "name": self.name,
            "min_weather_ok": self.min_weather_ok,
            "runway_length_m": self.runway_length_m,
        }


@dataclass(frozen=True)
class LegFuelPlan:
    origin: str
    destination: str
    flight_level: int
    trip_fuel_kg: float
    contingency_fuel_kg: float
    alternate_fuel_kg: float
    final_reserve_kg: float
    taxi_fuel_kg: float
    block_fuel_kg: float
    reason: str

    def to_dict(self) -> Dict[str, Any]:
        return {
            "origin": self.origin,
            "destination": self.destination,
            "flight_level": self.flight_level,
            "trip_fuel_kg": self.trip_fuel_kg,
            "contingency_fuel_kg": self.contingency_fuel_kg,
            "alternate_fuel_kg": self.alternate_fuel_kg,
            "final_reserve_kg": self.final_reserve_kg,
            "taxi_fuel_kg": self.taxi_fuel_kg,
            "block_fuel_kg": self.block_fuel_kg,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class LegAmendment:
    amendment_id: str
    flight_no: str
    policy_version: int
    leg: LegFuelPlan
    waypoints: Tuple[WaypointFix, ...]
    alternate: AlternateAirport
    start_byte: int
    end_byte: int
    start_cp: int
    end_cp: int

    def to_canonical_dict(self) -> Dict[str, Any]:
        return {
            "amendment_id": self.amendment_id,
            "flight_no": self.flight_no,
            "policy_version": self.policy_version,
            "leg_amendment": self.leg.to_dict(),
            "waypoints": [w.to_dict() for w in self.waypoints],
            "alternate": self.alternate.to_dict(),
        }


@dataclass(frozen=True)
class FsmEvent:
    kind: FsmEventKind
    start_byte: int
    end_byte: int
    start_cp: int
    end_cp: int
    amendment: Optional[LegAmendment] = None
    error_code: Optional[FsmErrorCode] = None
    reason: str = ""
    policy_version: Optional[int] = None
    amendment_id: Optional[str] = None
    needs_cursor_resync: bool = False


@dataclass(frozen=True)
class FsmSnapshot:
    state: FsmState
    stack_depth: int
    frames_parsed: int
    frames_rejected: int
    bound_flight_no: Optional[str]
    bound_policy_version: Optional[int]
    release_revision: int
    release_status: str
