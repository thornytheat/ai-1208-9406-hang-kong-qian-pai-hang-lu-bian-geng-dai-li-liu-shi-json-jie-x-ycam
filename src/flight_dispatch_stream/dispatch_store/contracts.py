from dataclasses import dataclass
from enum import Enum
from typing import Optional


class ReleaseStatus(str, Enum):
    ACTIVE = "ACTIVE"
    ABORTED = "ABORTED"
    SEALED = "SEALED"


class StoreErrorCode(str, Enum):
    POLICY_NOT_FOUND = "POLICY_NOT_FOUND"
    RELEASE_NOT_FOUND = "RELEASE_NOT_FOUND"
    RELEASE_ALREADY_EXISTS = "RELEASE_ALREADY_EXISTS"
    RELEASE_ABORTED = "RELEASE_ABORTED"
    REVISION_CONFLICT = "REVISION_CONFLICT"
    STALE_POLICY_VERSION = "STALE_POLICY_VERSION"
    IDEMPOTENT_CONFLICT = "IDEMPOTENT_CONFLICT"
    INVALID_POLICY_PARAMS = "INVALID_POLICY_PARAMS"
    POLICY_PUBLISH_ROLLED_BACK = "POLICY_PUBLISH_ROLLED_BACK"


class DispatchStoreError(Exception):
    def __init__(self, error_code: StoreErrorCode, message: str) -> None:
        super().__init__(message)
        self.error_code = error_code
        self.message = message


@dataclass(frozen=True)
class FuelPolicyRecord:
    aircraft_type: str
    policy_version: int
    min_contingency_ratio: float
    min_final_reserve_kg: float
    min_extra_margin_kg: float
    max_block_fuel_kg: float
    min_runway_length_m: int
    updated_by: str
    created_at: str


@dataclass(frozen=True)
class FlightReleaseRecord:
    release_id: str
    flight_no: str
    aircraft_type: str
    dispatcher_id: str
    bound_policy_version: int
    revision: int
    status: ReleaseStatus
    last_byte_offset: int
    last_codepoint_offset: int
    updated_at: str


@dataclass(frozen=True)
class CommittedAmendmentRecord:
    release_id: str
    amendment_id: str
    payload_hash: str
    policy_version: int
    margin_kg: float
    release_revision: int
    origin: str
    destination: str
    alternate_icao: str
    waypoint_count: int
    status: str
    payload_json: str
    committed_at: str


@dataclass(frozen=True)
class CommitReceipt:
    release_id: str
    amendment_id: str
    release_revision: int
    idempotent_hit: bool
    policy_version: int
    margin_kg: float
    payload_hash: str


@dataclass(frozen=True)
class QuarantineAuditRecord:
    quarantine_id: int
    release_id: str
    error_code: str
    reason: str
    start_byte_offset: int
    end_byte_offset: int
    policy_version: Optional[int]
    raw_excerpt: str
    created_at: str


@dataclass(frozen=True)
class AuditLogEntry:
    audit_id: int
    release_id: Optional[str]
    event_type: str
    detail_json: str
    created_at: str
