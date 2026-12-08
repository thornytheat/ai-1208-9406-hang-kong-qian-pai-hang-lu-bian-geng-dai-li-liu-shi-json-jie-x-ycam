from dataclasses import dataclass
from enum import Enum
from typing import Dict, Optional


class RejectionCode(str, Enum):
    INVALID_UTF8 = "INVALID_UTF8"
    MALFORMED_JSON = "MALFORMED_JSON"
    DEPTH_LIMIT_EXCEEDED = "DEPTH_LIMIT_EXCEEDED"
    TOKEN_LIMIT_EXCEEDED = "TOKEN_LIMIT_EXCEEDED"
    TRUNCATED_EOF = "TRUNCATED_EOF"
    SCHEMA_VIOLATION = "SCHEMA_VIOLATION"
    INVALID_WAYPOINT_OR_ICAO = "INVALID_WAYPOINT_OR_ICAO"
    INSUFFICIENT_FUEL_MARGIN = "INSUFFICIENT_FUEL_MARGIN"
    STALE_POLICY_VERSION = "STALE_POLICY_VERSION"
    RELEASE_ABORTED = "RELEASE_ABORTED"
    REVISION_CONFLICT = "REVISION_CONFLICT"
    IDEMPOTENT_CONFLICT = "IDEMPOTENT_CONFLICT"


class ResyncAction(str, Enum):
    ADVANCE_TO_NEWLINE = "ADVANCE_TO_NEWLINE"
    DROP_FRAME_KEEP_STREAM = "DROP_FRAME_KEEP_STREAM"
    HALT_RELEASE = "HALT_RELEASE"


@dataclass(frozen=True)
class QuarantinePolicy:
    max_entries_per_release: int = 256
    max_excerpt_chars: int = 200
    max_consecutive_malformed: int = 32


@dataclass(frozen=True)
class QuarantineEntry:
    entry_id: int
    release_id: str
    code: RejectionCode
    reason: str
    start_byte_offset: int
    end_byte_offset: int
    policy_version: Optional[int]
    expected_policy_version: Optional[int]
    amendment_id: Optional[str]
    raw_excerpt: str
    resync_action: ResyncAction
    persisted_id: Optional[int] = None


@dataclass(frozen=True)
class QuarantineSummary:
    release_id: str
    total_rejected: int
    retained_entries: int
    counts_by_code: Dict[str, int]
    resync_events: int
    consecutive_malformed: int
    halted: bool
    halt_reason: str
