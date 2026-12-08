from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple


@dataclass(frozen=True)
class SignatureRecord:
    status: str
    amendment_id: Optional[str]
    code: str
    policy_version: Optional[int]
    start_byte: int
    end_byte: int
    margin_kg: float
    alternate_icao: str
    reason_preview: str


@dataclass(frozen=True)
class PipelineTrace:
    mode_name: str
    approved: Tuple[SignatureRecord, ...]
    rejected: Tuple[SignatureRecord, ...]
    final_byte_offset: int
    final_codepoint_offset: int
    bom_detected: bool
    resync_events: int
    peak_buffered_bytes: int


@dataclass(frozen=True)
class EquivalenceReport:
    passed: bool
    payload_bytes: int
    modes_tested: Tuple[str, ...]
    approved_count: int
    rejected_count: int
    final_byte_offset: int
    final_codepoint_offset: int
    mismatches: Tuple[str, ...]


@dataclass(frozen=True)
class BenchmarkReport:
    items: int
    chunk_size: int
    total_bytes: int
    elapsed_ms: float
    items_per_sec: float
    mb_per_sec: float
    p50_us: float
    p95_us: float
    p99_us: float
    peak_memory_bytes: int
    approved_count: int
    rejected_count: int
    linear_scaling_ratio: float


@dataclass(frozen=True)
class FuzzReport:
    seed: int
    cases_executed: int
    all_equivalent: bool
    total_valid_recovered: int
    total_quarantined: int
    error_code_histogram: Dict[str, int]
    failures: List[str]
