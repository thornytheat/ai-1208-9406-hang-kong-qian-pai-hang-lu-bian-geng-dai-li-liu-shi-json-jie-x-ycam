from dataclasses import dataclass
from enum import Enum
from typing import Optional


class BufferErrorCode(str, Enum):
    BACKPRESSURE_ACTIVE = "BACKPRESSURE_ACTIVE"
    BUFFER_OVERFLOW = "BUFFER_OVERFLOW"
    FLIGHT_NOT_FOUND = "FLIGHT_NOT_FOUND"
    STREAM_CLOSED = "STREAM_CLOSED"
    INVALID_CONFIG = "INVALID_CONFIG"


class WatermarkState(str, Enum):
    NORMAL = "NORMAL"
    HIGH_PRESSURE = "HIGH_PRESSURE"
    SATURATED = "SATURATED"


class AirwayBufferError(Exception):
    def __init__(self, error_code: BufferErrorCode, message: str) -> None:
        super().__init__(message)
        self.error_code = error_code
        self.message = message


@dataclass(frozen=True)
class BufferPolicy:
    max_flight_bytes: int = 65536
    max_total_bytes: int = 524288
    high_watermark_ratio: float = 0.75
    low_watermark_ratio: float = 0.40

    def validate(self) -> None:
        if self.max_flight_bytes <= 0:
            raise AirwayBufferError(
                BufferErrorCode.INVALID_CONFIG,
                "max_flight_bytes must be positive",
            )
        if self.max_total_bytes < self.max_flight_bytes:
            raise AirwayBufferError(
                BufferErrorCode.INVALID_CONFIG,
                "max_total_bytes must be >= max_flight_bytes",
            )
        if not (0.0 < self.low_watermark_ratio < self.high_watermark_ratio <= 1.0):
            raise AirwayBufferError(
                BufferErrorCode.INVALID_CONFIG,
                "watermarks must satisfy 0 < low < high <= 1",
            )

    @property
    def flight_high_bytes(self) -> int:
        return max(1, int(self.max_flight_bytes * self.high_watermark_ratio))

    @property
    def flight_low_bytes(self) -> int:
        return max(0, int(self.max_flight_bytes * self.low_watermark_ratio))

    @property
    def total_high_bytes(self) -> int:
        return max(1, int(self.max_total_bytes * self.high_watermark_ratio))

    @property
    def total_low_bytes(self) -> int:
        return max(0, int(self.max_total_bytes * self.low_watermark_ratio))


@dataclass(frozen=True)
class ChunkEnvelope:
    release_id: str
    sequence_no: int
    payload: bytes
    is_eof: bool = False


@dataclass(frozen=True)
class PushReceipt:
    accepted: bool
    release_id: str
    sequence_no: int
    queued_flight_bytes: int
    queued_total_bytes: int
    watermark: WatermarkState
    backpressure_active: bool
    error_code: Optional[BufferErrorCode] = None
    message: str = ""


@dataclass(frozen=True)
class FlightBufferStats:
    release_id: str
    buffered_bytes: int
    capacity_bytes: int
    total_ingested_bytes: int
    total_drained_bytes: int
    peak_buffered_bytes: int
    chunks_accepted: int
    backpressure_events: int
    rejected_pushes: int
    eof_received: bool
    watermark: WatermarkState
