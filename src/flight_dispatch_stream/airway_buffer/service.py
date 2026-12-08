import threading
from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple

from flight_dispatch_stream.airway_buffer.contracts import (
    AirwayBufferError,
    BufferErrorCode,
    BufferPolicy,
    FlightBufferStats,
    PushReceipt,
    WatermarkState,
)


class BoundedByteRing:
    """Fixed-capacity circular byte buffer with O(k) read/write and zero compaction shifts."""

    def __init__(self, capacity: int) -> None:
        if capacity <= 0:
            raise AirwayBufferError(
                BufferErrorCode.INVALID_CONFIG,
                "Ring capacity must be positive",
            )
        self._capacity = capacity
        self._buf = bytearray(capacity)
        self._head = 0
        self._tail = 0
        self._size = 0

    @property
    def capacity(self) -> int:
        return self._capacity

    @property
    def size(self) -> int:
        return self._size

    @property
    def available(self) -> int:
        return self._capacity - self._size

    def write(self, data: bytes) -> int:
        length = len(data)
        if length == 0:
            return 0
        if length > self.available:
            raise AirwayBufferError(
                BufferErrorCode.BUFFER_OVERFLOW,
                f"Cannot write {length} bytes into ring with {self.available} free bytes",
            )
        first_part = min(length, self._capacity - self._tail)
        self._buf[self._tail : self._tail + first_part] = data[:first_part]
        remaining = length - first_part
        if remaining > 0:
            self._buf[0:remaining] = data[first_part:]
            self._tail = remaining
        else:
            self._tail = (self._tail + first_part) % self._capacity
        self._size += length
        return length

    def read(self, max_bytes: Optional[int] = None) -> bytes:
        if self._size == 0:
            return b""
        to_read = self._size if max_bytes is None else min(self._size, max(0, max_bytes))
        if to_read == 0:
            return b""
        first_part = min(to_read, self._capacity - self._head)
        if first_part == to_read:
            out = bytes(self._buf[self._head : self._head + first_part])
            self._head = (self._head + first_part) % self._capacity
        else:
            second_part = to_read - first_part
            out = bytes(self._buf[self._head : self._capacity]) + bytes(self._buf[0:second_part])
            self._head = second_part
        self._size -= to_read
        return out

    def peek(self, max_bytes: int) -> bytes:
        if self._size == 0 or max_bytes <= 0:
            return b""
        to_read = min(self._size, max_bytes)
        first_part = min(to_read, self._capacity - self._head)
        if first_part == to_read:
            return bytes(self._buf[self._head : self._head + first_part])
        second_part = to_read - first_part
        return bytes(self._buf[self._head : self._capacity]) + bytes(self._buf[0:second_part])

    def clear(self) -> int:
        cleared = self._size
        self._head = 0
        self._tail = 0
        self._size = 0
        return cleared


@dataclass
class _FlightSlot:
    release_id: str
    ring: BoundedByteRing
    sequence_no: int = 0
    total_ingested_bytes: int = 0
    total_drained_bytes: int = 0
    peak_buffered_bytes: int = 0
    chunks_accepted: int = 0
    backpressure_events: int = 0
    rejected_pushes: int = 0
    eof_received: bool = False
    closed: bool = False
    watermark: WatermarkState = WatermarkState.NORMAL


class FlightAirwayBuffer:
    """Multi-flight bounded ring buffer pool with hysteresis backpressure watermarks."""

    def __init__(self, policy: Optional[BufferPolicy] = None) -> None:
        self._policy = policy or BufferPolicy()
        self._policy.validate()
        self._lock = threading.RLock()
        self._slots: Dict[str, _FlightSlot] = {}
        self._total_buffered = 0
        self._peak_total_buffered = 0
        self._global_watermark = WatermarkState.NORMAL
        self._global_backpressure_events = 0

    @property
    def policy(self) -> BufferPolicy:
        return self._policy

    def register_flight(self, release_id: str) -> FlightBufferStats:
        with self._lock:
            slot = self._slots.get(release_id)
            if slot is None:
                slot = _FlightSlot(
                    release_id=release_id,
                    ring=BoundedByteRing(self._policy.max_flight_bytes),
                )
                self._slots[release_id] = slot
            return self._build_stats(slot)

    def push_chunk(
        self,
        release_id: str,
        payload: bytes,
        is_eof: bool = False,
        reject_on_backpressure: bool = False,
    ) -> PushReceipt:
        with self._lock:
            slot = self._slots.get(release_id)
            if slot is None:
                slot = _FlightSlot(
                    release_id=release_id,
                    ring=BoundedByteRing(self._policy.max_flight_bytes),
                )
                self._slots[release_id] = slot

            if slot.closed:
                slot.rejected_pushes += 1
                return PushReceipt(
                    accepted=False,
                    release_id=release_id,
                    sequence_no=slot.sequence_no,
                    queued_flight_bytes=slot.ring.size,
                    queued_total_bytes=self._total_buffered,
                    watermark=self._effective_watermark(slot),
                    backpressure_active=self._is_pressure(slot),
                    error_code=BufferErrorCode.STREAM_CLOSED,
                    message=f"Flight stream {release_id} is closed",
                )

            payload_len = len(payload)
            if reject_on_backpressure and self._is_pressure(slot) and payload_len > 0:
                slot.rejected_pushes += 1
                slot.backpressure_events += 1
                return PushReceipt(
                    accepted=False,
                    release_id=release_id,
                    sequence_no=slot.sequence_no,
                    queued_flight_bytes=slot.ring.size,
                    queued_total_bytes=self._total_buffered,
                    watermark=self._effective_watermark(slot),
                    backpressure_active=True,
                    error_code=BufferErrorCode.BACKPRESSURE_ACTIVE,
                    message="Backpressure active; caller must drain before pushing",
                )

            if payload_len > slot.ring.available or (
                self._total_buffered + payload_len > self._policy.max_total_bytes
            ):
                slot.rejected_pushes += 1
                slot.watermark = WatermarkState.SATURATED
                return PushReceipt(
                    accepted=False,
                    release_id=release_id,
                    sequence_no=slot.sequence_no,
                    queued_flight_bytes=slot.ring.size,
                    queued_total_bytes=self._total_buffered,
                    watermark=WatermarkState.SATURATED,
                    backpressure_active=True,
                    error_code=BufferErrorCode.BUFFER_OVERFLOW,
                    message=(
                        f"Buffer overflow for {release_id}: chunk={payload_len}, "
                        f"flight_free={slot.ring.available}, "
                        f"total_free={self._policy.max_total_bytes - self._total_buffered}"
                    ),
                )

            if payload_len > 0:
                slot.ring.write(payload)
                slot.total_ingested_bytes += payload_len
                self._total_buffered += payload_len
                if slot.ring.size > slot.peak_buffered_bytes:
                    slot.peak_buffered_bytes = slot.ring.size
                if self._total_buffered > self._peak_total_buffered:
                    self._peak_total_buffered = self._total_buffered

            slot.sequence_no += 1
            slot.chunks_accepted += 1
            if is_eof:
                slot.eof_received = True

            self._update_watermarks(slot)
            eff = self._effective_watermark(slot)
            pressure = eff != WatermarkState.NORMAL
            return PushReceipt(
                accepted=True,
                release_id=release_id,
                sequence_no=slot.sequence_no,
                queued_flight_bytes=slot.ring.size,
                queued_total_bytes=self._total_buffered,
                watermark=eff,
                backpressure_active=pressure,
                error_code=BufferErrorCode.BACKPRESSURE_ACTIVE if pressure else None,
                message="accepted_with_backpressure" if pressure else "accepted",
            )

    def drain_bytes(self, release_id: str, max_bytes: Optional[int] = None) -> Tuple[bytes, bool]:
        with self._lock:
            slot = self._slots.get(release_id)
            if slot is None:
                raise AirwayBufferError(
                    BufferErrorCode.FLIGHT_NOT_FOUND,
                    f"Flight release {release_id} is not registered",
                )
            data = slot.ring.read(max_bytes)
            if data:
                drained = len(data)
                slot.total_drained_bytes += drained
                self._total_buffered -= drained
            self._update_watermarks(slot)
            eof_ready = slot.eof_received and slot.ring.size == 0
            return data, eof_ready

    def close_flight(self, release_id: str, drop_buffered: bool = True) -> FlightBufferStats:
        with self._lock:
            slot = self._slots.get(release_id)
            if slot is None:
                raise AirwayBufferError(
                    BufferErrorCode.FLIGHT_NOT_FOUND,
                    f"Flight release {release_id} is not registered",
                )
            if drop_buffered and slot.ring.size > 0:
                dropped = slot.ring.clear()
                self._total_buffered -= dropped
            slot.closed = True
            self._update_watermarks(slot)
            return self._build_stats(slot)

    def get_flight_stats(self, release_id: str) -> FlightBufferStats:
        with self._lock:
            slot = self._slots.get(release_id)
            if slot is None:
                raise AirwayBufferError(
                    BufferErrorCode.FLIGHT_NOT_FOUND,
                    f"Flight release {release_id} is not registered",
                )
            return self._build_stats(slot)

    def list_flight_ids(self) -> List[str]:
        with self._lock:
            return sorted(self._slots.keys())

    def snapshot_metrics(self) -> Dict[str, object]:
        with self._lock:
            return {
                "active_flights": sum(1 for s in self._slots.values() if not s.closed),
                "total_flights": len(self._slots),
                "total_buffered_bytes": self._total_buffered,
                "peak_total_buffered_bytes": self._peak_total_buffered,
                "max_total_bytes": self._policy.max_total_bytes,
                "global_watermark": self._global_watermark.value,
                "global_backpressure_events": self._global_backpressure_events,
            }

    def _update_watermarks(self, slot: _FlightSlot) -> None:
        prev_flight = slot.watermark
        if slot.ring.size >= self._policy.max_flight_bytes:
            slot.watermark = WatermarkState.SATURATED
        elif slot.ring.size >= self._policy.flight_high_bytes:
            slot.watermark = WatermarkState.HIGH_PRESSURE
        elif slot.ring.size <= self._policy.flight_low_bytes:
            slot.watermark = WatermarkState.NORMAL

        if prev_flight == WatermarkState.NORMAL and slot.watermark != WatermarkState.NORMAL:
            slot.backpressure_events += 1

        prev_global = self._global_watermark
        if self._total_buffered >= self._policy.max_total_bytes:
            self._global_watermark = WatermarkState.SATURATED
        elif self._total_buffered >= self._policy.total_high_bytes:
            self._global_watermark = WatermarkState.HIGH_PRESSURE
        elif self._total_buffered <= self._policy.total_low_bytes:
            self._global_watermark = WatermarkState.NORMAL

        if (
            prev_global == WatermarkState.NORMAL
            and self._global_watermark != WatermarkState.NORMAL
        ):
            self._global_backpressure_events += 1

    def _effective_watermark(self, slot: _FlightSlot) -> WatermarkState:
        order = {
            WatermarkState.NORMAL: 0,
            WatermarkState.HIGH_PRESSURE: 1,
            WatermarkState.SATURATED: 2,
        }
        return (
            slot.watermark
            if order[slot.watermark] >= order[self._global_watermark]
            else self._global_watermark
        )

    def _is_pressure(self, slot: _FlightSlot) -> bool:
        return self._effective_watermark(slot) != WatermarkState.NORMAL

    def _build_stats(self, slot: _FlightSlot) -> FlightBufferStats:
        return FlightBufferStats(
            release_id=slot.release_id,
            buffered_bytes=slot.ring.size,
            capacity_bytes=slot.ring.capacity,
            total_ingested_bytes=slot.total_ingested_bytes,
            total_drained_bytes=slot.total_drained_bytes,
            peak_buffered_bytes=slot.peak_buffered_bytes,
            chunks_accepted=slot.chunks_accepted,
            backpressure_events=slot.backpressure_events,
            rejected_pushes=slot.rejected_pushes,
            eof_received=slot.eof_received,
            watermark=self._effective_watermark(slot),
        )
