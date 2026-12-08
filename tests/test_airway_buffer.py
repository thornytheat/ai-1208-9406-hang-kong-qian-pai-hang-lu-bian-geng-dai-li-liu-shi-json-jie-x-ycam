import unittest

from flight_dispatch_stream.airway_buffer import (
    AirwayBufferError,
    BoundedByteRing,
    BufferErrorCode,
    BufferPolicy,
    FlightAirwayBuffer,
    WatermarkState,
)


class TestAirwayBuffer(unittest.TestCase):
    def test_ring_wraparound_preserves_exact_byte_order(self) -> None:
        ring = BoundedByteRing(capacity=10)
        self.assertEqual(ring.write(b"ABCDEFGH"), 8)
        self.assertEqual(ring.read(5), b"ABCDE")
        self.assertEqual(ring.write(b"123456"), 6)
        self.assertEqual(ring.size, 9)
        self.assertEqual(ring.peek(4), b"FGH1")
        self.assertEqual(ring.read(), b"FGH123456")
        self.assertEqual(ring.size, 0)

    def test_ring_overflow_raises_typed_error(self) -> None:
        ring = BoundedByteRing(capacity=8)
        ring.write(b"12345")
        with self.assertRaises(AirwayBufferError) as ctx:
            ring.write(b"6789")
        self.assertEqual(ctx.exception.error_code, BufferErrorCode.BUFFER_OVERFLOW)
        self.assertEqual(ring.size, 5)

    def test_hysteresis_high_and_low_watermarks(self) -> None:
        policy = BufferPolicy(
            max_flight_bytes=100,
            max_total_bytes=400,
            high_watermark_ratio=0.75,
            low_watermark_ratio=0.40,
        )
        buf = FlightAirwayBuffer(policy)
        r1 = buf.push_chunk("REL-01", b"x" * 70)
        self.assertTrue(r1.accepted)
        self.assertEqual(r1.watermark, WatermarkState.NORMAL)
        self.assertFalse(r1.backpressure_active)

        r2 = buf.push_chunk("REL-01", b"y" * 10)
        self.assertTrue(r2.accepted)
        self.assertEqual(r2.watermark, WatermarkState.HIGH_PRESSURE)
        self.assertTrue(r2.backpressure_active)

        # Draining to 50 bytes stays in HIGH_PRESSURE (above low watermark 40)
        drained, eof = buf.drain_bytes("REL-01", 30)
        self.assertEqual(len(drained), 30)
        self.assertFalse(eof)
        self.assertEqual(buf.get_flight_stats("REL-01").watermark, WatermarkState.HIGH_PRESSURE)

        # Draining below 40 bytes clears backpressure
        buf.drain_bytes("REL-01", 15)
        self.assertEqual(buf.get_flight_stats("REL-01").watermark, WatermarkState.NORMAL)

    def test_reject_on_backpressure_and_overflow_bounds_memory(self) -> None:
        policy = BufferPolicy(
            max_flight_bytes=64,
            max_total_bytes=96,
            high_watermark_ratio=0.75,
            low_watermark_ratio=0.25,
        )
        buf = FlightAirwayBuffer(policy)
        buf.push_chunk("REL-A", b"a" * 50)
        bp_receipt = buf.push_chunk("REL-A", b"b" * 4, reject_on_backpressure=True)
        self.assertFalse(bp_receipt.accepted)
        self.assertEqual(bp_receipt.error_code, BufferErrorCode.BACKPRESSURE_ACTIVE)

        # Second flight hits global total budget (50 + 50 > 96)
        ov_receipt = buf.push_chunk("REL-B", b"c" * 50)
        self.assertFalse(ov_receipt.accepted)
        self.assertEqual(ov_receipt.error_code, BufferErrorCode.BUFFER_OVERFLOW)
        self.assertLessEqual(buf.snapshot_metrics()["total_buffered_bytes"], 96)

    def test_close_flight_releases_buffered_quota_and_blocks_pushes(self) -> None:
        buf = FlightAirwayBuffer(BufferPolicy(max_flight_bytes=64, max_total_bytes=128))
        buf.push_chunk("REL-C", b"z" * 40)
        self.assertEqual(buf.snapshot_metrics()["total_buffered_bytes"], 40)
        stats = buf.close_flight("REL-C", drop_buffered=True)
        self.assertEqual(stats.buffered_bytes, 0)
        self.assertEqual(buf.snapshot_metrics()["total_buffered_bytes"], 0)
        closed_rec = buf.push_chunk("REL-C", b"more")
        self.assertFalse(closed_rec.accepted)
        self.assertEqual(closed_rec.error_code, BufferErrorCode.STREAM_CLOSED)

    def test_eof_signaled_only_after_ring_fully_drained(self) -> None:
        buf = FlightAirwayBuffer(BufferPolicy(max_flight_bytes=64, max_total_bytes=128))
        buf.push_chunk("REL-EOF", b"0123456789", is_eof=True)
        first, eof1 = buf.drain_bytes("REL-EOF", 4)
        self.assertEqual(first, b"0123")
        self.assertFalse(eof1)
        rest, eof2 = buf.drain_bytes("REL-EOF", 10)
        self.assertEqual(rest, b"456789")
        self.assertTrue(eof2)


if __name__ == "__main__":
    unittest.main()
