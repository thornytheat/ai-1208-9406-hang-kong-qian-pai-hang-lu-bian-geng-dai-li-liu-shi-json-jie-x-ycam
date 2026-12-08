"""Performance guard rails: latency and peak memory must not exceed the recorded baseline.

Baselines were captured on this environment before the acceptance-boundary change
(``cli bench --items 1500 --chunk-size 256``): p95 ≈ 1972 us, tracemalloc peak ≈ 98852 bytes.
A 25% tolerance band absorbs machine jitter while still catching algorithmic regressions
(the pipeline remains single-pass O(N) with bounded per-frame state).
"""

import unittest

from flight_dispatch_stream.equivalence_lab import EquivalenceLab

ITEMS = 1500
CHUNK_SIZE = 256
BASELINE_P95_US = 1972.37
BASELINE_PEAK_MEMORY_BYTES = 98_852
TOLERANCE = 1.25


class TestPerformanceBaseline(unittest.TestCase):
    def test_latency_and_peak_memory_within_baseline_band(self) -> None:
        report = EquivalenceLab().run_benchmark(items=ITEMS, chunk_size=CHUNK_SIZE)
        self.assertEqual(report.items, ITEMS)
        self.assertGreater(report.items_per_sec, 0.0)
        self.assertLessEqual(
            report.p95_us,
            BASELINE_P95_US * TOLERANCE,
            f"p95 {report.p95_us}us exceeds baseline band {BASELINE_P95_US * TOLERANCE:.1f}us",
        )
        self.assertLessEqual(
            report.peak_memory_bytes,
            BASELINE_PEAK_MEMORY_BYTES * TOLERANCE,
            f"peak memory {report.peak_memory_bytes} exceeds baseline band",
        )

    def test_linear_scaling_stays_near_linear(self) -> None:
        lab = EquivalenceLab()
        small = lab.run_benchmark(items=400, chunk_size=CHUNK_SIZE)
        large = lab.run_benchmark(items=800, chunk_size=CHUNK_SIZE)
        ratio = large.elapsed_ms / small.elapsed_ms
        # Doubling the workload should roughly double (not quadratically grow) the elapsed time.
        self.assertGreater(ratio, 1.2)
        self.assertLess(ratio, 3.0)
        # Memory peak must stay bounded regardless of item count.
        self.assertLessEqual(large.peak_memory_bytes, BASELINE_PEAK_MEMORY_BYTES * TOLERANCE)


if __name__ == "__main__":
    unittest.main()
