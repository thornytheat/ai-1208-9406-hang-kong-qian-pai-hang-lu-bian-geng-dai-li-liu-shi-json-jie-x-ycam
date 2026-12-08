import json
import unittest

from flight_dispatch_stream.equivalence_lab import (
    EquivalenceLab,
    build_sample_frame_dict,
)


class TestEquivalenceLab(unittest.TestCase):
    def test_one_byte_random_chunk_whole_buffer_equivalence_with_bom_and_chinese(self) -> None:
        lab = EquivalenceLab()
        f1 = build_sample_frame_dict(1, reason='备降场"杭州萧山"绕飞\\u5907\\u9009🛫')
        f2 = build_sample_frame_dict(2, alternate_icao="ZSPD", alternate_name="上海浦东国际机场备降场")
        stream = b"\xef\xbb\xbf" + (
            json.dumps(f1, ensure_ascii=False) + "\n" + json.dumps(f2, ensure_ascii=False) + "\n"
        ).encode("utf-8")

        report = lab.verify_chunk_equivalence(stream, seed=7, random_trials=4)
        self.assertTrue(report.passed, msg=str(report.mismatches))
        self.assertEqual(report.approved_count, 2)
        self.assertEqual(report.rejected_count, 0)
        self.assertEqual(report.final_byte_offset, len(stream))

    def test_equivalence_preserved_across_malformed_and_invalid_utf8_resync(self) -> None:
        lab = EquivalenceLab()
        valid = (json.dumps(build_sample_frame_dict(10), ensure_ascii=False) + "\n").encode("utf-8")
        malformed = b'{"amendment_id": "BAD", "leg_amendment": {oops}}\n'
        bad_utf8 = b'{"amendment_id": "U-\xff\xfe-BAD"}\n'
        payload = malformed + valid + bad_utf8 + valid

        report = lab.verify_chunk_equivalence(payload, seed=19, random_trials=3)
        self.assertTrue(report.passed, msg=str(report.mismatches))
        self.assertEqual(report.approved_count, 2)
        self.assertEqual(report.rejected_count, 2)

    def test_equivalence_preserved_with_truncated_eof_tail(self) -> None:
        lab = EquivalenceLab()
        valid = (json.dumps(build_sample_frame_dict(3), ensure_ascii=False) + "\n").encode("utf-8")
        truncated = valid[:-21]
        report = lab.verify_chunk_equivalence(valid + truncated, seed=101, random_trials=3)
        self.assertTrue(report.passed, msg=str(report.mismatches))
        self.assertEqual(report.approved_count, 1)
        self.assertEqual(report.rejected_count, 1)

    def test_benchmark_reports_positive_throughput_p95_and_bounded_memory(self) -> None:
        lab = EquivalenceLab()
        bench = lab.run_benchmark(items=200, chunk_size=128)
        self.assertEqual(bench.items, 200)
        self.assertEqual(bench.approved_count, 200)
        self.assertEqual(bench.rejected_count, 0)
        self.assertGreater(bench.items_per_sec, 0.0)
        self.assertGreaterEqual(bench.p95_us, bench.p50_us)
        self.assertGreater(bench.peak_memory_bytes, 0)
        self.assertLess(bench.peak_memory_bytes, 32 * 1024 * 1024)

    def test_adversarial_fuzzer_covers_multiple_error_codes_with_full_equivalence(self) -> None:
        lab = EquivalenceLab()
        fuzz = lab.run_adversarial_fuzz(seed=42, trials=8)
        self.assertTrue(fuzz.all_equivalent, msg=str(fuzz.failures))
        self.assertGreater(fuzz.total_valid_recovered, 0)
        self.assertGreater(fuzz.total_quarantined, 0)
        self.assertIn("MALFORMED_JSON", fuzz.error_code_histogram)
        self.assertIn("INSUFFICIENT_FUEL_MARGIN", fuzz.error_code_histogram)
        self.assertIn("STALE_POLICY_VERSION", fuzz.error_code_histogram)
        self.assertIn("INVALID_UTF8", fuzz.error_code_histogram)

    def test_pipeline_trace_records_bom_and_resync_metrics(self) -> None:
        lab = EquivalenceLab()
        valid = (json.dumps(build_sample_frame_dict(8), ensure_ascii=False) + "\n").encode("utf-8")
        payload = b"\xef\xbb\xbf" + b'{"broken": [1, 2}\n' + valid
        trace = lab.run_pipeline(payload, [1], mode_name="one_byte_bom")
        self.assertTrue(trace.bom_detected)
        self.assertEqual(trace.resync_events, 1)
        self.assertEqual(len(trace.approved), 1)
        self.assertEqual(len(trace.rejected), 1)


if __name__ == "__main__":
    unittest.main()
