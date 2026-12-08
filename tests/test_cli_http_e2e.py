import base64
import io
import json
from pathlib import Path
import tempfile
import threading
import unittest
from contextlib import redirect_stdout
from urllib import error as url_error
from urllib import request as url_request

from flight_dispatch_stream.cli import main as cli_main
from flight_dispatch_stream.equivalence_lab import build_sample_frame_dict
from flight_dispatch_stream.runtime import FlightDispatchRuntime
from flight_dispatch_stream.server import create_http_server


class TestCliAndHttpE2E(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="fds_e2e_")
        self.runtime = FlightDispatchRuntime(data_dir=Path(self._tmp.name))
        self.server = create_http_server(self.runtime, host="127.0.0.1", port=0)
        self.port = self.server.server_address[1]
        self.base_url = f"http://127.0.0.1:{self.port}"
        self._thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self._thread.start()

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self._thread.join(timeout=3)
        self.runtime.close()
        self._tmp.cleanup()

    def _http_json(self, method: str, path: str, body: dict | None = None):
        data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
        headers = {"Content-Type": "application/json"} if data is not None else {}
        req = url_request.Request(f"{self.base_url}{path}", data=data, headers=headers, method=method)
        try:
            with url_request.urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except url_error.HTTPError as exc:
            return exc.code, json.loads(exc.read().decode("utf-8"))

    def test_healthz_and_routes_endpoints(self) -> None:
        status_h, health = self._http_json("GET", "/healthz")
        self.assertEqual(status_h, 200)
        self.assertEqual(health["status"], "ok")
        self.assertEqual(health["journal_mode"], "wal")

        status_r, routes = self._http_json("GET", "/routes")
        self.assertEqual(status_r, 200)
        paths = {item["path"] for item in routes["routes"]}
        self.assertIn("/api/v1/releases", paths)
        self.assertIn("/api/v1/releases/<id>/chunks", paths)
        self.assertIn("/api/v1/releases/<id>/amendments", paths)
        self.assertIn("/api/v1/fuel-policies", paths)

    def test_http_chunked_utf8_stream_and_amendments_query(self) -> None:
        st, created = self._http_json(
            "POST",
            "/api/v1/releases",
            {"release_id": "REL-HTTP-1", "flight_no": "CA1831", "aircraft_type": "A320NEO"},
        )
        self.assertEqual(st, 201)
        self.assertEqual(created["bound_policy_version"], 1)

        frame = build_sample_frame_dict(1, flight_no="CA1831", policy_version=1)
        raw = b"\xef\xbb\xbf" + (json.dumps(frame, ensure_ascii=False) + "\n").encode("utf-8")
        # Split deliberately in the middle of a multi-byte Chinese character!
        cut = raw.index("杭州".encode("utf-8")) + 2

        st1, res1 = self._http_json(
            "POST",
            "/api/v1/releases/REL-HTTP-1/chunks",
            {"chunk_b64": base64.b64encode(raw[:cut]).decode("ascii"), "eof": False},
        )
        self.assertEqual(st1, 200)
        self.assertTrue(res1["buffered_partial_frame"])
        self.assertEqual(len(res1["committed"]), 0)

        st2, res2 = self._http_json(
            "POST",
            "/api/v1/releases/REL-HTTP-1/chunks",
            {"chunk_b64": base64.b64encode(raw[cut:]).decode("ascii"), "eof": True},
        )
        self.assertEqual(st2, 200)
        self.assertFalse(res2["buffered_partial_frame"])
        self.assertEqual(len(res2["committed"]), 1)

        st3, report = self._http_json("GET", "/api/v1/releases/REL-HTTP-1/amendments")
        self.assertEqual(st3, 200)
        self.assertEqual(len(report["amendments"]), 1)
        self.assertEqual(report["amendments"][0]["payload"]["alternate"]["name"], "杭州萧山国际机场备降场")

    def test_http_policy_publish_pins_acceptance_boundary_and_blocks_new_releases(self) -> None:
        # In-flight release accepted before the upgrade.
        self._http_json(
            "POST",
            "/api/v1/releases",
            {"release_id": "REL-HTTP-POL", "flight_no": "CA1831", "aircraft_type": "A320NEO"},
        )
        st_p, pol_res = self._http_json(
            "POST",
            "/api/v1/fuel-policies",
            {
                "aircraft_type": "A320NEO",
                "min_contingency_ratio": 0.05,
                "min_final_reserve_kg": 1200.0,
                "min_extra_margin_kg": 350.0,
                "max_block_fuel_kg": 19500.0,
                "min_runway_length_m": 3000,
                "updated_by": "ops_weather",
            },
        )
        self.assertEqual(st_p, 201)
        self.assertEqual(pol_res["policy"]["policy_version"], 2)
        # Default: already-accepted in-flight releases are NOT rebound.
        self.assertEqual(pol_res["upgraded_releases"], [])

        # The pre-upgrade release keeps adjudicating under v1: a v1 frame still commits.
        old_frame = build_sample_frame_dict(1, flight_no="CA1831", policy_version=1)
        st_old, old_res = self._http_json(
            "POST",
            "/api/v1/releases/REL-HTTP-POL/chunks",
            {"chunk_text": json.dumps(old_frame, ensure_ascii=False) + "\n", "eof": True},
        )
        self.assertEqual(st_old, 200)
        self.assertEqual(len(old_res["committed"]), 1)
        self.assertEqual(old_res["bound_policy_version"], 1)

        # A release accepted AFTER the publish binds v2 and sub-standard fuel is blocked at once.
        st_new, created_new = self._http_json(
            "POST",
            "/api/v1/releases",
            {"release_id": "REL-HTTP-NEW", "flight_no": "CA2208", "aircraft_type": "A320NEO"},
        )
        self.assertEqual(st_new, 201)
        self.assertEqual(created_new["bound_policy_version"], 2)
        stale = build_sample_frame_dict(1, flight_no="CA2208", policy_version=1)
        st_c, ch_res = self._http_json(
            "POST",
            "/api/v1/releases/REL-HTTP-NEW/chunks",
            {"chunk_text": json.dumps(stale, ensure_ascii=False) + "\n", "eof": False},
        )
        self.assertEqual(st_c, 200)
        self.assertEqual(len(ch_res["committed"]), 0)
        self.assertEqual(ch_res["quarantined"][0]["code"], "STALE_POLICY_VERSION")

    def test_http_explicit_policy_upgrade_then_stale_legs_blocked(self) -> None:
        self._http_json(
            "POST",
            "/api/v1/releases",
            {"release_id": "REL-HTTP-UPG", "flight_no": "CA1831", "aircraft_type": "A320NEO"},
        )
        st_p, pol_res = self._http_json(
            "POST",
            "/api/v1/fuel-policies",
            {
                "aircraft_type": "A320NEO",
                "min_contingency_ratio": 0.05,
                "min_final_reserve_kg": 1200.0,
                "min_extra_margin_kg": 350.0,
                "max_block_fuel_kg": 19500.0,
                "min_runway_length_m": 3000,
                "updated_by": "ops_weather",
                "upgrade_active_releases": True,
            },
        )
        self.assertEqual(st_p, 201)
        self.assertIn("REL-HTTP-UPG", pol_res["upgraded_releases"])

        stale = build_sample_frame_dict(1, flight_no="CA1831", policy_version=1)
        st_c, ch_res = self._http_json(
            "POST",
            "/api/v1/releases/REL-HTTP-UPG/chunks",
            {"chunk_text": json.dumps(stale, ensure_ascii=False) + "\n", "eof": False},
        )
        self.assertEqual(st_c, 200)
        self.assertEqual(len(ch_res["committed"]), 0)
        self.assertEqual(ch_res["quarantined"][0]["code"], "STALE_POLICY_VERSION")

    def test_http_abort_release_rolls_back_and_blocks_subsequent_chunks(self) -> None:
        self._http_json(
            "POST",
            "/api/v1/releases",
            {"release_id": "REL-HTTP-ABORT", "flight_no": "CA1831", "aircraft_type": "A320NEO"},
        )
        frame = build_sample_frame_dict(1, flight_no="CA1831", policy_version=1)
        self._http_json(
            "POST",
            "/api/v1/releases/REL-HTTP-ABORT/chunks",
            {"chunk_text": json.dumps(frame, ensure_ascii=False) + "\n"},
        )
        st_ab, ab_res = self._http_json(
            "POST",
            "/api/v1/releases/REL-HTTP-ABORT/abort",
            {"reason": "runway_closure"},
        )
        self.assertEqual(st_ab, 200)
        self.assertEqual(ab_res["status"], "ABORTED")
        self.assertEqual(ab_res["rolled_back_amendments"], 1)

        st_after, after_res = self._http_json(
            "POST",
            "/api/v1/releases/REL-HTTP-ABORT/chunks",
            {"chunk_text": json.dumps(frame, ensure_ascii=False) + "\n"},
        )
        self.assertEqual(st_after, 409)
        self.assertEqual(after_res["quarantined"][0]["code"], "RELEASE_ABORTED")

    def test_cli_demo_and_fuzz_produce_valid_json(self) -> None:
        buf_demo = io.StringIO()
        with redirect_stdout(buf_demo):
            rc_demo = cli_main(["demo"])
        self.assertEqual(rc_demo, 0)
        demo_out = json.loads(buf_demo.getvalue())
        self.assertEqual(demo_out["status"], "ok")
        self.assertTrue(demo_out["partial_chunk_buffered"])
        self.assertEqual(demo_out["auto_upgraded_releases"], [])
        self.assertTrue(demo_out["in_flight_binding_unchanged"])
        self.assertTrue(demo_out["replay_idempotent_hit"])
        self.assertTrue(demo_out["replay_receipt_revision_matches"])
        self.assertEqual(demo_out["new_release_bound_version"], 2)
        self.assertIn("INSUFFICIENT_FUEL_MARGIN", demo_out["new_release_rejected_codes"])
        self.assertEqual(demo_out["new_release_committed"], 1)
        self.assertIn("REL-DEMO-CA1831", demo_out["explicitly_upgraded_releases"])
        self.assertIn("STALE_POLICY_VERSION", demo_out["stale_after_rebind_codes"])

        buf_fuzz = io.StringIO()
        with redirect_stdout(buf_fuzz):
            rc_fuzz = cli_main(["fuzz", "--seed", "11", "--trials", "6"])
        self.assertEqual(rc_fuzz, 0)
        fuzz_out = json.loads(buf_fuzz.getvalue())
        self.assertTrue(fuzz_out["all_equivalent"])

    def test_cli_bench_outputs_throughput_and_peak_memory(self) -> None:
        buf_bench = io.StringIO()
        with redirect_stdout(buf_bench):
            rc_bench = cli_main(["bench", "--items", "120", "--chunk-size", "128"])
        self.assertEqual(rc_bench, 0)
        bench_out = json.loads(buf_bench.getvalue())
        self.assertEqual(bench_out["status"], "ok")
        self.assertEqual(bench_out["items"], 120)
        self.assertGreater(bench_out["items_per_sec"], 0.0)
        self.assertGreater(bench_out["peak_memory_bytes"], 0)


if __name__ == "__main__":
    unittest.main()
