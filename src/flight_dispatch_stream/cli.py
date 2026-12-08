import argparse
import json
from pathlib import Path
import sys
import tempfile
from typing import Any, Dict, List, Optional

from flight_dispatch_stream.equivalence_lab import (
    EquivalenceLab,
    build_sample_frame_dict,
)
from flight_dispatch_stream.runtime import FlightDispatchRuntime
from flight_dispatch_stream.server import create_http_server


def run_demo() -> Dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="fds_demo_") as tmp_dir:
        runtime = FlightDispatchRuntime(data_dir=Path(tmp_dir))
        try:
            rel = runtime.create_release(
                release_id="REL-DEMO-CA1831",
                flight_no="CA1831",
                aircraft_type="A320NEO",
                dispatcher_id="DISP-PEK-07",
            )
            frame1 = build_sample_frame_dict(1, flight_no="CA1831", policy_version=rel.bound_policy_version)
            raw1 = b"\xef\xbb\xbf" + (json.dumps(frame1, ensure_ascii=False) + "\n").encode("utf-8")

            split_at = len(raw1) // 2
            res_part1 = runtime.ingest_chunk(rel.release_id, raw1[:split_at])
            res_part2 = runtime.ingest_chunk(rel.release_id, raw1[split_at:])

            low_fuel = build_sample_frame_dict(
                2, flight_no="CA1831", policy_version=rel.bound_policy_version, block_fuel_kg=6400.0
            )
            bad_then_good = (
                b'{"amendment_id": "BROKEN", "waypoints": [bad]}\n'
                + (json.dumps(low_fuel, ensure_ascii=False) + "\n").encode("utf-8")
            )
            res_mixed = runtime.ingest_chunk(rel.release_id, bad_then_good)

            policy_v2, upgraded = runtime.publish_fuel_policy(
                aircraft_type="A320NEO",
                min_contingency_ratio=0.05,
                min_final_reserve_kg=1200.0,
                min_extra_margin_kg=350.0,
                max_block_fuel_kg=19500.0,
                min_runway_length_m=3000,
                updated_by="weather_desk",
                upgrade_active_releases=True,
            )

            stale_frame = build_sample_frame_dict(3, flight_no="CA1831", policy_version=1)
            valid_v2 = build_sample_frame_dict(
                4,
                flight_no="CA1831",
                policy_version=policy_v2.policy_version,
                block_fuel_kg=8850.0,
                alternate_icao="ZSPD",
                alternate_name="上海浦东国际机场备降场",
            )
            valid_v2["leg_amendment"]["final_reserve_kg"] = 1260.0
            stream_v2 = (
                json.dumps(stale_frame, ensure_ascii=False)
                + "\n"
                + json.dumps(valid_v2, ensure_ascii=False)
                + "\n"
                + json.dumps(valid_v2, ensure_ascii=False)
                + "\n"
            ).encode("utf-8")
            res_v2 = runtime.ingest_chunk(rel.release_id, stream_v2, is_eof=True)
            report = runtime.get_release_report(rel.release_id)
            return {
                "command": "demo",
                "status": "ok",
                "release_id": rel.release_id,
                "partial_chunk_buffered": res_part1.buffered_partial_frame,
                "first_frame_committed": len(res_part2.committed),
                "mixed_quarantined_codes": [q.code.value for q in res_mixed.quarantined],
                "upgraded_policy_version": policy_v2.policy_version,
                "upgraded_releases": upgraded,
                "v2_committed_count": len(res_v2.committed),
                "v2_idempotent_hits": sum(1 for c in res_v2.committed if c.idempotent_hit),
                "v2_quarantined_codes": [q.code.value for q in res_v2.quarantined],
                "total_committed_amendments": len(report["amendments"]),
                "total_quarantined_frames": len(report["quarantined"]),
                "final_byte_offset": report["release"]["last_byte_offset"],
                "final_codepoint_offset": report["release"]["last_codepoint_offset"],
            }
        finally:
            runtime.close()


def run_bench(items: int, chunk_size: int) -> Dict[str, Any]:
    lab = EquivalenceLab()
    res = lab.run_benchmark(items=items, chunk_size=chunk_size)
    return {
        "command": "bench",
        "status": "ok",
        "items": res.items,
        "chunk_size": res.chunk_size,
        "total_bytes": res.total_bytes,
        "elapsed_ms": res.elapsed_ms,
        "items_per_sec": res.items_per_sec,
        "mb_per_sec": res.mb_per_sec,
        "p50_us": res.p50_us,
        "p95_us": res.p95_us,
        "p99_us": res.p99_us,
        "peak_memory_bytes": res.peak_memory_bytes,
        "approved_count": res.approved_count,
        "rejected_count": res.rejected_count,
        "linear_scaling_ratio": res.linear_scaling_ratio,
    }


def run_fuzz(seed: int, trials: int) -> Dict[str, Any]:
    lab = EquivalenceLab()
    res = lab.run_adversarial_fuzz(seed=seed, trials=trials)
    return {
        "command": "fuzz",
        "status": "ok" if res.all_equivalent else "failed",
        "seed": res.seed,
        "cases_executed": res.cases_executed,
        "all_equivalent": res.all_equivalent,
        "total_valid_recovered": res.total_valid_recovered,
        "total_quarantined": res.total_quarantined,
        "error_code_histogram": res.error_code_histogram,
        "failures": res.failures,
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="flight_dispatch_stream",
        description="Aviation flight dispatch streaming JSON parser and fuel margin verifier",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run end-to-end streaming dispatch workflow demo")

    p_bench = sub.add_parser("bench", help="Run throughput, P95 latency, and tracemalloc benchmark")
    p_bench.add_argument("--items", type=int, default=1500, help="Number of JSON frames to process")
    p_bench.add_argument("--chunk-size", type=int, default=256, help="Chunk size in bytes")

    p_fuzz = sub.add_parser("fuzz", help="Run chunk-boundary equivalence and malformed stream fuzzer")
    p_fuzz.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed")
    p_fuzz.add_argument("--trials", type=int, default=10, help="Number of adversarial fuzz cases")

    p_serve = sub.add_parser("serve", help="Run HTTP API server")
    p_serve.add_argument("--host", type=str, default="0.0.0.0", help="Bind host")
    p_serve.add_argument("--port", type=int, default=8000, help="Bind port")
    p_serve.add_argument("--data-dir", type=str, default=None, help="Writable SQLite WAL data dir")
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "demo":
        print(json.dumps(run_demo(), ensure_ascii=False, indent=2))
        return 0
    if args.command == "bench":
        print(json.dumps(run_bench(args.items, args.chunk_size), ensure_ascii=False, indent=2))
        return 0
    if args.command == "fuzz":
        result = run_fuzz(args.seed, args.trials)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result["all_equivalent"] else 1
    if args.command == "serve":
        runtime = FlightDispatchRuntime(data_dir=args.data_dir)
        server = create_http_server(runtime, host=args.host, port=args.port)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.server_close()
            runtime.close()
        return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())
