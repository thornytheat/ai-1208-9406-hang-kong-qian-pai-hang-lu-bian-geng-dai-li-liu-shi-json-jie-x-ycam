import json
import random
import time
import tracemalloc
from typing import Any, Dict, List, Optional, Sequence, Tuple

from flight_dispatch_stream.airway_buffer import BufferPolicy, FlightAirwayBuffer
from flight_dispatch_stream.dispatch_store import (
    FlightReleaseRecord,
    FuelPolicyRecord,
    ReleaseStatus,
)
from flight_dispatch_stream.equivalence_lab.contracts import (
    BenchmarkReport,
    EquivalenceReport,
    FuzzReport,
    PipelineTrace,
    SignatureRecord,
)
from flight_dispatch_stream.fuel_margin import (
    FuelDecisionKind,
    FuelMarginEngine,
    FuelViolationCode,
)
from flight_dispatch_stream.json_cursor import CursorConfig, StreamingJsonCursor
from flight_dispatch_stream.rejected_legs import (
    QuarantinePolicy,
    RejectedLegQuarantine,
    RejectionCode,
)
from flight_dispatch_stream.reroute_fsm import (
    FsmErrorCode,
    FsmEventKind,
    RerouteProtocolFsm,
)
from flight_dispatch_stream.stream_utf8 import (
    IncrementalUtf8Decoder,
    Utf8ErrorMode,
)


def build_sample_frame_dict(
    index: int,
    flight_no: str = "CA1831",
    policy_version: int = 1,
    block_fuel_kg: float = 8450.0,
    alternate_icao: str = "ZSHC",
    alternate_name: str = "杭州萧山国际机场备降场",
    reason: Optional[str] = None,
) -> Dict[str, Any]:
    msg = reason if reason is not None else (
        f'航段#{index}绕飞雷雨，执行"东线改航"并核验备降场\U0001f6eb'
    )
    return {
        "amendment_id": f"AMD-{flight_no}-{index:05d}",
        "flight_no": flight_no,
        "policy_version": policy_version,
        "leg_amendment": {
            "origin": "ZBAA",
            "destination": "ZSSS",
            "flight_level": 351 if index % 2 == 0 else 331,
            "trip_fuel_kg": 4850.0 + (index % 7) * 15.0,
            "contingency_fuel_kg": 295.0,
            "alternate_fuel_kg": 1450.0,
            "final_reserve_kg": 1150.0,
            "taxi_fuel_kg": 220.0,
            "block_fuel_kg": block_fuel_kg,
            "reason": msg,
        },
        "waypoints": [
            {"code": "PANKI", "lat": 38.45, "lon": 117.12, "fl": 351, "eto_min": 28},
            {"code": "DOGAR", "lat": 35.10, "lon": 119.34, "fl": 351, "eto_min": 64},
            {"code": "SASAN", "lat": 31.82, "lon": 121.05, "fl": 290, "eto_min": 98},
        ],
        "alternate": {
            "icao": alternate_icao,
            "name": alternate_name,
            "min_weather_ok": True,
            "runway_length_m": 3600,
        },
    }


def _default_policy(policy_version: int = 1) -> FuelPolicyRecord:
    return FuelPolicyRecord(
        aircraft_type="A320NEO",
        policy_version=policy_version,
        min_contingency_ratio=0.05,
        min_final_reserve_kg=1100.0,
        min_extra_margin_kg=250.0,
        max_block_fuel_kg=19500.0,
        min_runway_length_m=2800,
        updated_by="lab",
        created_at="2026-12-08T00:00:00.000+00:00",
    )


def _map_fsm_error(code: Optional[FsmErrorCode]) -> RejectionCode:
    if code == FsmErrorCode.DEPTH_LIMIT_EXCEEDED:
        return RejectionCode.DEPTH_LIMIT_EXCEEDED
    if code == FsmErrorCode.TOKEN_LIMIT_EXCEEDED:
        return RejectionCode.TOKEN_LIMIT_EXCEEDED
    if code == FsmErrorCode.TRUNCATED_EOF:
        return RejectionCode.TRUNCATED_EOF
    if code == FsmErrorCode.SCHEMA_VIOLATION:
        return RejectionCode.SCHEMA_VIOLATION
    if code == FsmErrorCode.INVALID_WAYPOINT_OR_ICAO:
        return RejectionCode.INVALID_WAYPOINT_OR_ICAO
    if code == FsmErrorCode.STALE_POLICY_VERSION:
        return RejectionCode.STALE_POLICY_VERSION
    if code == FsmErrorCode.RELEASE_ABORTED:
        return RejectionCode.RELEASE_ABORTED
    return RejectionCode.MALFORMED_JSON


def _slice_bytes(stream_bytes: bytes, chunk_sizes: Sequence[int]) -> List[bytes]:
    if not stream_bytes:
        return []
    chunks: List[bytes] = []
    pos = 0
    total = len(stream_bytes)
    idx = 0
    while pos < total:
        size = max(1, chunk_sizes[idx % len(chunk_sizes)])
        chunks.append(stream_bytes[pos : pos + size])
        pos += size
        idx += 1
    return chunks


def _percentile(sorted_vals: Sequence[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    rank = (len(sorted_vals) - 1) * pct
    low = int(rank)
    high = min(len(sorted_vals) - 1, low + 1)
    frac = rank - low
    return sorted_vals[low] * (1.0 - frac) + sorted_vals[high] * frac


class EquivalenceLab:
    """Chunk-boundary equivalence verifier, performance benchmark runner, and adversarial fuzzer."""

    def __init__(
        self,
        max_depth: int = 12,
        max_token_bytes: int = 16384,
    ) -> None:
        self._max_depth = max_depth
        self._max_token_bytes = max_token_bytes

    def run_pipeline(
        self,
        stream_bytes: bytes,
        chunk_sizes: Sequence[int],
        mode_name: str,
        policy: Optional[FuelPolicyRecord] = None,
        flight_no: str = "CA1831",
        release_id: str = "REL-LAB-001",
    ) -> PipelineTrace:
        active_policy = policy or _default_policy(1)
        release = FlightReleaseRecord(
            release_id=release_id,
            flight_no=flight_no,
            aircraft_type=active_policy.aircraft_type,
            dispatcher_id="LAB-DISP",
            bound_policy_version=active_policy.policy_version,
            revision=1,
            status=ReleaseStatus.ACTIVE,
            last_byte_offset=0,
            last_codepoint_offset=0,
            updated_at="2026-12-08T00:00:00.000+00:00",
        )
        max_flight = max(65536, len(stream_bytes) + 1024)
        buf = FlightAirwayBuffer(
            BufferPolicy(max_flight_bytes=max_flight, max_total_bytes=max_flight * 2)
        )
        buf.register_flight(release_id)
        decoder = IncrementalUtf8Decoder(strip_bom=True, error_mode=Utf8ErrorMode.COLLECT)
        cursor = StreamingJsonCursor(
            CursorConfig(max_depth=self._max_depth, max_token_bytes=self._max_token_bytes)
        )
        fsm = RerouteProtocolFsm(
            max_depth=self._max_depth,
            bound_flight_no=flight_no,
            bound_policy_version=active_policy.policy_version,
            release_revision=1,
            release_status=ReleaseStatus.ACTIVE,
        )
        fuel_engine = FuelMarginEngine()
        fuel_engine.bind_release(release, active_policy)
        quarantine = RejectedLegQuarantine(QuarantinePolicy(max_entries_per_release=1024))

        approved: List[SignatureRecord] = []
        rejected: List[SignatureRecord] = []

        def handle_fsm_events(events: Sequence[Any]) -> None:
            for ev in events:
                if ev.kind == FsmEventKind.STREAM_RESYNCED:
                    quarantine.record_resync(release_id, ev.end_byte)
                    continue
                if ev.kind == FsmEventKind.FRAME_REJECTED:
                    rej_code = _map_fsm_error(ev.error_code)
                    if ev.needs_cursor_resync:
                        cursor.enter_resync()
                    quarantine.quarantine(
                        release_id=release_id,
                        code=rej_code,
                        reason=ev.reason,
                        start_byte_offset=ev.start_byte,
                        end_byte_offset=ev.end_byte,
                        policy_version=ev.policy_version,
                        expected_policy_version=active_policy.policy_version,
                        amendment_id=ev.amendment_id,
                    )
                    rejected.append(
                        SignatureRecord(
                            status="REJECTED",
                            amendment_id=ev.amendment_id,
                            code=rej_code.value,
                            policy_version=ev.policy_version,
                            start_byte=ev.start_byte,
                            end_byte=ev.end_byte,
                            margin_kg=0.0,
                            alternate_icao="",
                            reason_preview="",
                        )
                    )
                    continue
                if ev.kind == FsmEventKind.AMENDMENT_PARSED and ev.amendment is not None:
                    decision = fuel_engine.evaluate_amendment(release_id, ev.amendment)
                    if decision.kind == FuelDecisionKind.EMIT:
                        quarantine.record_valid_frame(release_id)
                        approved.append(
                            SignatureRecord(
                                status="APPROVED",
                                amendment_id=ev.amendment.amendment_id,
                                code="OK",
                                policy_version=ev.amendment.policy_version,
                                start_byte=ev.amendment.start_byte,
                                end_byte=ev.amendment.end_byte,
                                margin_kg=round(decision.extra_margin_kg, 3),
                                alternate_icao=ev.amendment.alternate.icao,
                                reason_preview=ev.amendment.leg.reason[:48],
                            )
                        )
                    else:
                        v_codes = {v.code for v in decision.violations}
                        r_code = (
                            RejectionCode.STALE_POLICY_VERSION
                            if FuelViolationCode.STALE_POLICY_VERSION in v_codes
                            else RejectionCode.INSUFFICIENT_FUEL_MARGIN
                        )
                        reason_txt = "; ".join(v.message for v in decision.violations)
                        quarantine.quarantine(
                            release_id=release_id,
                            code=r_code,
                            reason=reason_txt,
                            start_byte_offset=ev.amendment.start_byte,
                            end_byte_offset=ev.amendment.end_byte,
                            policy_version=ev.amendment.policy_version,
                            expected_policy_version=active_policy.policy_version,
                            amendment_id=ev.amendment.amendment_id,
                        )
                        rejected.append(
                            SignatureRecord(
                                status="REJECTED",
                                amendment_id=ev.amendment.amendment_id,
                                code=r_code.value,
                                policy_version=ev.amendment.policy_version,
                                start_byte=ev.amendment.start_byte,
                                end_byte=ev.amendment.end_byte,
                                margin_kg=round(decision.extra_margin_kg, 3),
                                alternate_icao=ev.amendment.alternate.icao,
                                reason_preview=ev.amendment.leg.reason[:48],
                            )
                        )

        def process_decode_batch(batch: Any) -> None:
            issues_by_offset = {iss.byte_offset: iss for iss in batch.issues}
            for dc in batch.chars:
                iss = issues_by_offset.get(dc.byte_offset)
                if iss is not None:
                    if cursor.snapshot().state != "RESYNCING":
                        quarantine.quarantine(
                            release_id=release_id,
                            code=RejectionCode.INVALID_UTF8,
                            reason=iss.message,
                            start_byte_offset=iss.byte_offset,
                            end_byte_offset=iss.byte_offset + len(iss.bad_bytes),
                            expected_policy_version=active_policy.policy_version,
                        )
                        rejected.append(
                            SignatureRecord(
                                status="REJECTED",
                                amendment_id=None,
                                code=RejectionCode.INVALID_UTF8.value,
                                policy_version=None,
                                start_byte=iss.byte_offset,
                                end_byte=iss.byte_offset + len(iss.bad_bytes),
                                margin_kg=0.0,
                                alternate_icao="",
                                reason_preview="",
                            )
                        )
                        cursor.enter_resync()
                        fsm.reset()
                    continue
                tokens = cursor.feed_chars((dc,))
                if tokens:
                    handle_fsm_events(fsm.feed_tokens(tokens))

        chunks = _slice_bytes(stream_bytes, chunk_sizes)
        for idx, ch in enumerate(chunks):
            is_last = idx == len(chunks) - 1
            buf.push_chunk(release_id, ch, is_eof=is_last)
            drained, _ = buf.drain_bytes(release_id)
            if drained:
                process_decode_batch(decoder.feed(drained))
        if not chunks:
            buf.push_chunk(release_id, b"", is_eof=True)
        process_decode_batch(decoder.finish())
        end_tokens = cursor.finish()
        if end_tokens:
            handle_fsm_events(fsm.feed_tokens(end_tokens))
        handle_fsm_events(fsm.finish())

        utf8_snap = decoder.snapshot()
        buf_stats = buf.get_flight_stats(release_id)
        q_sum = quarantine.summarize(release_id)
        return PipelineTrace(
            mode_name=mode_name,
            approved=tuple(approved),
            rejected=tuple(rejected),
            final_byte_offset=utf8_snap.total_bytes_consumed,
            final_codepoint_offset=utf8_snap.total_codepoints_emitted,
            bom_detected=utf8_snap.bom_detected,
            resync_events=q_sum.resync_events,
            peak_buffered_bytes=buf_stats.peak_buffered_bytes,
        )

    def verify_chunk_equivalence(
        self,
        stream_bytes: bytes,
        policy: Optional[FuelPolicyRecord] = None,
        seed: int = 42,
        random_trials: int = 3,
        flight_no: str = "CA1831",
    ) -> EquivalenceReport:
        rng = random.Random(seed)
        plans: List[Tuple[str, Sequence[int]]] = [
            ("whole_buffer", [max(1, len(stream_bytes))]),
            ("one_byte", [1]),
            ("fixed_7_bytes", [7]),
        ]
        for t in range(random_trials):
            rand_sizes = [rng.randint(1, 23) for _ in range(32)]
            plans.append((f"random_cut_{t + 1}", rand_sizes))

        traces = [
            self.run_pipeline(
                stream_bytes=stream_bytes,
                chunk_sizes=sizes,
                mode_name=name,
                policy=policy,
                flight_no=flight_no,
                release_id=f"REL-EQ-{name}",
            )
            for name, sizes in plans
        ]
        baseline = traces[0]
        mismatches: List[str] = []
        for tr in traces[1:]:
            if tr.approved != baseline.approved:
                mismatches.append(f"{tr.mode_name}: approved mismatch vs whole_buffer")
            if tr.rejected != baseline.rejected:
                mismatches.append(f"{tr.mode_name}: rejected mismatch vs whole_buffer")
            if tr.final_byte_offset != baseline.final_byte_offset:
                mismatches.append(
                    f"{tr.mode_name}: byte_offset {tr.final_byte_offset} != {baseline.final_byte_offset}"
                )
            if tr.final_codepoint_offset != baseline.final_codepoint_offset:
                mismatches.append(
                    f"{tr.mode_name}: cp_offset {tr.final_codepoint_offset} != {baseline.final_codepoint_offset}"
                )
            if tr.bom_detected != baseline.bom_detected:
                mismatches.append(f"{tr.mode_name}: bom_detected mismatch")

        return EquivalenceReport(
            passed=len(mismatches) == 0,
            payload_bytes=len(stream_bytes),
            modes_tested=tuple(tr.mode_name for tr in traces),
            approved_count=len(baseline.approved),
            rejected_count=len(baseline.rejected),
            final_byte_offset=baseline.final_byte_offset,
            final_codepoint_offset=baseline.final_codepoint_offset,
            mismatches=tuple(mismatches),
        )

    def run_benchmark(
        self,
        items: int = 1500,
        chunk_size: int = 256,
    ) -> BenchmarkReport:
        active_policy = _default_policy(1)
        frames_bytes = [
            (json.dumps(build_sample_frame_dict(i), ensure_ascii=False) + "\n").encode("utf-8")
            for i in range(max(10, items))
        ]
        half_count = max(5, len(frames_bytes) // 2)
        half_elapsed = self._time_frames(frames_bytes[:half_count], chunk_size, active_policy)[0]
        elapsed_s, latencies_us, approved, rejected, total_bytes = self._time_frames(
            frames_bytes, chunk_size, active_policy
        )

        mem_sample = frames_bytes[: min(len(frames_bytes), 400)]
        tracemalloc.start()
        try:
            self._time_frames(mem_sample, chunk_size, active_policy)
            _, peak_bytes = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()

        latencies_us.sort()
        elapsed_ms = elapsed_s * 1000.0
        items_per_sec = len(frames_bytes) / elapsed_s if elapsed_s > 0 else 0.0
        mb_per_sec = (total_bytes / (1024.0 * 1024.0)) / elapsed_s if elapsed_s > 0 else 0.0
        linear_ratio = (elapsed_s / half_elapsed) if half_elapsed > 0 else 2.0

        return BenchmarkReport(
            items=len(frames_bytes),
            chunk_size=chunk_size,
            total_bytes=total_bytes,
            elapsed_ms=round(elapsed_ms, 3),
            items_per_sec=round(items_per_sec, 2),
            mb_per_sec=round(mb_per_sec, 3),
            p50_us=round(_percentile(latencies_us, 0.50), 2),
            p95_us=round(_percentile(latencies_us, 0.95), 2),
            p99_us=round(_percentile(latencies_us, 0.99), 2),
            peak_memory_bytes=int(peak_bytes),
            approved_count=approved,
            rejected_count=rejected,
            linear_scaling_ratio=round(linear_ratio, 3),
        )

    def run_adversarial_fuzz(self, seed: int = 42, trials: int = 8) -> FuzzReport:
        rng = random.Random(seed)
        policy = _default_policy(2)
        valid_a = (json.dumps(build_sample_frame_dict(1, policy_version=2), ensure_ascii=False) + "\n").encode("utf-8")
        valid_b = (
            json.dumps(
                build_sample_frame_dict(
                    2,
                    policy_version=2,
                    alternate_icao="ZSPD",
                    alternate_name="上海浦东国际机场备降场",
                    reason='雷雨绕飞，执行\\u5907\\u9009\\u822a\\u8def "B221" \U0001f6eb',
                ),
                ensure_ascii=True,
            )
            + "\n"
        ).encode("utf-8")
        low_fuel = (
            json.dumps(build_sample_frame_dict(3, policy_version=2, block_fuel_kg=6500.0), ensure_ascii=False) + "\n"
        ).encode("utf-8")
        stale_ver = (
            json.dumps(build_sample_frame_dict(4, policy_version=1), ensure_ascii=False) + "\n"
        ).encode("utf-8")
        bad_icao_dict = build_sample_frame_dict(5, policy_version=2)
        bad_icao_dict["alternate"]["icao"] = "BAD1"
        bad_icao = (json.dumps(bad_icao_dict, ensure_ascii=False) + "\n").encode("utf-8")
        deep_nested = (b'{"a":' * 16 + b"1" + b"}" * 16 + b"\n")
        malformed_json = b'{"amendment_id": "BAD", "leg_amendment": [1, 2, oops]}\n'
        invalid_utf8 = b'{"amendment_id": "UTF8-\xff\xfe-BAD"}\n'
        truncated_eof = valid_a[:-18]

        corpus: List[Tuple[str, bytes]] = [
            ("bom_chinese_escaped", b"\xef\xbb\xbf" + valid_a + valid_b),
            ("malformed_then_recovery", malformed_json + valid_a),
            ("deep_depth_then_recovery", deep_nested + valid_b),
            ("invalid_utf8_then_recovery", invalid_utf8 + valid_a),
            ("fuel_and_stale_and_icao", low_fuel + stale_ver + bad_icao + valid_a),
            ("truncated_eof_tail", valid_a + truncated_eof),
        ]
        pool = [valid_a, valid_b, low_fuel, stale_ver, bad_icao, malformed_json, deep_nested, invalid_utf8]
        for idx in range(max(2, trials - len(corpus))):
            pieces = [rng.choice(pool) for _ in range(rng.randint(3, 6))]
            if idx % 2 == 1:
                pieces.append(truncated_eof)
            corpus.append((f"random_adversarial_{idx + 1}", b"".join(pieces)))

        histogram: Dict[str, int] = {}
        failures: List[str] = []
        total_valid = 0
        total_quarantined = 0
        all_ok = True

        for case_idx, (name, payload) in enumerate(corpus):
            eq = self.verify_chunk_equivalence(
                stream_bytes=payload,
                policy=policy,
                seed=seed + case_idx,
                random_trials=2,
            )
            trace = self.run_pipeline(payload, [1], f"fuzz_{name}", policy=policy)
            total_valid += len(trace.approved)
            total_quarantined += len(trace.rejected)
            for rej in trace.rejected:
                histogram[rej.code] = histogram.get(rej.code, 0) + 1
            if not eq.passed:
                all_ok = False
                failures.append(f"{name}: {'; '.join(eq.mismatches)}")

        return FuzzReport(
            seed=seed,
            cases_executed=len(corpus),
            all_equivalent=all_ok,
            total_valid_recovered=total_valid,
            total_quarantined=total_quarantined,
            error_code_histogram=histogram,
            failures=failures,
        )

    def _time_frames(
        self,
        frames_bytes: Sequence[bytes],
        chunk_size: int,
        policy: FuelPolicyRecord,
    ) -> Tuple[float, List[float], int, int, int]:
        release = FlightReleaseRecord(
            release_id="REL-BENCH",
            flight_no="CA1831",
            aircraft_type=policy.aircraft_type,
            dispatcher_id="BENCH",
            bound_policy_version=policy.policy_version,
            revision=1,
            status=ReleaseStatus.ACTIVE,
            last_byte_offset=0,
            last_codepoint_offset=0,
            updated_at="2026-12-08T00:00:00.000+00:00",
        )
        decoder = IncrementalUtf8Decoder(strip_bom=True, error_mode=Utf8ErrorMode.COLLECT)
        cursor = StreamingJsonCursor(
            CursorConfig(max_depth=self._max_depth, max_token_bytes=self._max_token_bytes)
        )
        fsm = RerouteProtocolFsm(
            max_depth=self._max_depth,
            bound_flight_no="CA1831",
            bound_policy_version=policy.policy_version,
        )
        fuel_engine = FuelMarginEngine()
        fuel_engine.bind_release(release, policy)

        latencies_us: List[float] = []
        approved = 0
        rejected = 0
        total_bytes = 0

        t_start = time.perf_counter()
        for raw in frames_bytes:
            total_bytes += len(raw)
            f0 = time.perf_counter()
            pos = 0
            while pos < len(raw):
                piece = raw[pos : pos + chunk_size]
                pos += chunk_size
                batch = decoder.feed(piece)
                tokens = cursor.feed_chars(batch.chars)
                if tokens:
                    for ev in fsm.feed_tokens(tokens):
                        if ev.kind == FsmEventKind.AMENDMENT_PARSED and ev.amendment is not None:
                            dec = fuel_engine.evaluate_amendment("REL-BENCH", ev.amendment)
                            if dec.kind == FuelDecisionKind.EMIT:
                                approved += 1
                            else:
                                rejected += 1
                        elif ev.kind == FsmEventKind.FRAME_REJECTED:
                            rejected += 1
            latencies_us.append((time.perf_counter() - f0) * 1_000_000.0)
        decoder.finish()
        cursor.finish()
        fsm.finish()
        elapsed = time.perf_counter() - t_start
        return elapsed, latencies_us, approved, rejected, total_bytes
