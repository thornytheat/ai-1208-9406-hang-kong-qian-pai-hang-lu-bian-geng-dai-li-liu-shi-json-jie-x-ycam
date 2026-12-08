from dataclasses import dataclass
import json
import os
from pathlib import Path
import tempfile
import threading
from typing import Any, Dict, List, Optional, Tuple

from flight_dispatch_stream.airway_buffer import (
    BufferPolicy,
    FlightAirwayBuffer,
    PushReceipt,
)
from flight_dispatch_stream.dispatch_store import (
    CommitReceipt,
    DispatchStore,
    DispatchStoreError,
    FlightReleaseRecord,
    FuelPolicyRecord,
    ReleaseStatus,
    StoreErrorCode,
)
from flight_dispatch_stream.fuel_margin import (
    FuelDecisionKind,
    FuelMarginEngine,
    FuelViolationCode,
)
from flight_dispatch_stream.json_cursor import CursorConfig, StreamingJsonCursor
from flight_dispatch_stream.rejected_legs import (
    QuarantineEntry,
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


def _default_data_dir() -> Path:
    env_dir = os.environ.get("APP_DATA_DIR")
    if env_dir:
        return Path(env_dir)
    return Path(tempfile.gettempdir()) / "flight_dispatch_stream_data"


def _load_profile(profile_path: Optional[Path] = None) -> Dict[str, Any]:
    candidates: List[Path] = []
    if profile_path is not None:
        candidates.append(profile_path)
    repo_root = Path(__file__).resolve().parents[2]
    candidates.append(repo_root / "configs" / "profile.json")
    for cand in candidates:
        if cand.is_file():
            with cand.open("r", encoding="utf-8") as fh:
                return dict(json.load(fh))
    return {}


@dataclass
class _ReleaseSession:
    release_id: str
    decoder: IncrementalUtf8Decoder
    cursor: StreamingJsonCursor
    fsm: RerouteProtocolFsm


@dataclass(frozen=True)
class ChunkIngestResult:
    release_id: str
    accepted_by_buffer: bool
    push_receipt: PushReceipt
    committed: Tuple[CommitReceipt, ...]
    quarantined: Tuple[QuarantineEntry, ...]
    buffered_partial_frame: bool
    release_revision: int
    bound_policy_version: int
    byte_offset: int
    codepoint_offset: int


class FlightDispatchRuntime:
    """Coordinator wiring buffer, UTF-8, JSON cursor, FSM, fuel policy, quarantine, and SQLite WAL."""

    def __init__(
        self,
        data_dir: Optional[str | Path] = None,
        profile_path: Optional[str | Path] = None,
        buffer_policy: Optional[BufferPolicy] = None,
        cursor_config: Optional[CursorConfig] = None,
    ) -> None:
        self._data_dir = Path(data_dir) if data_dir is not None else _default_data_dir()
        self._data_dir.mkdir(parents=True, exist_ok=True)
        profile = _load_profile(Path(profile_path) if profile_path else None)

        rb_cfg = profile.get("ring_buffer", {})
        effective_buf_policy = buffer_policy or BufferPolicy(
            max_flight_bytes=int(rb_cfg.get("max_flight_bytes", 65536)),
            max_total_bytes=int(rb_cfg.get("max_total_bytes", 524288)),
            high_watermark_ratio=float(rb_cfg.get("high_watermark_ratio", 0.75)),
            low_watermark_ratio=float(rb_cfg.get("low_watermark_ratio", 0.40)),
        )
        jc_cfg = profile.get("json_cursor", {})
        self._cursor_config = cursor_config or CursorConfig(
            max_depth=int(jc_cfg.get("max_depth", 12)),
            max_token_bytes=int(jc_cfg.get("max_token_bytes", 16384)),
        )
        self._cursor_config.validate()

        self._lock = threading.RLock()
        self._store = DispatchStore(self._data_dir / "dispatch.db")
        self._buffer = FlightAirwayBuffer(effective_buf_policy)
        self._fuel_engine = FuelMarginEngine()
        self._quarantine = RejectedLegQuarantine(
            policy=QuarantinePolicy(max_entries_per_release=512),
            store=self._store,
        )
        self._sessions: Dict[str, _ReleaseSession] = {}
        self._seed_default_policies(profile.get("default_fuel_policies", []))

    @property
    def store(self) -> DispatchStore:
        return self._store

    @property
    def buffer(self) -> FlightAirwayBuffer:
        return self._buffer

    @property
    def fuel_engine(self) -> FuelMarginEngine:
        return self._fuel_engine

    @property
    def quarantine(self) -> RejectedLegQuarantine:
        return self._quarantine

    def close(self) -> None:
        with self._lock:
            self._store.close()

    def publish_fuel_policy(
        self,
        aircraft_type: str,
        min_contingency_ratio: float,
        min_final_reserve_kg: float,
        min_extra_margin_kg: float,
        max_block_fuel_kg: float,
        min_runway_length_m: int,
        updated_by: str = "dispatcher",
        upgrade_active_releases: bool = False,
        failure_hook: Optional[Any] = None,
    ) -> Tuple[FuelPolicyRecord, List[str]]:
        """Publish a new fuel policy version.

        Acceptance boundary: a release is pinned to the policy version effective at the moment it
        was created (``bound_policy_version``). Publishing a new version therefore does NOT rebind
        already-accepted in-flight releases by default — they keep adjudicating (and getting
        released) under the old rules, while newly created releases bind the new version and are
        immediately blocked when their fuel figures fail it. Pass ``upgrade_active_releases=True``
        for an explicit, atomic batch rebind; any failure rolls the whole publish back and leaves
        every release on its original binding, so the same batch of flights can keep ingesting.
        """
        with self._lock:
            policy, upgraded_ids = self._store.publish_fuel_policy_atomic(
                aircraft_type=aircraft_type,
                min_contingency_ratio=min_contingency_ratio,
                min_final_reserve_kg=min_final_reserve_kg,
                min_extra_margin_kg=min_extra_margin_kg,
                max_block_fuel_kg=max_block_fuel_kg,
                min_runway_length_m=min_runway_length_m,
                updated_by=updated_by,
                upgrade_active_releases=upgrade_active_releases,
                failure_hook=failure_hook,
            )
            if upgrade_active_releases:
                for release_id in upgraded_ids:
                    updated_rel = self._store.get_release(release_id)
                    rebound_policy = self._store.get_fuel_policy(
                        updated_rel.aircraft_type, updated_rel.bound_policy_version
                    )
                    self._sync_session_binding(updated_rel, rebound_policy)
            return policy, upgraded_ids

    def create_release(
        self,
        release_id: str,
        flight_no: str,
        aircraft_type: str,
        dispatcher_id: str = "DISP-01",
        policy_version: Optional[int] = None,
    ) -> FlightReleaseRecord:
        with self._lock:
            release = self._store.create_release(
                release_id=release_id,
                flight_no=flight_no,
                aircraft_type=aircraft_type,
                dispatcher_id=dispatcher_id,
                policy_version=policy_version,
            )
            policy = self._store.get_fuel_policy(release.aircraft_type, release.bound_policy_version)
            self._buffer.register_flight(release_id)
            self._ensure_session(release, policy)
            return release

    def upgrade_release_policy(
        self,
        release_id: str,
        new_policy_version: int,
        expected_revision: int,
    ) -> FlightReleaseRecord:
        with self._lock:
            updated = self._store.upgrade_release_policy(
                release_id=release_id,
                new_policy_version=new_policy_version,
                expected_revision=expected_revision,
            )
            policy = self._store.get_fuel_policy(updated.aircraft_type, updated.bound_policy_version)
            self._sync_session_binding(updated, policy)
            return updated

    def abort_release(
        self,
        release_id: str,
        reason: str,
        expected_revision: Optional[int] = None,
    ) -> Tuple[FlightReleaseRecord, int]:
        with self._lock:
            updated, rolled_back = self._store.abort_release(
                release_id=release_id,
                reason=reason,
                expected_revision=expected_revision,
            )
            self._fuel_engine.mark_release_aborted(release_id)
            self._quarantine.mark_release_halted(release_id, reason)
            session = self._sessions.get(release_id)
            if session is not None:
                session.fsm.sync_release_binding(updated)
            if release_id in self._buffer.list_flight_ids():
                self._buffer.close_flight(release_id, drop_buffered=True)
            return updated, rolled_back

    def ingest_chunk(
        self,
        release_id: str,
        payload: bytes,
        is_eof: bool = False,
        reject_on_backpressure: bool = False,
    ) -> ChunkIngestResult:
        with self._lock:
            release = self._store.get_release(release_id)
            policy = self._store.get_fuel_policy(release.aircraft_type, release.bound_policy_version)
            session = self._ensure_session(release, policy)
            self._sync_session_binding(release, policy)

            if release.status == ReleaseStatus.ABORTED:
                entry = self._quarantine.quarantine(
                    release_id=release_id,
                    code=RejectionCode.RELEASE_ABORTED,
                    reason="Chunk rejected because flight release is aborted",
                    start_byte_offset=release.last_byte_offset,
                    end_byte_offset=release.last_byte_offset + len(payload),
                    expected_policy_version=release.bound_policy_version,
                    raw_excerpt=payload.decode("utf-8", errors="replace"),
                )
                receipt = self._buffer.push_chunk(release_id, b"", is_eof=False)
                return ChunkIngestResult(
                    release_id=release_id,
                    accepted_by_buffer=False,
                    push_receipt=receipt,
                    committed=(),
                    quarantined=(entry,),
                    buffered_partial_frame=False,
                    release_revision=release.revision,
                    bound_policy_version=release.bound_policy_version,
                    byte_offset=release.last_byte_offset,
                    codepoint_offset=release.last_codepoint_offset,
                )

            receipt = self._buffer.push_chunk(
                release_id=release_id,
                payload=payload,
                is_eof=is_eof,
                reject_on_backpressure=reject_on_backpressure,
            )
            if not receipt.accepted:
                return ChunkIngestResult(
                    release_id=release_id,
                    accepted_by_buffer=False,
                    push_receipt=receipt,
                    committed=(),
                    quarantined=(),
                    buffered_partial_frame=session.fsm.is_frame_in_progress,
                    release_revision=release.revision,
                    bound_policy_version=release.bound_policy_version,
                    byte_offset=session.decoder.snapshot().total_bytes_consumed,
                    codepoint_offset=session.decoder.snapshot().total_codepoints_emitted,
                )

            committed: List[CommitReceipt] = []
            quarantined: List[QuarantineEntry] = []

            drained, eof_ready = self._buffer.drain_bytes(release_id)
            if drained:
                batch = session.decoder.feed(drained)
                self._process_utf8_batch(release, policy, session, batch, committed, quarantined)

            if eof_ready or is_eof:
                end_batch = session.decoder.finish()
                self._process_utf8_batch(release, policy, session, end_batch, committed, quarantined)
                end_tokens = session.cursor.finish()
                if end_tokens:
                    self._process_fsm_events(
                        release, policy, session, session.fsm.feed_tokens(end_tokens), committed, quarantined
                    )
                self._process_fsm_events(
                    release, policy, session, session.fsm.finish(), committed, quarantined
                )

            utf8_snap = session.decoder.snapshot()
            partial = session.fsm.is_frame_in_progress
            if partial:
                self._fuel_engine.evaluate_partial_frame(release_id, session.fsm.snapshot().stack_depth)

            updated_rel = self._store.save_checkpoint(
                release_id=release_id,
                byte_offset=utf8_snap.total_bytes_consumed,
                codepoint_offset=utf8_snap.total_codepoints_emitted,
            )
            return ChunkIngestResult(
                release_id=release_id,
                accepted_by_buffer=True,
                push_receipt=receipt,
                committed=tuple(committed),
                quarantined=tuple(quarantined),
                buffered_partial_frame=partial,
                release_revision=updated_rel.revision,
                bound_policy_version=updated_rel.bound_policy_version,
                byte_offset=utf8_snap.total_bytes_consumed,
                codepoint_offset=utf8_snap.total_codepoints_emitted,
            )

    def get_release_report(self, release_id: str) -> Dict[str, Any]:
        with self._lock:
            release = self._store.get_release(release_id)
            policy = self._store.get_fuel_policy(release.aircraft_type, release.bound_policy_version)
            amendments = self._store.list_amendments(release_id)
            quarantined = self._store.list_quarantined(release_id)
            session = self._sessions.get(release_id)
            return {
                "release": {
                    "release_id": release.release_id,
                    "flight_no": release.flight_no,
                    "aircraft_type": release.aircraft_type,
                    "dispatcher_id": release.dispatcher_id,
                    "bound_policy_version": release.bound_policy_version,
                    "revision": release.revision,
                    "status": release.status.value,
                    "last_byte_offset": release.last_byte_offset,
                    "last_codepoint_offset": release.last_codepoint_offset,
                },
                "policy": {
                    "aircraft_type": policy.aircraft_type,
                    "policy_version": policy.policy_version,
                    "min_contingency_ratio": policy.min_contingency_ratio,
                    "min_final_reserve_kg": policy.min_final_reserve_kg,
                    "min_extra_margin_kg": policy.min_extra_margin_kg,
                    "max_block_fuel_kg": policy.max_block_fuel_kg,
                    "min_runway_length_m": policy.min_runway_length_m,
                },
                "amendments": [
                    {
                        "amendment_id": a.amendment_id,
                        "policy_version": a.policy_version,
                        "margin_kg": a.margin_kg,
                        "release_revision": a.release_revision,
                        "origin": a.origin,
                        "destination": a.destination,
                        "alternate_icao": a.alternate_icao,
                        "waypoint_count": a.waypoint_count,
                        "status": a.status,
                        "payload": json.loads(a.payload_json),
                    }
                    for a in amendments
                ],
                "quarantined": [
                    {
                        "quarantine_id": q.quarantine_id,
                        "error_code": q.error_code,
                        "reason": q.reason,
                        "start_byte_offset": q.start_byte_offset,
                        "end_byte_offset": q.end_byte_offset,
                        "policy_version": q.policy_version,
                    }
                    for q in quarantined
                ],
                "fsm_state": session.fsm.snapshot().state.value if session else "IDLE",
            }

    def health_snapshot(self) -> Dict[str, Any]:
        with self._lock:
            fuel_metrics = self._fuel_engine.snapshot_metrics()
            return {
                "status": "ok",
                "service": "flight_dispatch_stream",
                "journal_mode": self._store.journal_mode(),
                "releases_count": len(self._store.list_releases()),
                "buffer": self._buffer.snapshot_metrics(),
                "fuel_engine": {
                    "evaluated": fuel_metrics.evaluated_count,
                    "emitted": fuel_metrics.emitted_count,
                    "buffered": fuel_metrics.buffered_count,
                    "rejected": fuel_metrics.rejected_count,
                    "stale_version_rejections": fuel_metrics.stale_version_rejections,
                },
            }

    def _process_utf8_batch(
        self,
        release: FlightReleaseRecord,
        policy: FuelPolicyRecord,
        session: _ReleaseSession,
        batch: Any,
        committed: List[CommitReceipt],
        quarantined: List[QuarantineEntry],
    ) -> None:
        issues_by_offset = {iss.byte_offset: iss for iss in batch.issues}
        for dc in batch.chars:
            iss = issues_by_offset.get(dc.byte_offset)
            if iss is not None:
                if session.cursor.snapshot().state != "RESYNCING":
                    entry = self._quarantine.quarantine(
                        release_id=release.release_id,
                        code=RejectionCode.INVALID_UTF8,
                        reason=iss.message,
                        start_byte_offset=iss.byte_offset,
                        end_byte_offset=iss.byte_offset + len(iss.bad_bytes),
                        expected_policy_version=policy.policy_version,
                    )
                    quarantined.append(entry)
                    session.cursor.enter_resync()
                    session.fsm.reset()
                continue
            tokens = session.cursor.feed_chars((dc,))
            if tokens:
                events = session.fsm.feed_tokens(tokens)
                self._process_fsm_events(release, policy, session, events, committed, quarantined)

    def _process_fsm_events(
        self,
        release: FlightReleaseRecord,
        policy: FuelPolicyRecord,
        session: _ReleaseSession,
        events: List[Any],
        committed: List[CommitReceipt],
        quarantined: List[QuarantineEntry],
    ) -> None:
        for ev in events:
            if ev.kind == FsmEventKind.STREAM_RESYNCED:
                self._quarantine.record_resync(release.release_id, ev.end_byte)
                continue
            if ev.kind == FsmEventKind.FRAME_REJECTED:
                if ev.needs_cursor_resync:
                    session.cursor.enter_resync()
                entry = self._quarantine.quarantine(
                    release_id=release.release_id,
                    code=self._map_fsm_code(ev.error_code),
                    reason=ev.reason,
                    start_byte_offset=ev.start_byte,
                    end_byte_offset=ev.end_byte,
                    policy_version=ev.policy_version,
                    expected_policy_version=policy.policy_version,
                    amendment_id=ev.amendment_id,
                )
                quarantined.append(entry)
                continue
            if ev.kind == FsmEventKind.AMENDMENT_PARSED and ev.amendment is not None:
                amendment = ev.amendment
                decision = self._fuel_engine.evaluate_amendment(release.release_id, amendment)
                if decision.kind != FuelDecisionKind.EMIT:
                    v_codes = {v.code for v in decision.violations}
                    if FuelViolationCode.RELEASE_ABORTED in v_codes:
                        r_code = RejectionCode.RELEASE_ABORTED
                    elif FuelViolationCode.STALE_POLICY_VERSION in v_codes:
                        r_code = RejectionCode.STALE_POLICY_VERSION
                    else:
                        r_code = RejectionCode.INSUFFICIENT_FUEL_MARGIN
                    entry = self._quarantine.quarantine(
                        release_id=release.release_id,
                        code=r_code,
                        reason="; ".join(v.message for v in decision.violations),
                        start_byte_offset=amendment.start_byte,
                        end_byte_offset=amendment.end_byte,
                        policy_version=amendment.policy_version,
                        expected_policy_version=policy.policy_version,
                        amendment_id=amendment.amendment_id,
                    )
                    quarantined.append(entry)
                    continue

                latest_rel = self._store.get_release(release.release_id)
                try:
                    c_receipt = self._store.commit_amendment(
                        release_id=release.release_id,
                        amendment_id=amendment.amendment_id,
                        policy_version=amendment.policy_version,
                        margin_kg=decision.extra_margin_kg,
                        origin=amendment.leg.origin,
                        destination=amendment.leg.destination,
                        alternate_icao=amendment.alternate.icao,
                        waypoint_count=len(amendment.waypoints),
                        payload=amendment.to_canonical_dict(),
                        expected_revision=latest_rel.revision,
                        byte_offset=amendment.end_byte,
                        codepoint_offset=amendment.end_cp,
                    )
                    committed.append(c_receipt)
                    self._quarantine.record_valid_frame(release.release_id)
                except DispatchStoreError as exc:
                    r_code = self._map_store_code(exc.error_code)
                    entry = self._quarantine.quarantine(
                        release_id=release.release_id,
                        code=r_code,
                        reason=exc.message,
                        start_byte_offset=amendment.start_byte,
                        end_byte_offset=amendment.end_byte,
                        policy_version=amendment.policy_version,
                        expected_policy_version=policy.policy_version,
                        amendment_id=amendment.amendment_id,
                    )
                    quarantined.append(entry)

    def _ensure_session(
        self,
        release: FlightReleaseRecord,
        policy: FuelPolicyRecord,
    ) -> _ReleaseSession:
        session = self._sessions.get(release.release_id)
        if session is None:
            session = _ReleaseSession(
                release_id=release.release_id,
                decoder=IncrementalUtf8Decoder(strip_bom=True, error_mode=Utf8ErrorMode.COLLECT),
                cursor=StreamingJsonCursor(self._cursor_config),
                fsm=RerouteProtocolFsm(
                    max_depth=self._cursor_config.max_depth,
                    bound_flight_no=release.flight_no,
                    bound_policy_version=release.bound_policy_version,
                    release_revision=release.revision,
                    release_status=release.status,
                ),
            )
            self._sessions[release.release_id] = session
        self._fuel_engine.bind_release(release, policy)
        return session

    def _sync_session_binding(
        self,
        release: FlightReleaseRecord,
        policy: FuelPolicyRecord,
    ) -> None:
        self._fuel_engine.bind_release(release, policy)
        session = self._sessions.get(release.release_id)
        if session is not None:
            session.fsm.sync_release_binding(release)

    def _seed_default_policies(self, default_policies: List[Dict[str, Any]]) -> None:
        if not default_policies:
            default_policies = [
                {
                    "aircraft_type": "A320NEO",
                    "min_contingency_ratio": 0.05,
                    "min_final_reserve_kg": 1100.0,
                    "min_extra_margin_kg": 250.0,
                    "max_block_fuel_kg": 19500.0,
                    "min_runway_length_m": 2800,
                }
            ]
        for item in default_policies:
            ac = str(item["aircraft_type"]).upper()
            try:
                self._store.get_fuel_policy(ac)
            except DispatchStoreError:
                self._store.publish_fuel_policy(
                    aircraft_type=ac,
                    min_contingency_ratio=float(item["min_contingency_ratio"]),
                    min_final_reserve_kg=float(item["min_final_reserve_kg"]),
                    min_extra_margin_kg=float(item["min_extra_margin_kg"]),
                    max_block_fuel_kg=float(item["max_block_fuel_kg"]),
                    min_runway_length_m=int(item["min_runway_length_m"]),
                    updated_by="profile_seed",
                )

    @staticmethod
    def _map_fsm_code(code: Optional[FsmErrorCode]) -> RejectionCode:
        mapping = {
            FsmErrorCode.MALFORMED_JSON: RejectionCode.MALFORMED_JSON,
            FsmErrorCode.DEPTH_LIMIT_EXCEEDED: RejectionCode.DEPTH_LIMIT_EXCEEDED,
            FsmErrorCode.TOKEN_LIMIT_EXCEEDED: RejectionCode.TOKEN_LIMIT_EXCEEDED,
            FsmErrorCode.TRUNCATED_EOF: RejectionCode.TRUNCATED_EOF,
            FsmErrorCode.SCHEMA_VIOLATION: RejectionCode.SCHEMA_VIOLATION,
            FsmErrorCode.INVALID_WAYPOINT_OR_ICAO: RejectionCode.INVALID_WAYPOINT_OR_ICAO,
            FsmErrorCode.STALE_POLICY_VERSION: RejectionCode.STALE_POLICY_VERSION,
            FsmErrorCode.RELEASE_ABORTED: RejectionCode.RELEASE_ABORTED,
        }
        return mapping.get(code, RejectionCode.MALFORMED_JSON) if code else RejectionCode.MALFORMED_JSON

    @staticmethod
    def _map_store_code(code: StoreErrorCode) -> RejectionCode:
        mapping = {
            StoreErrorCode.RELEASE_ABORTED: RejectionCode.RELEASE_ABORTED,
            StoreErrorCode.REVISION_CONFLICT: RejectionCode.REVISION_CONFLICT,
            StoreErrorCode.STALE_POLICY_VERSION: RejectionCode.STALE_POLICY_VERSION,
            StoreErrorCode.IDEMPOTENT_CONFLICT: RejectionCode.IDEMPOTENT_CONFLICT,
        }
        return mapping.get(code, RejectionCode.REVISION_CONFLICT)
