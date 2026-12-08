import re
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Optional, Tuple

from flight_dispatch_stream.dispatch_store.contracts import (
    FlightReleaseRecord,
    ReleaseStatus,
)
from flight_dispatch_stream.json_cursor.contracts import (
    CursorErrorCode,
    JsonToken,
    JsonTokenKind,
)
from flight_dispatch_stream.reroute_fsm.contracts import (
    AlternateAirport,
    FsmErrorCode,
    FsmEvent,
    FsmEventKind,
    FsmSnapshot,
    FsmState,
    LegAmendment,
    LegFuelPlan,
    WaypointFix,
)

_ICAO_RE = re.compile(r"^[A-Z]{4}$")
_WAYPOINT_RE = re.compile(r"^[A-Z0-9]{3,5}$")


@dataclass
class _ObjFrame:
    data: Dict[str, Any] = field(default_factory=dict)
    expect: str = "KEY_OR_END"
    current_key: Optional[str] = None


@dataclass
class _ArrFrame:
    items: List[Any] = field(default_factory=list)
    expect: str = "VALUE_OR_END"


class RerouteProtocolFsm:
    """Streaming protocol state machine extracting and validating flight leg amendments."""

    def __init__(
        self,
        max_depth: int = 12,
        bound_flight_no: Optional[str] = None,
        bound_policy_version: Optional[int] = None,
        release_revision: int = 1,
        release_status: ReleaseStatus = ReleaseStatus.ACTIVE,
    ) -> None:
        self._max_depth = max_depth
        self._bound_flight_no = bound_flight_no.upper() if bound_flight_no else None
        self._bound_policy_version = bound_policy_version
        self._release_revision = release_revision
        self._release_status = release_status
        self._state = FsmState.HALTED if release_status == ReleaseStatus.ABORTED else FsmState.IDLE
        self._stack: List[Any] = []
        self._frame_start_byte = 0
        self._frame_start_cp = 0
        self._last_byte = 0
        self._last_cp = 0
        self._frames_parsed = 0
        self._frames_rejected = 0

    def sync_release_binding(self, release: FlightReleaseRecord) -> None:
        self._bound_flight_no = release.flight_no.upper()
        self._bound_policy_version = release.bound_policy_version
        self._release_revision = release.revision
        self._release_status = release.status
        if release.status == ReleaseStatus.ABORTED:
            self._stack.clear()
            self._state = FsmState.HALTED

    @property
    def is_frame_in_progress(self) -> bool:
        return self._state == FsmState.PARSING_FRAME and len(self._stack) > 0

    def feed_tokens(self, tokens: Iterable[JsonToken]) -> List[FsmEvent]:
        events: List[FsmEvent] = []
        for tok in tokens:
            self._last_byte = tok.end_byte
            self._last_cp = tok.end_cp
            self._consume_token(tok, events)
        return events

    def finish(self) -> List[FsmEvent]:
        events: List[FsmEvent] = []
        if self._state == FsmState.PARSING_FRAME and self._stack:
            self._frames_rejected += 1
            events.append(
                FsmEvent(
                    kind=FsmEventKind.FRAME_REJECTED,
                    start_byte=self._frame_start_byte,
                    end_byte=self._last_byte,
                    start_cp=self._frame_start_cp,
                    end_cp=self._last_cp,
                    error_code=FsmErrorCode.TRUNCATED_EOF,
                    reason="Incomplete leg amendment frame at stream EOF",
                    needs_cursor_resync=False,
                )
            )
            self._stack.clear()
            self._state = FsmState.IDLE
        return events

    def reset(self) -> None:
        self._stack.clear()
        self._frame_start_byte = 0
        self._frame_start_cp = 0
        self._last_byte = 0
        self._last_cp = 0
        self._frames_parsed = 0
        self._frames_rejected = 0
        self._state = FsmState.HALTED if self._release_status == ReleaseStatus.ABORTED else FsmState.IDLE

    def snapshot(self) -> FsmSnapshot:
        return FsmSnapshot(
            state=self._state,
            stack_depth=len(self._stack),
            frames_parsed=self._frames_parsed,
            frames_rejected=self._frames_rejected,
            bound_flight_no=self._bound_flight_no,
            bound_policy_version=self._bound_policy_version,
            release_revision=self._release_revision,
            release_status=self._release_status.value,
        )

    def _consume_token(self, tok: JsonToken, events: List[FsmEvent]) -> None:
        if tok.kind == JsonTokenKind.RESYNCED:
            self._stack.clear()
            if self._release_status != ReleaseStatus.ABORTED:
                self._state = FsmState.IDLE
            events.append(
                FsmEvent(
                    kind=FsmEventKind.STREAM_RESYNCED,
                    start_byte=tok.start_byte,
                    end_byte=tok.end_byte,
                    start_cp=tok.start_cp,
                    end_cp=tok.end_cp,
                    reason="Cursor resynchronized at frame delimiter",
                )
            )
            return

        if tok.kind == JsonTokenKind.ERROR:
            self._frames_rejected += 1
            self._stack.clear()
            code = self._map_cursor_error(tok.error_code)
            if code != FsmErrorCode.TRUNCATED_EOF and self._release_status != ReleaseStatus.ABORTED:
                self._state = FsmState.AWAITING_RESYNC
            elif self._release_status != ReleaseStatus.ABORTED:
                self._state = FsmState.IDLE
            events.append(
                FsmEvent(
                    kind=FsmEventKind.FRAME_REJECTED,
                    start_byte=self._frame_start_byte if self._frame_start_byte else tok.start_byte,
                    end_byte=tok.end_byte,
                    start_cp=self._frame_start_cp if self._frame_start_cp else tok.start_cp,
                    end_cp=tok.end_cp,
                    error_code=code,
                    reason=str(tok.value),
                    needs_cursor_resync=False,
                )
            )
            return

        if self._state == FsmState.HALTED:
            if tok.kind == JsonTokenKind.OBJECT_START:
                self._frames_rejected += 1
                events.append(
                    FsmEvent(
                        kind=FsmEventKind.FRAME_REJECTED,
                        start_byte=tok.start_byte,
                        end_byte=tok.end_byte,
                        start_cp=tok.start_cp,
                        end_cp=tok.end_cp,
                        error_code=FsmErrorCode.RELEASE_ABORTED,
                        reason="Release is aborted; incoming amendment frame rejected",
                        needs_cursor_resync=True,
                    )
                )
            return

        if self._state == FsmState.AWAITING_RESYNC:
            return

        if self._state == FsmState.IDLE:
            if tok.kind != JsonTokenKind.OBJECT_START:
                self._reject_syntax(
                    tok,
                    f"Top-level dispatch frame must start with '{{', got {tok.kind.value}",
                    events,
                )
                return
            self._frame_start_byte = tok.start_byte
            self._frame_start_cp = tok.start_cp
            self._stack = [_ObjFrame()]
            self._state = FsmState.PARSING_FRAME
            return

        top = self._stack[-1]
        if isinstance(top, _ObjFrame):
            self._step_object(top, tok, events)
        else:
            self._step_array(top, tok, events)

    def _step_object(self, frame: _ObjFrame, tok: JsonToken, events: List[FsmEvent]) -> None:
        if frame.expect == "KEY_OR_END":
            if tok.kind == JsonTokenKind.OBJECT_END:
                self._close_container(frame.data, tok, events)
                return
            if tok.kind == JsonTokenKind.STRING:
                frame.current_key = str(tok.value)
                frame.expect = "COLON"
                return
            self._reject_syntax(tok, f"Expected object key or '}}', got {tok.kind.value}", events)
            return

        if frame.expect == "KEY":
            if tok.kind == JsonTokenKind.STRING:
                frame.current_key = str(tok.value)
                frame.expect = "COLON"
                return
            self._reject_syntax(tok, f"Expected object key after ',', got {tok.kind.value}", events)
            return

        if frame.expect == "COLON":
            if tok.kind == JsonTokenKind.COLON:
                frame.expect = "VALUE"
                return
            self._reject_syntax(tok, f"Expected ':' after object key '{frame.current_key}'", events)
            return

        if frame.expect == "VALUE":
            self._consume_value(tok, events)
            return

        if frame.expect == "COMMA_OR_END":
            if tok.kind == JsonTokenKind.COMMA:
                frame.expect = "KEY"
                return
            if tok.kind == JsonTokenKind.OBJECT_END:
                self._close_container(frame.data, tok, events)
                return
            self._reject_syntax(tok, f"Expected ',' or '}}' in object, got {tok.kind.value}", events)

    def _step_array(self, frame: _ArrFrame, tok: JsonToken, events: List[FsmEvent]) -> None:
        if frame.expect == "VALUE_OR_END":
            if tok.kind == JsonTokenKind.ARRAY_END:
                self._close_container(frame.items, tok, events)
                return
            self._consume_value(tok, events)
            return

        if frame.expect == "VALUE":
            self._consume_value(tok, events)
            return

        if frame.expect == "COMMA_OR_END":
            if tok.kind == JsonTokenKind.COMMA:
                frame.expect = "VALUE"
                return
            if tok.kind == JsonTokenKind.ARRAY_END:
                self._close_container(frame.items, tok, events)
                return
            self._reject_syntax(tok, f"Expected ',' or ']' in array, got {tok.kind.value}", events)

    def _consume_value(self, tok: JsonToken, events: List[FsmEvent]) -> None:
        if tok.kind == JsonTokenKind.OBJECT_START:
            if len(self._stack) >= self._max_depth:
                self._reject_with_code(
                    tok,
                    FsmErrorCode.DEPTH_LIMIT_EXCEEDED,
                    f"FSM container stack exceeds max_depth={self._max_depth}",
                    events,
                    needs_cursor_resync=True,
                )
                return
            self._stack.append(_ObjFrame())
            return

        if tok.kind == JsonTokenKind.ARRAY_START:
            if len(self._stack) >= self._max_depth:
                self._reject_with_code(
                    tok,
                    FsmErrorCode.DEPTH_LIMIT_EXCEEDED,
                    f"FSM container stack exceeds max_depth={self._max_depth}",
                    events,
                    needs_cursor_resync=True,
                )
                return
            self._stack.append(_ArrFrame())
            return

        if tok.kind in (
            JsonTokenKind.STRING,
            JsonTokenKind.NUMBER,
            JsonTokenKind.BOOL,
            JsonTokenKind.NULL,
        ):
            self._attach_value(tok.value)
            return

        self._reject_syntax(tok, f"Expected JSON value, got {tok.kind.value}", events)

    def _close_container(self, value: Any, tok: JsonToken, events: List[FsmEvent]) -> None:
        self._stack.pop()
        if not self._stack:
            self._state = FsmState.IDLE
            self._validate_and_emit(value, tok, events)
            return
        self._attach_value(value)

    def _attach_value(self, value: Any) -> None:
        parent = self._stack[-1]
        if isinstance(parent, _ObjFrame):
            assert parent.current_key is not None
            parent.data[parent.current_key] = value
            parent.current_key = None
            parent.expect = "COMMA_OR_END"
        else:
            parent.items.append(value)
            parent.expect = "COMMA_OR_END"

    def _validate_and_emit(self, raw: Any, tok: JsonToken, events: List[FsmEvent]) -> None:
        if not isinstance(raw, dict):
            self._reject_frame_object(
                tok,
                FsmErrorCode.SCHEMA_VIOLATION,
                "Top-level frame must be a JSON object",
                events,
            )
            return

        amendment_id = raw.get("amendment_id")
        flight_no = raw.get("flight_no")
        policy_version = raw.get("policy_version")
        leg_raw = raw.get("leg_amendment")
        waypoints_raw = raw.get("waypoints")
        alt_raw = raw.get("alternate")

        if not isinstance(amendment_id, str) or not amendment_id.strip():
            self._reject_frame_object(tok, FsmErrorCode.SCHEMA_VIOLATION, "Missing or empty amendment_id", events)
            return
        if not isinstance(flight_no, str) or not flight_no.strip():
            self._reject_frame_object(
                tok,
                FsmErrorCode.SCHEMA_VIOLATION,
                "Missing or empty flight_no",
                events,
                amendment_id=amendment_id,
            )
            return
        flight_no_norm = flight_no.strip().upper()
        if self._bound_flight_no is not None and flight_no_norm != self._bound_flight_no:
            self._reject_frame_object(
                tok,
                FsmErrorCode.SCHEMA_VIOLATION,
                f"Flight number mismatch: expected {self._bound_flight_no}, got {flight_no_norm}",
                events,
                amendment_id=amendment_id,
            )
            return

        if isinstance(policy_version, bool) or not isinstance(policy_version, int) or policy_version <= 0:
            self._reject_frame_object(
                tok,
                FsmErrorCode.SCHEMA_VIOLATION,
                "policy_version must be a positive integer",
                events,
                amendment_id=amendment_id,
            )
            return
        if self._bound_policy_version is not None and policy_version != self._bound_policy_version:
            self._reject_frame_object(
                tok,
                FsmErrorCode.STALE_POLICY_VERSION,
                f"Stale policy_version={policy_version}; active release requires version {self._bound_policy_version}",
                events,
                amendment_id=amendment_id,
                policy_version=policy_version,
            )
            return

        leg_plan, leg_err = self._parse_leg(leg_raw)
        if leg_plan is None:
            code, msg = leg_err
            self._reject_frame_object(
                tok,
                code,
                msg,
                events,
                amendment_id=amendment_id,
                policy_version=policy_version,
            )
            return

        waypoints, wp_err = self._parse_waypoints(waypoints_raw)
        if waypoints is None:
            code, msg = wp_err
            self._reject_frame_object(
                tok,
                code,
                msg,
                events,
                amendment_id=amendment_id,
                policy_version=policy_version,
            )
            return

        alternate, alt_err = self._parse_alternate(alt_raw)
        if alternate is None:
            code, msg = alt_err
            self._reject_frame_object(
                tok,
                code,
                msg,
                events,
                amendment_id=amendment_id,
                policy_version=policy_version,
            )
            return

        amendment = LegAmendment(
            amendment_id=amendment_id.strip(),
            flight_no=flight_no_norm,
            policy_version=policy_version,
            leg=leg_plan,
            waypoints=waypoints,
            alternate=alternate,
            start_byte=self._frame_start_byte,
            end_byte=tok.end_byte,
            start_cp=self._frame_start_cp,
            end_cp=tok.end_cp,
        )
        self._frames_parsed += 1
        events.append(
            FsmEvent(
                kind=FsmEventKind.AMENDMENT_PARSED,
                start_byte=self._frame_start_byte,
                end_byte=tok.end_byte,
                start_cp=self._frame_start_cp,
                end_cp=tok.end_cp,
                amendment=amendment,
                policy_version=policy_version,
                amendment_id=amendment.amendment_id,
            )
        )

    def _parse_leg(self, raw: Any) -> Tuple[Optional[LegFuelPlan], Tuple[FsmErrorCode, str]]:
        if not isinstance(raw, dict):
            return None, (FsmErrorCode.SCHEMA_VIOLATION, "leg_amendment must be an object")
        origin = raw.get("origin")
        dest = raw.get("destination")
        if not isinstance(origin, str) or not _ICAO_RE.match(origin):
            return None, (FsmErrorCode.INVALID_WAYPOINT_OR_ICAO, f"Invalid origin ICAO code: {origin!r}")
        if not isinstance(dest, str) or not _ICAO_RE.match(dest):
            return None, (FsmErrorCode.INVALID_WAYPOINT_OR_ICAO, f"Invalid destination ICAO code: {dest!r}")
        if origin == dest:
            return None, (FsmErrorCode.INVALID_WAYPOINT_OR_ICAO, "Origin and destination ICAO cannot be identical")

        fl = raw.get("flight_level")
        if isinstance(fl, bool) or not isinstance(fl, int) or not (10 <= fl <= 450):
            return None, (FsmErrorCode.INVALID_WAYPOINT_OR_ICAO, f"Invalid flight_level: {fl!r}")

        fuel_fields = (
            "trip_fuel_kg",
            "contingency_fuel_kg",
            "alternate_fuel_kg",
            "final_reserve_kg",
            "taxi_fuel_kg",
            "block_fuel_kg",
        )
        parsed_fuels: Dict[str, float] = {}
        for key in fuel_fields:
            val = raw.get(key)
            if isinstance(val, bool) or not isinstance(val, (int, float)):
                return None, (FsmErrorCode.SCHEMA_VIOLATION, f"Fuel field {key} must be numeric")
            parsed_fuels[key] = float(val)

        reason = raw.get("reason", "")
        if not isinstance(reason, str):
            return None, (FsmErrorCode.SCHEMA_VIOLATION, "leg_amendment.reason must be a string")

        return (
            LegFuelPlan(
                origin=origin,
                destination=dest,
                flight_level=fl,
                trip_fuel_kg=parsed_fuels["trip_fuel_kg"],
                contingency_fuel_kg=parsed_fuels["contingency_fuel_kg"],
                alternate_fuel_kg=parsed_fuels["alternate_fuel_kg"],
                final_reserve_kg=parsed_fuels["final_reserve_kg"],
                taxi_fuel_kg=parsed_fuels["taxi_fuel_kg"],
                block_fuel_kg=parsed_fuels["block_fuel_kg"],
                reason=reason,
            ),
            (FsmErrorCode.SCHEMA_VIOLATION, ""),
        )

    def _parse_waypoints(
        self, raw: Any
    ) -> Tuple[Optional[Tuple[WaypointFix, ...]], Tuple[FsmErrorCode, str]]:
        if not isinstance(raw, list) or len(raw) < 2:
            return None, (FsmErrorCode.INVALID_WAYPOINT_OR_ICAO, "waypoints must be a list of at least 2 fixes")
        out: List[WaypointFix] = []
        prev_eto = 0
        for idx, item in enumerate(raw):
            if not isinstance(item, dict):
                return None, (FsmErrorCode.SCHEMA_VIOLATION, f"waypoint[{idx}] must be an object")
            code = item.get("code")
            if not isinstance(code, str) or not _WAYPOINT_RE.match(code):
                return None, (FsmErrorCode.INVALID_WAYPOINT_OR_ICAO, f"Invalid waypoint code at index {idx}: {code!r}")
            lat = item.get("lat")
            lon = item.get("lon")
            fl = item.get("fl")
            eto = item.get("eto_min")
            if isinstance(lat, bool) or not isinstance(lat, (int, float)) or not (-90.0 <= float(lat) <= 90.0):
                return None, (FsmErrorCode.INVALID_WAYPOINT_OR_ICAO, f"Invalid lat at waypoint {code}")
            if isinstance(lon, bool) or not isinstance(lon, (int, float)) or not (-180.0 <= float(lon) <= 180.0):
                return None, (FsmErrorCode.INVALID_WAYPOINT_OR_ICAO, f"Invalid lon at waypoint {code}")
            if isinstance(fl, bool) or not isinstance(fl, int) or not (10 <= fl <= 450):
                return None, (FsmErrorCode.INVALID_WAYPOINT_OR_ICAO, f"Invalid flight level at waypoint {code}")
            if isinstance(eto, bool) or not isinstance(eto, int) or eto <= prev_eto:
                return None, (
                    FsmErrorCode.INVALID_WAYPOINT_OR_ICAO,
                    f"Non-monotonic eto_min at waypoint {code}: {eto} <= {prev_eto}",
                )
            prev_eto = eto
            out.append(
                WaypointFix(
                    code=code,
                    lat=float(lat),
                    lon=float(lon),
                    flight_level=fl,
                    eto_min=eto,
                )
            )
        return tuple(out), (FsmErrorCode.SCHEMA_VIOLATION, "")

    def _parse_alternate(
        self, raw: Any
    ) -> Tuple[Optional[AlternateAirport], Tuple[FsmErrorCode, str]]:
        if not isinstance(raw, dict):
            return None, (FsmErrorCode.SCHEMA_VIOLATION, "alternate must be an object")
        icao = raw.get("icao")
        name = raw.get("name")
        weather_ok = raw.get("min_weather_ok")
        runway = raw.get("runway_length_m")
        if not isinstance(icao, str) or not _ICAO_RE.match(icao):
            return None, (FsmErrorCode.INVALID_WAYPOINT_OR_ICAO, f"Invalid alternate ICAO: {icao!r}")
        if not isinstance(name, str) or not name.strip():
            return None, (FsmErrorCode.SCHEMA_VIOLATION, "Alternate airport name must be a non-empty string")
        if not isinstance(weather_ok, bool):
            return None, (FsmErrorCode.SCHEMA_VIOLATION, "alternate.min_weather_ok must be boolean")
        if isinstance(runway, bool) or not isinstance(runway, int) or runway <= 0:
            return None, (FsmErrorCode.INVALID_WAYPOINT_OR_ICAO, f"Invalid alternate runway_length_m: {runway!r}")
        return (
            AlternateAirport(
                icao=icao,
                name=name.strip(),
                min_weather_ok=weather_ok,
                runway_length_m=runway,
            ),
            (FsmErrorCode.SCHEMA_VIOLATION, ""),
        )

    def _reject_syntax(self, tok: JsonToken, reason: str, events: List[FsmEvent]) -> None:
        self._reject_with_code(tok, FsmErrorCode.MALFORMED_JSON, reason, events, needs_cursor_resync=True)

    def _reject_with_code(
        self,
        tok: JsonToken,
        code: FsmErrorCode,
        reason: str,
        events: List[FsmEvent],
        needs_cursor_resync: bool,
    ) -> None:
        self._frames_rejected += 1
        self._stack.clear()
        self._state = FsmState.AWAITING_RESYNC if needs_cursor_resync else FsmState.IDLE
        events.append(
            FsmEvent(
                kind=FsmEventKind.FRAME_REJECTED,
                start_byte=self._frame_start_byte if self._frame_start_byte else tok.start_byte,
                end_byte=tok.end_byte,
                start_cp=self._frame_start_cp if self._frame_start_cp else tok.start_cp,
                end_cp=tok.end_cp,
                error_code=code,
                reason=reason,
                needs_cursor_resync=needs_cursor_resync,
            )
        )

    def _reject_frame_object(
        self,
        tok: JsonToken,
        code: FsmErrorCode,
        reason: str,
        events: List[FsmEvent],
        amendment_id: Optional[str] = None,
        policy_version: Optional[int] = None,
    ) -> None:
        self._frames_rejected += 1
        events.append(
            FsmEvent(
                kind=FsmEventKind.FRAME_REJECTED,
                start_byte=self._frame_start_byte,
                end_byte=tok.end_byte,
                start_cp=self._frame_start_cp,
                end_cp=tok.end_cp,
                error_code=code,
                reason=reason,
                policy_version=policy_version,
                amendment_id=amendment_id,
                needs_cursor_resync=False,
            )
        )

    @staticmethod
    def _map_cursor_error(code: Optional[CursorErrorCode]) -> FsmErrorCode:
        if code == CursorErrorCode.DEPTH_LIMIT_EXCEEDED:
            return FsmErrorCode.DEPTH_LIMIT_EXCEEDED
        if code == CursorErrorCode.TOKEN_LIMIT_EXCEEDED:
            return FsmErrorCode.TOKEN_LIMIT_EXCEEDED
        if code == CursorErrorCode.TRUNCATED_EOF:
            return FsmErrorCode.TRUNCATED_EOF
        return FsmErrorCode.MALFORMED_JSON
