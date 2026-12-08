import base64
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import re
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlparse

from flight_dispatch_stream.dispatch_store import DispatchStoreError, StoreErrorCode
from flight_dispatch_stream.runtime import FlightDispatchRuntime

_CHUNKS_PATH_RE = re.compile(r"^/api/v1/releases/([^/]+)/chunks$")
_AMENDMENTS_PATH_RE = re.compile(r"^/api/v1/releases/([^/]+)/amendments$")
_ABORT_PATH_RE = re.compile(r"^/api/v1/releases/([^/]+)/abort$")

ROUTES_CATALOG: List[Dict[str, str]] = [
    {"method": "GET", "path": "/healthz", "description": "Service health and runtime metrics"},
    {"method": "GET", "path": "/routes", "description": "Available HTTP API endpoints"},
    {"method": "POST", "path": "/api/v1/fuel-policies", "description": "Publish versioned aircraft fuel policy"},
    {"method": "POST", "path": "/api/v1/releases", "description": "Create flight release bound to policy version"},
    {"method": "POST", "path": "/api/v1/releases/<id>/chunks", "description": "Ingest streaming JSON dispatch chunk"},
    {"method": "GET", "path": "/api/v1/releases/<id>/amendments", "description": "List committed amendments and quarantine"},
    {"method": "POST", "path": "/api/v1/releases/<id>/abort", "description": "Abort release and roll back amendments"},
]


class DispatchHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True

    def __init__(
        self,
        server_address: Tuple[str, int],
        runtime: FlightDispatchRuntime,
    ) -> None:
        self.runtime = runtime
        super().__init__(server_address, DispatchRequestHandler)


class DispatchRequestHandler(BaseHTTPRequestHandler):
    server: DispatchHTTPServer  # type: ignore[assignment]

    def log_message(self, format: str, *args: Any) -> None:
        return

    def do_GET(self) -> None:
        path = urlparse(self.path).path
        if path == "/healthz":
            self._send_json(HTTPStatus.OK, self.server.runtime.health_snapshot())
            return
        if path == "/routes":
            self._send_json(HTTPStatus.OK, {"routes": ROUTES_CATALOG})
            return

        match = _AMENDMENTS_PATH_RE.match(path)
        if match:
            release_id = match.group(1)
            try:
                report = self.server.runtime.get_release_report(release_id)
            except DispatchStoreError as exc:
                self._send_store_error(exc)
                return
            self._send_json(HTTPStatus.OK, report)
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": "NOT_FOUND", "path": path})

    def do_POST(self) -> None:
        path = urlparse(self.path).path
        body, err = self._read_json_body()
        if err is not None:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "INVALID_JSON_BODY", "message": err})
            return
        assert body is not None

        if path == "/api/v1/fuel-policies":
            self._handle_publish_policy(body)
            return
        if path == "/api/v1/releases":
            self._handle_create_release(body)
            return

        chunks_match = _CHUNKS_PATH_RE.match(path)
        if chunks_match:
            self._handle_ingest_chunk(chunks_match.group(1), body)
            return

        abort_match = _ABORT_PATH_RE.match(path)
        if abort_match:
            self._handle_abort_release(abort_match.group(1), body)
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": "NOT_FOUND", "path": path})

    def _handle_publish_policy(self, body: Dict[str, Any]) -> None:
        required = (
            "aircraft_type",
            "min_contingency_ratio",
            "min_final_reserve_kg",
            "min_extra_margin_kg",
            "max_block_fuel_kg",
            "min_runway_length_m",
        )
        missing = [k for k in required if k not in body]
        if missing:
            self._send_json(
                HTTPStatus.BAD_REQUEST,
                {"error": "MISSING_FIELDS", "fields": missing},
            )
            return
        try:
            policy, upgraded = self.server.runtime.publish_fuel_policy(
                aircraft_type=str(body["aircraft_type"]),
                min_contingency_ratio=float(body["min_contingency_ratio"]),
                min_final_reserve_kg=float(body["min_final_reserve_kg"]),
                min_extra_margin_kg=float(body["min_extra_margin_kg"]),
                max_block_fuel_kg=float(body["max_block_fuel_kg"]),
                min_runway_length_m=int(body["min_runway_length_m"]),
                updated_by=str(body.get("updated_by", "api_user")),
                upgrade_active_releases=bool(body.get("upgrade_active_releases", False)),
            )
        except (TypeError, ValueError) as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "INVALID_PARAMS", "message": str(exc)})
            return
        except DispatchStoreError as exc:
            self._send_store_error(exc)
            return

        self._send_json(
            HTTPStatus.CREATED,
            {
                "policy": {
                    "aircraft_type": policy.aircraft_type,
                    "policy_version": policy.policy_version,
                    "min_contingency_ratio": policy.min_contingency_ratio,
                    "min_final_reserve_kg": policy.min_final_reserve_kg,
                    "min_extra_margin_kg": policy.min_extra_margin_kg,
                    "max_block_fuel_kg": policy.max_block_fuel_kg,
                    "min_runway_length_m": policy.min_runway_length_m,
                    "updated_by": policy.updated_by,
                },
                "upgraded_releases": upgraded,
            },
        )

    def _handle_create_release(self, body: Dict[str, Any]) -> None:
        required = ("release_id", "flight_no", "aircraft_type")
        missing = [k for k in required if k not in body]
        if missing:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "MISSING_FIELDS", "fields": missing})
            return
        pol_ver = body.get("policy_version")
        try:
            release = self.server.runtime.create_release(
                release_id=str(body["release_id"]),
                flight_no=str(body["flight_no"]),
                aircraft_type=str(body["aircraft_type"]),
                dispatcher_id=str(body.get("dispatcher_id", "DISP-API")),
                policy_version=int(pol_ver) if pol_ver is not None else None,
            )
        except (TypeError, ValueError) as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "INVALID_PARAMS", "message": str(exc)})
            return
        except DispatchStoreError as exc:
            self._send_store_error(exc)
            return

        self._send_json(
            HTTPStatus.CREATED,
            {
                "release_id": release.release_id,
                "flight_no": release.flight_no,
                "aircraft_type": release.aircraft_type,
                "bound_policy_version": release.bound_policy_version,
                "revision": release.revision,
                "status": release.status.value,
            },
        )

    def _handle_ingest_chunk(self, release_id: str, body: Dict[str, Any]) -> None:
        if "chunk_b64" in body:
            try:
                raw_bytes = base64.b64decode(str(body["chunk_b64"]), validate=True)
            except Exception as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "INVALID_BASE64", "message": str(exc)})
                return
        elif "chunk_text" in body:
            raw_bytes = str(body["chunk_text"]).encode("utf-8")
        else:
            self._send_json(
                HTTPStatus.BAD_REQUEST,
                {"error": "MISSING_CHUNK", "message": "Provide 'chunk_text' or 'chunk_b64'"},
            )
            return

        is_eof = bool(body.get("eof", False))
        reject_bp = bool(body.get("reject_on_backpressure", False))
        try:
            result = self.server.runtime.ingest_chunk(
                release_id=release_id,
                payload=raw_bytes,
                is_eof=is_eof,
                reject_on_backpressure=reject_bp,
            )
        except DispatchStoreError as exc:
            self._send_store_error(exc)
            return

        status = HTTPStatus.OK if result.accepted_by_buffer else HTTPStatus.TOO_MANY_REQUESTS
        if result.quarantined and any(q.code.value == "RELEASE_ABORTED" for q in result.quarantined):
            status = HTTPStatus.CONFLICT

        self._send_json(
            status,
            {
                "release_id": result.release_id,
                "accepted_by_buffer": result.accepted_by_buffer,
                "watermark": result.push_receipt.watermark.value,
                "backpressure_active": result.push_receipt.backpressure_active,
                "buffered_partial_frame": result.buffered_partial_frame,
                "release_revision": result.release_revision,
                "bound_policy_version": result.bound_policy_version,
                "byte_offset": result.byte_offset,
                "codepoint_offset": result.codepoint_offset,
                "committed": [
                    {
                        "amendment_id": c.amendment_id,
                        "release_revision": c.release_revision,
                        "idempotent_hit": c.idempotent_hit,
                        "policy_version": c.policy_version,
                        "margin_kg": c.margin_kg,
                    }
                    for c in result.committed
                ],
                "quarantined": [
                    {
                        "entry_id": q.entry_id,
                        "code": q.code.value,
                        "reason": q.reason,
                        "start_byte_offset": q.start_byte_offset,
                        "end_byte_offset": q.end_byte_offset,
                        "amendment_id": q.amendment_id,
                    }
                    for q in result.quarantined
                ],
            },
        )

    def _handle_abort_release(self, release_id: str, body: Dict[str, Any]) -> None:
        reason = str(body.get("reason", "dispatcher_abort"))
        exp_rev = body.get("expected_revision")
        try:
            rel, rolled = self.server.runtime.abort_release(
                release_id=release_id,
                reason=reason,
                expected_revision=int(exp_rev) if exp_rev is not None else None,
            )
        except DispatchStoreError as exc:
            self._send_store_error(exc)
            return
        self._send_json(
            HTTPStatus.OK,
            {
                "release_id": rel.release_id,
                "status": rel.status.value,
                "revision": rel.revision,
                "rolled_back_amendments": rolled,
            },
        )

    def _read_json_body(self) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
        raw_len = self.headers.get("Content-Length", "0")
        try:
            length = int(raw_len)
        except ValueError:
            return None, "Invalid Content-Length header"
        if length < 0 or length > 2_097_152:
            return None, "Request body exceeds 2 MiB limit"
        raw = self.rfile.read(length) if length > 0 else b"{}"
        try:
            parsed = json.loads(raw.decode("utf-8"))
        except Exception as exc:
            return None, str(exc)
        if not isinstance(parsed, dict):
            return None, "JSON request body must be an object"
        return parsed, None

    def _send_store_error(self, exc: DispatchStoreError) -> None:
        if exc.error_code in (StoreErrorCode.RELEASE_NOT_FOUND, StoreErrorCode.POLICY_NOT_FOUND):
            status = HTTPStatus.NOT_FOUND
        elif exc.error_code in (
            StoreErrorCode.RELEASE_ALREADY_EXISTS,
            StoreErrorCode.REVISION_CONFLICT,
            StoreErrorCode.RELEASE_ABORTED,
            StoreErrorCode.STALE_POLICY_VERSION,
            StoreErrorCode.IDEMPOTENT_CONFLICT,
            StoreErrorCode.POLICY_PUBLISH_ROLLED_BACK,
        ):
            status = HTTPStatus.CONFLICT
        else:
            status = HTTPStatus.BAD_REQUEST
        self._send_json(status, {"error": exc.error_code.value, "message": exc.message})

    def _send_json(self, status: HTTPStatus, payload: Dict[str, Any]) -> None:
        encoded = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(int(status))
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)


def create_http_server(
    runtime: FlightDispatchRuntime,
    host: str = "127.0.0.1",
    port: int = 8000,
) -> DispatchHTTPServer:
    return DispatchHTTPServer((host, port), runtime)
