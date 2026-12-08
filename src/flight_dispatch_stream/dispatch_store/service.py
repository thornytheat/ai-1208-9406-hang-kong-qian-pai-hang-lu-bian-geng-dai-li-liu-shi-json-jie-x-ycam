import hashlib
import json
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

from flight_dispatch_stream.dispatch_store.contracts import (
    AuditLogEntry,
    CommitReceipt,
    CommittedAmendmentRecord,
    DispatchStoreError,
    FlightReleaseRecord,
    FuelPolicyRecord,
    QuarantineAuditRecord,
    ReleaseStatus,
    StoreErrorCode,
)


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _canonical_hash(payload: Dict[str, Any]) -> str:
    encoded = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


class DispatchStore:
    """SQLite WAL persistence for fuel policy versions, release checkpoints, and idempotent commits."""

    def __init__(self, db_path: str | Path) -> None:
        self._db_path = Path(db_path)
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            str(self._db_path),
            check_same_thread=False,
            isolation_level=None,
        )
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    @property
    def db_path(self) -> Path:
        return self._db_path

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA synchronous=NORMAL;")
            self._conn.execute("PRAGMA foreign_keys=ON;")
            self._conn.execute("PRAGMA busy_timeout=5000;")
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS fuel_policies (
                    aircraft_type TEXT NOT NULL,
                    policy_version INTEGER NOT NULL,
                    min_contingency_ratio REAL NOT NULL,
                    min_final_reserve_kg REAL NOT NULL,
                    min_extra_margin_kg REAL NOT NULL,
                    max_block_fuel_kg REAL NOT NULL,
                    min_runway_length_m INTEGER NOT NULL,
                    updated_by TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    PRIMARY KEY (aircraft_type, policy_version)
                );

                CREATE TABLE IF NOT EXISTS flight_releases (
                    release_id TEXT PRIMARY KEY,
                    flight_no TEXT NOT NULL,
                    aircraft_type TEXT NOT NULL,
                    dispatcher_id TEXT NOT NULL,
                    bound_policy_version INTEGER NOT NULL,
                    revision INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    last_byte_offset INTEGER NOT NULL DEFAULT 0,
                    last_codepoint_offset INTEGER NOT NULL DEFAULT 0,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS committed_amendments (
                    release_id TEXT NOT NULL,
                    amendment_id TEXT NOT NULL,
                    payload_hash TEXT NOT NULL,
                    policy_version INTEGER NOT NULL,
                    margin_kg REAL NOT NULL,
                    release_revision INTEGER NOT NULL,
                    origin TEXT NOT NULL,
                    destination TEXT NOT NULL,
                    alternate_icao TEXT NOT NULL,
                    waypoint_count INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    committed_at TEXT NOT NULL,
                    PRIMARY KEY (release_id, amendment_id),
                    FOREIGN KEY (release_id) REFERENCES flight_releases(release_id)
                );

                CREATE TABLE IF NOT EXISTS quarantined_frames (
                    quarantine_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    release_id TEXT NOT NULL,
                    error_code TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    start_byte_offset INTEGER NOT NULL,
                    end_byte_offset INTEGER NOT NULL,
                    policy_version INTEGER,
                    raw_excerpt TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS dispatch_audit_log (
                    audit_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    release_id TEXT,
                    event_type TEXT NOT NULL,
                    detail_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                """
            )

    def journal_mode(self) -> str:
        with self._lock:
            row = self._conn.execute("PRAGMA journal_mode;").fetchone()
            return str(row[0]).lower() if row else ""

    def publish_fuel_policy(
        self,
        aircraft_type: str,
        min_contingency_ratio: float,
        min_final_reserve_kg: float,
        min_extra_margin_kg: float,
        max_block_fuel_kg: float,
        min_runway_length_m: int,
        updated_by: str = "system",
    ) -> FuelPolicyRecord:
        ac = self._validate_policy_params(
            aircraft_type,
            min_contingency_ratio,
            min_final_reserve_kg,
            min_extra_margin_kg,
            max_block_fuel_kg,
            min_runway_length_m,
        )

        now = _utc_now()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                row = self._conn.execute(
                    "SELECT COALESCE(MAX(policy_version), 0) AS max_ver FROM fuel_policies WHERE aircraft_type = ?",
                    (ac,),
                ).fetchone()
                next_ver = int(row["max_ver"]) + 1
                self._conn.execute(
                    """
                    INSERT INTO fuel_policies (
                        aircraft_type, policy_version, min_contingency_ratio,
                        min_final_reserve_kg, min_extra_margin_kg, max_block_fuel_kg,
                        min_runway_length_m, updated_by, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        ac,
                        next_ver,
                        min_contingency_ratio,
                        min_final_reserve_kg,
                        min_extra_margin_kg,
                        max_block_fuel_kg,
                        min_runway_length_m,
                        updated_by,
                        now,
                    ),
                )
                self._write_audit_tx(
                    None,
                    "POLICY_PUBLISHED",
                    {"aircraft_type": ac, "policy_version": next_ver, "updated_by": updated_by},
                    now,
                )
                self._conn.execute("COMMIT;")
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise
            return FuelPolicyRecord(
                aircraft_type=ac,
                policy_version=next_ver,
                min_contingency_ratio=min_contingency_ratio,
                min_final_reserve_kg=min_final_reserve_kg,
                min_extra_margin_kg=min_extra_margin_kg,
                max_block_fuel_kg=max_block_fuel_kg,
                min_runway_length_m=min_runway_length_m,
                updated_by=updated_by,
                created_at=now,
            )

    def _validate_policy_params(
        self,
        aircraft_type: str,
        min_contingency_ratio: float,
        min_final_reserve_kg: float,
        min_extra_margin_kg: float,
        max_block_fuel_kg: float,
        min_runway_length_m: int,
    ) -> str:
        ac = aircraft_type.strip().upper()
        if not ac or min_contingency_ratio < 0.0 or min_final_reserve_kg <= 0.0:
            raise DispatchStoreError(
                StoreErrorCode.INVALID_POLICY_PARAMS,
                "Invalid aircraft type or fuel reserve parameters",
            )
        if min_extra_margin_kg < 0.0 or max_block_fuel_kg <= min_final_reserve_kg or min_runway_length_m < 1000:
            raise DispatchStoreError(
                StoreErrorCode.INVALID_POLICY_PARAMS,
                "Invalid margin, block fuel ceiling, or runway length parameters",
            )
        return ac

    def publish_fuel_policy_atomic(
        self,
        aircraft_type: str,
        min_contingency_ratio: float,
        min_final_reserve_kg: float,
        min_extra_margin_kg: float,
        max_block_fuel_kg: float,
        min_runway_length_m: int,
        updated_by: str = "system",
        upgrade_active_releases: bool = False,
        failure_hook: Optional[Callable[[int], None]] = None,
    ) -> Tuple[FuelPolicyRecord, List[str]]:
        """Publish a new policy version and optionally rebind ACTIVE releases in ONE transaction.

        Acceptance boundary semantics: by default ``upgrade_active_releases`` is False, so releases
        already accepted (created) before the upgrade keep their bound policy version and keep being
        adjudicated under the old rules. Any error — including an injected ``failure_hook`` failure
        during the upgrade phase — rolls back the whole transaction, leaving the original policy
        versions and release bindings untouched.
        """
        ac = self._validate_policy_params(
            aircraft_type,
            min_contingency_ratio,
            min_final_reserve_kg,
            min_extra_margin_kg,
            max_block_fuel_kg,
            min_runway_length_m,
        )
        now = _utc_now()
        upgraded_ids: List[str] = []
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                row = self._conn.execute(
                    "SELECT COALESCE(MAX(policy_version), 0) AS max_ver FROM fuel_policies WHERE aircraft_type = ?",
                    (ac,),
                ).fetchone()
                next_ver = int(row["max_ver"]) + 1
                self._conn.execute(
                    """
                    INSERT INTO fuel_policies (
                        aircraft_type, policy_version, min_contingency_ratio,
                        min_final_reserve_kg, min_extra_margin_kg, max_block_fuel_kg,
                        min_runway_length_m, updated_by, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        ac,
                        next_ver,
                        min_contingency_ratio,
                        min_final_reserve_kg,
                        min_extra_margin_kg,
                        max_block_fuel_kg,
                        min_runway_length_m,
                        updated_by,
                        now,
                    ),
                )
                self._write_audit_tx(
                    None,
                    "POLICY_PUBLISHED",
                    {"aircraft_type": ac, "policy_version": next_ver, "updated_by": updated_by},
                    now,
                )

                if upgrade_active_releases:
                    active_rows = self._conn.execute(
                        """
                        SELECT * FROM flight_releases
                        WHERE aircraft_type = ? AND status = ?
                        ORDER BY release_id ASC
                        """,
                        (ac, ReleaseStatus.ACTIVE.value),
                    ).fetchall()
                    for rel_row in active_rows:
                        rid = rel_row["release_id"]
                        if failure_hook is not None:
                            failure_hook(rid)
                        current_rev = int(rel_row["revision"])
                        self._conn.execute(
                            """
                            UPDATE flight_releases
                            SET bound_policy_version = ?, revision = ?, updated_at = ?
                            WHERE release_id = ? AND revision = ?
                            """,
                            (next_ver, current_rev + 1, now, rid, current_rev),
                        )
                        upgraded_ids.append(rid)
                        self._write_audit_tx(
                            rid,
                            "RELEASE_POLICY_UPGRADED",
                            {
                                "old_policy_version": int(rel_row["bound_policy_version"]),
                                "new_policy_version": next_ver,
                                "revision": current_rev + 1,
                            },
                            now,
                        )

                self._conn.execute("COMMIT;")
            except Exception as exc:
                self._conn.execute("ROLLBACK;")
                if isinstance(exc, DispatchStoreError):
                    raise
                raise DispatchStoreError(
                    StoreErrorCode.POLICY_PUBLISH_ROLLED_BACK,
                    f"Policy publish for {ac} failed and was rolled back: {exc}",
                ) from exc
            policy = FuelPolicyRecord(
                aircraft_type=ac,
                policy_version=next_ver,
                min_contingency_ratio=min_contingency_ratio,
                min_final_reserve_kg=min_final_reserve_kg,
                min_extra_margin_kg=min_extra_margin_kg,
                max_block_fuel_kg=max_block_fuel_kg,
                min_runway_length_m=min_runway_length_m,
                updated_by=updated_by,
                created_at=now,
            )
            return policy, upgraded_ids

    def get_fuel_policy(
        self,
        aircraft_type: str,
        policy_version: Optional[int] = None,
    ) -> FuelPolicyRecord:
        ac = aircraft_type.strip().upper()
        with self._lock:
            if policy_version is None:
                row = self._conn.execute(
                    """
                    SELECT * FROM fuel_policies
                    WHERE aircraft_type = ?
                    ORDER BY policy_version DESC LIMIT 1
                    """,
                    (ac,),
                ).fetchone()
            else:
                row = self._conn.execute(
                    """
                    SELECT * FROM fuel_policies
                    WHERE aircraft_type = ? AND policy_version = ?
                    """,
                    (ac, policy_version),
                ).fetchone()
            if row is None:
                raise DispatchStoreError(
                    StoreErrorCode.POLICY_NOT_FOUND,
                    f"Fuel policy not found for {ac} version={policy_version}",
                )
            return self._row_to_policy(row)

    def create_release(
        self,
        release_id: str,
        flight_no: str,
        aircraft_type: str,
        dispatcher_id: str,
        policy_version: Optional[int] = None,
    ) -> FlightReleaseRecord:
        ac = aircraft_type.strip().upper()
        fl = flight_no.strip().upper()
        now = _utc_now()
        with self._lock:
            policy = self.get_fuel_policy(ac, policy_version)
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                existing = self._conn.execute(
                    "SELECT release_id FROM flight_releases WHERE release_id = ?",
                    (release_id,),
                ).fetchone()
                if existing is not None:
                    raise DispatchStoreError(
                        StoreErrorCode.RELEASE_ALREADY_EXISTS,
                        f"Release {release_id} already exists",
                    )
                self._conn.execute(
                    """
                    INSERT INTO flight_releases (
                        release_id, flight_no, aircraft_type, dispatcher_id,
                        bound_policy_version, revision, status,
                        last_byte_offset, last_codepoint_offset, updated_at
                    ) VALUES (?, ?, ?, ?, ?, 1, ?, 0, 0, ?)
                    """,
                    (
                        release_id,
                        fl,
                        ac,
                        dispatcher_id,
                        policy.policy_version,
                        ReleaseStatus.ACTIVE.value,
                        now,
                    ),
                )
                self._write_audit_tx(
                    release_id,
                    "RELEASE_CREATED",
                    {
                        "flight_no": fl,
                        "aircraft_type": ac,
                        "bound_policy_version": policy.policy_version,
                    },
                    now,
                )
                self._conn.execute("COMMIT;")
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise
            return self.get_release(release_id)

    def get_release(self, release_id: str) -> FlightReleaseRecord:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM flight_releases WHERE release_id = ?",
                (release_id,),
            ).fetchone()
            if row is None:
                raise DispatchStoreError(
                    StoreErrorCode.RELEASE_NOT_FOUND,
                    f"Release {release_id} not found",
                )
            return self._row_to_release(row)

    def list_releases(self) -> List[FlightReleaseRecord]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM flight_releases ORDER BY updated_at DESC, release_id ASC"
            ).fetchall()
            return [self._row_to_release(r) for r in rows]

    def upgrade_release_policy(
        self,
        release_id: str,
        new_policy_version: int,
        expected_revision: int,
    ) -> FlightReleaseRecord:
        now = _utc_now()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                rel_row = self._conn.execute(
                    "SELECT * FROM flight_releases WHERE release_id = ?",
                    (release_id,),
                ).fetchone()
                if rel_row is None:
                    raise DispatchStoreError(
                        StoreErrorCode.RELEASE_NOT_FOUND,
                        f"Release {release_id} not found",
                    )
                if rel_row["status"] != ReleaseStatus.ACTIVE.value:
                    raise DispatchStoreError(
                        StoreErrorCode.RELEASE_ABORTED,
                        f"Release {release_id} is not ACTIVE (status={rel_row['status']})",
                    )
                if int(rel_row["revision"]) != expected_revision:
                    raise DispatchStoreError(
                        StoreErrorCode.REVISION_CONFLICT,
                        f"Expected revision {expected_revision}, actual {rel_row['revision']}",
                    )
                pol_row = self._conn.execute(
                    "SELECT policy_version FROM fuel_policies WHERE aircraft_type = ? AND policy_version = ?",
                    (rel_row["aircraft_type"], new_policy_version),
                ).fetchone()
                if pol_row is None:
                    raise DispatchStoreError(
                        StoreErrorCode.POLICY_NOT_FOUND,
                        f"Policy version {new_policy_version} missing for {rel_row['aircraft_type']}",
                    )
                next_rev = expected_revision + 1
                self._conn.execute(
                    """
                    UPDATE flight_releases
                    SET bound_policy_version = ?, revision = ?, updated_at = ?
                    WHERE release_id = ? AND revision = ?
                    """,
                    (new_policy_version, next_rev, now, release_id, expected_revision),
                )
                self._write_audit_tx(
                    release_id,
                    "RELEASE_POLICY_UPGRADED",
                    {
                        "old_policy_version": int(rel_row["bound_policy_version"]),
                        "new_policy_version": new_policy_version,
                        "revision": next_rev,
                    },
                    now,
                )
                self._conn.execute("COMMIT;")
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise
            return self.get_release(release_id)

    def commit_amendment(
        self,
        release_id: str,
        amendment_id: str,
        policy_version: int,
        margin_kg: float,
        origin: str,
        destination: str,
        alternate_icao: str,
        waypoint_count: int,
        payload: Dict[str, Any],
        expected_revision: Optional[int] = None,
        byte_offset: Optional[int] = None,
        codepoint_offset: Optional[int] = None,
    ) -> CommitReceipt:
        payload_hash = _canonical_hash(payload)
        payload_json = json.dumps(payload, sort_keys=True, ensure_ascii=False)
        now = _utc_now()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                rel_row = self._conn.execute(
                    "SELECT * FROM flight_releases WHERE release_id = ?",
                    (release_id,),
                ).fetchone()
                if rel_row is None:
                    raise DispatchStoreError(
                        StoreErrorCode.RELEASE_NOT_FOUND,
                        f"Release {release_id} not found",
                    )
                if rel_row["status"] == ReleaseStatus.ABORTED.value:
                    raise DispatchStoreError(
                        StoreErrorCode.RELEASE_ABORTED,
                        f"Release {release_id} has been aborted",
                    )

                existing = self._conn.execute(
                    """
                    SELECT * FROM committed_amendments
                    WHERE release_id = ? AND amendment_id = ?
                    """,
                    (release_id, amendment_id),
                ).fetchone()
                if existing is not None:
                    if existing["payload_hash"] == payload_hash:
                        self._conn.execute("COMMIT;")
                        return CommitReceipt(
                            release_id=release_id,
                            amendment_id=amendment_id,
                            release_revision=int(existing["release_revision"]),
                            idempotent_hit=True,
                            policy_version=int(existing["policy_version"]),
                            margin_kg=float(existing["margin_kg"]),
                            payload_hash=payload_hash,
                        )
                    raise DispatchStoreError(
                        StoreErrorCode.IDEMPOTENT_CONFLICT,
                        f"Amendment {amendment_id} already exists with different payload hash",
                    )

                current_rev = int(rel_row["revision"])
                if expected_revision is not None and current_rev != expected_revision:
                    raise DispatchStoreError(
                        StoreErrorCode.REVISION_CONFLICT,
                        f"Optimistic lock failed for {release_id}: expected {expected_revision}, got {current_rev}",
                    )
                bound_ver = int(rel_row["bound_policy_version"])
                if policy_version != bound_ver:
                    raise DispatchStoreError(
                        StoreErrorCode.STALE_POLICY_VERSION,
                        f"Amendment policy_version={policy_version} does not match bound version {bound_ver}",
                    )

                next_rev = current_rev + 1
                next_byte = int(rel_row["last_byte_offset"]) if byte_offset is None else byte_offset
                next_cp = int(rel_row["last_codepoint_offset"]) if codepoint_offset is None else codepoint_offset
                self._conn.execute(
                    """
                    INSERT INTO committed_amendments (
                        release_id, amendment_id, payload_hash, policy_version,
                        margin_kg, release_revision, origin, destination,
                        alternate_icao, waypoint_count, status, payload_json, committed_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'COMMITTED', ?, ?)
                    """,
                    (
                        release_id,
                        amendment_id,
                        payload_hash,
                        policy_version,
                        margin_kg,
                        next_rev,
                        origin,
                        destination,
                        alternate_icao,
                        waypoint_count,
                        payload_json,
                        now,
                    ),
                )
                self._conn.execute(
                    """
                    UPDATE flight_releases
                    SET revision = ?, last_byte_offset = ?, last_codepoint_offset = ?, updated_at = ?
                    WHERE release_id = ? AND revision = ?
                    """,
                    (next_rev, next_byte, next_cp, now, release_id, current_rev),
                )
                self._write_audit_tx(
                    release_id,
                    "AMENDMENT_COMMITTED",
                    {
                        "amendment_id": amendment_id,
                        "policy_version": policy_version,
                        "margin_kg": round(margin_kg, 2),
                        "release_revision": next_rev,
                    },
                    now,
                )
                self._conn.execute("COMMIT;")
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise
            return CommitReceipt(
                release_id=release_id,
                amendment_id=amendment_id,
                release_revision=next_rev,
                idempotent_hit=False,
                policy_version=policy_version,
                margin_kg=margin_kg,
                payload_hash=payload_hash,
            )

    def abort_release(
        self,
        release_id: str,
        reason: str,
        expected_revision: Optional[int] = None,
    ) -> Tuple[FlightReleaseRecord, int]:
        now = _utc_now()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                rel_row = self._conn.execute(
                    "SELECT * FROM flight_releases WHERE release_id = ?",
                    (release_id,),
                ).fetchone()
                if rel_row is None:
                    raise DispatchStoreError(
                        StoreErrorCode.RELEASE_NOT_FOUND,
                        f"Release {release_id} not found",
                    )
                current_rev = int(rel_row["revision"])
                if expected_revision is not None and current_rev != expected_revision:
                    raise DispatchStoreError(
                        StoreErrorCode.REVISION_CONFLICT,
                        f"Abort expected revision {expected_revision}, got {current_rev}",
                    )
                next_rev = current_rev + 1
                cur = self._conn.execute(
                    """
                    UPDATE committed_amendments
                    SET status = 'ROLLED_BACK'
                    WHERE release_id = ? AND status = 'COMMITTED'
                    """,
                    (release_id,),
                )
                rolled_back_count = cur.rowcount
                self._conn.execute(
                    """
                    UPDATE flight_releases
                    SET status = ?, revision = ?, updated_at = ?
                    WHERE release_id = ?
                    """,
                    (ReleaseStatus.ABORTED.value, next_rev, now, release_id),
                )
                self._write_audit_tx(
                    release_id,
                    "RELEASE_ABORTED",
                    {
                        "reason": reason,
                        "rolled_back_amendments": rolled_back_count,
                        "revision": next_rev,
                    },
                    now,
                )
                self._conn.execute("COMMIT;")
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise
            return self.get_release(release_id), rolled_back_count

    def save_checkpoint(
        self,
        release_id: str,
        byte_offset: int,
        codepoint_offset: int,
    ) -> FlightReleaseRecord:
        now = _utc_now()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                rel_row = self._conn.execute(
                    "SELECT * FROM flight_releases WHERE release_id = ?",
                    (release_id,),
                ).fetchone()
                if rel_row is None:
                    raise DispatchStoreError(
                        StoreErrorCode.RELEASE_NOT_FOUND,
                        f"Release {release_id} not found",
                    )
                self._conn.execute(
                    """
                    UPDATE flight_releases
                    SET last_byte_offset = ?, last_codepoint_offset = ?, updated_at = ?
                    WHERE release_id = ?
                    """,
                    (byte_offset, codepoint_offset, now, release_id),
                )
                self._conn.execute("COMMIT;")
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise
            return self.get_release(release_id)

    def record_quarantine(
        self,
        release_id: str,
        error_code: str,
        reason: str,
        start_byte_offset: int,
        end_byte_offset: int,
        policy_version: Optional[int],
        raw_excerpt: str,
    ) -> QuarantineAuditRecord:
        now = _utc_now()
        excerpt = raw_excerpt[:240]
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                cur = self._conn.execute(
                    """
                    INSERT INTO quarantined_frames (
                        release_id, error_code, reason, start_byte_offset,
                        end_byte_offset, policy_version, raw_excerpt, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        release_id,
                        error_code,
                        reason,
                        start_byte_offset,
                        end_byte_offset,
                        policy_version,
                        excerpt,
                        now,
                    ),
                )
                qid = int(cur.lastrowid)
                self._conn.execute("COMMIT;")
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise
            return QuarantineAuditRecord(
                quarantine_id=qid,
                release_id=release_id,
                error_code=error_code,
                reason=reason,
                start_byte_offset=start_byte_offset,
                end_byte_offset=end_byte_offset,
                policy_version=policy_version,
                raw_excerpt=excerpt,
                created_at=now,
            )

    def list_amendments(self, release_id: str) -> List[CommittedAmendmentRecord]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT * FROM committed_amendments
                WHERE release_id = ?
                ORDER BY release_revision ASC, amendment_id ASC
                """,
                (release_id,),
            ).fetchall()
            return [
                CommittedAmendmentRecord(
                    release_id=r["release_id"],
                    amendment_id=r["amendment_id"],
                    payload_hash=r["payload_hash"],
                    policy_version=int(r["policy_version"]),
                    margin_kg=float(r["margin_kg"]),
                    release_revision=int(r["release_revision"]),
                    origin=r["origin"],
                    destination=r["destination"],
                    alternate_icao=r["alternate_icao"],
                    waypoint_count=int(r["waypoint_count"]),
                    status=r["status"],
                    payload_json=r["payload_json"],
                    committed_at=r["committed_at"],
                )
                for r in rows
            ]

    def list_quarantined(self, release_id: str) -> List[QuarantineAuditRecord]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT * FROM quarantined_frames
                WHERE release_id = ?
                ORDER BY quarantine_id ASC
                """,
                (release_id,),
            ).fetchall()
            return [
                QuarantineAuditRecord(
                    quarantine_id=int(r["quarantine_id"]),
                    release_id=r["release_id"],
                    error_code=r["error_code"],
                    reason=r["reason"],
                    start_byte_offset=int(r["start_byte_offset"]),
                    end_byte_offset=int(r["end_byte_offset"]),
                    policy_version=r["policy_version"],
                    raw_excerpt=r["raw_excerpt"],
                    created_at=r["created_at"],
                )
                for r in rows
            ]

    def list_audit_log(self, release_id: Optional[str] = None) -> List[AuditLogEntry]:
        with self._lock:
            if release_id is None:
                rows = self._conn.execute(
                    "SELECT * FROM dispatch_audit_log ORDER BY audit_id ASC"
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM dispatch_audit_log WHERE release_id = ? ORDER BY audit_id ASC",
                    (release_id,),
                ).fetchall()
            return [
                AuditLogEntry(
                    audit_id=int(r["audit_id"]),
                    release_id=r["release_id"],
                    event_type=r["event_type"],
                    detail_json=r["detail_json"],
                    created_at=r["created_at"],
                )
                for r in rows
            ]

    def _write_audit_tx(
        self,
        release_id: Optional[str],
        event_type: str,
        detail: Dict[str, Any],
        created_at: str,
    ) -> None:
        self._conn.execute(
            """
            INSERT INTO dispatch_audit_log (release_id, event_type, detail_json, created_at)
            VALUES (?, ?, ?, ?)
            """,
            (release_id, event_type, json.dumps(detail, ensure_ascii=False, sort_keys=True), created_at),
        )

    @staticmethod
    def _row_to_policy(row: sqlite3.Row) -> FuelPolicyRecord:
        return FuelPolicyRecord(
            aircraft_type=row["aircraft_type"],
            policy_version=int(row["policy_version"]),
            min_contingency_ratio=float(row["min_contingency_ratio"]),
            min_final_reserve_kg=float(row["min_final_reserve_kg"]),
            min_extra_margin_kg=float(row["min_extra_margin_kg"]),
            max_block_fuel_kg=float(row["max_block_fuel_kg"]),
            min_runway_length_m=int(row["min_runway_length_m"]),
            updated_by=row["updated_by"],
            created_at=row["created_at"],
        )

    @staticmethod
    def _row_to_release(row: sqlite3.Row) -> FlightReleaseRecord:
        return FlightReleaseRecord(
            release_id=row["release_id"],
            flight_no=row["flight_no"],
            aircraft_type=row["aircraft_type"],
            dispatcher_id=row["dispatcher_id"],
            bound_policy_version=int(row["bound_policy_version"]),
            revision=int(row["revision"]),
            status=ReleaseStatus(row["status"]),
            last_byte_offset=int(row["last_byte_offset"]),
            last_codepoint_offset=int(row["last_codepoint_offset"]),
            updated_at=row["updated_at"],
        )
