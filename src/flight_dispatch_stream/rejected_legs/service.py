from collections import deque
from dataclasses import dataclass, field
import threading
from typing import Deque, Dict, List, Optional

from flight_dispatch_stream.dispatch_store.service import DispatchStore
from flight_dispatch_stream.rejected_legs.contracts import (
    QuarantineEntry,
    QuarantinePolicy,
    QuarantineSummary,
    RejectionCode,
    ResyncAction,
)

_LEXICAL_CODES = frozenset(
    {
        RejectionCode.INVALID_UTF8,
        RejectionCode.MALFORMED_JSON,
        RejectionCode.DEPTH_LIMIT_EXCEEDED,
        RejectionCode.TOKEN_LIMIT_EXCEEDED,
    }
)


@dataclass
class _ReleaseQuarantineState:
    entries: Deque[QuarantineEntry]
    counts_by_code: Dict[str, int] = field(default_factory=dict)
    total_rejected: int = 0
    resync_events: int = 0
    last_resync_byte: int = 0
    consecutive_malformed: int = 0
    halted: bool = False
    halt_reason: str = ""


class RejectedLegQuarantine:
    """Quarantines invalid or stale flight dispatch frames and governs stream resynchronization."""

    def __init__(
        self,
        policy: Optional[QuarantinePolicy] = None,
        store: Optional[DispatchStore] = None,
    ) -> None:
        self._policy = policy or QuarantinePolicy()
        self._store = store
        self._lock = threading.RLock()
        self._seq = 0
        self._states: Dict[str, _ReleaseQuarantineState] = {}

    def classify_resync_action(
        self,
        code: RejectionCode,
        consecutive_malformed: int = 0,
    ) -> ResyncAction:
        if code == RejectionCode.RELEASE_ABORTED:
            return ResyncAction.HALT_RELEASE
        if code in _LEXICAL_CODES:
            if consecutive_malformed >= self._policy.max_consecutive_malformed:
                return ResyncAction.HALT_RELEASE
            return ResyncAction.ADVANCE_TO_NEWLINE
        return ResyncAction.DROP_FRAME_KEEP_STREAM

    def quarantine(
        self,
        release_id: str,
        code: RejectionCode,
        reason: str,
        start_byte_offset: int,
        end_byte_offset: int,
        policy_version: Optional[int] = None,
        expected_policy_version: Optional[int] = None,
        amendment_id: Optional[str] = None,
        raw_excerpt: str = "",
    ) -> QuarantineEntry:
        with self._lock:
            state = self._get_or_create(release_id)
            if code in _LEXICAL_CODES:
                state.consecutive_malformed += 1
            action = self.classify_resync_action(code, state.consecutive_malformed)
            if action == ResyncAction.HALT_RELEASE:
                state.halted = True
                state.halt_reason = reason

            self._seq += 1
            excerpt = self._sanitize_excerpt(raw_excerpt)
            persisted_id: Optional[int] = None
            if self._store is not None:
                audit = self._store.record_quarantine(
                    release_id=release_id,
                    error_code=code.value,
                    reason=reason,
                    start_byte_offset=start_byte_offset,
                    end_byte_offset=end_byte_offset,
                    policy_version=policy_version,
                    raw_excerpt=excerpt,
                )
                persisted_id = audit.quarantine_id

            entry = QuarantineEntry(
                entry_id=self._seq,
                release_id=release_id,
                code=code,
                reason=reason,
                start_byte_offset=start_byte_offset,
                end_byte_offset=end_byte_offset,
                policy_version=policy_version,
                expected_policy_version=expected_policy_version,
                amendment_id=amendment_id,
                raw_excerpt=excerpt,
                resync_action=action,
                persisted_id=persisted_id,
            )
            state.entries.append(entry)
            state.total_rejected += 1
            state.counts_by_code[code.value] = state.counts_by_code.get(code.value, 0) + 1
            return entry

    def record_valid_frame(self, release_id: str) -> None:
        with self._lock:
            state = self._get_or_create(release_id)
            state.consecutive_malformed = 0

    def record_resync(self, release_id: str, byte_offset: int) -> int:
        with self._lock:
            state = self._get_or_create(release_id)
            state.resync_events += 1
            state.last_resync_byte = byte_offset
            return state.resync_events

    def mark_release_halted(self, release_id: str, reason: str) -> None:
        with self._lock:
            state = self._get_or_create(release_id)
            state.halted = True
            state.halt_reason = reason

    def is_release_halted(self, release_id: str) -> bool:
        with self._lock:
            state = self._states.get(release_id)
            return state.halted if state is not None else False

    def get_entries(self, release_id: str) -> List[QuarantineEntry]:
        with self._lock:
            state = self._states.get(release_id)
            if state is None:
                return []
            return list(state.entries)

    def summarize(self, release_id: str) -> QuarantineSummary:
        with self._lock:
            state = self._get_or_create(release_id)
            return QuarantineSummary(
                release_id=release_id,
                total_rejected=state.total_rejected,
                retained_entries=len(state.entries),
                counts_by_code=dict(state.counts_by_code),
                resync_events=state.resync_events,
                consecutive_malformed=state.consecutive_malformed,
                halted=state.halted,
                halt_reason=state.halt_reason,
            )

    def summarize_all(self) -> Dict[str, QuarantineSummary]:
        with self._lock:
            return {rid: self.summarize(rid) for rid in sorted(self._states.keys())}

    def _get_or_create(self, release_id: str) -> _ReleaseQuarantineState:
        state = self._states.get(release_id)
        if state is None:
            state = _ReleaseQuarantineState(
                entries=deque(maxlen=self._policy.max_entries_per_release)
            )
            self._states[release_id] = state
        return state

    def _sanitize_excerpt(self, raw_excerpt: str) -> str:
        cleaned = raw_excerpt.replace("\r", "\\r").replace("\n", "\\n")
        if len(cleaned) <= self._policy.max_excerpt_chars:
            return cleaned
        return cleaned[: self._policy.max_excerpt_chars] + "..."
