from typing import List, Optional

from flight_dispatch_stream.stream_utf8.contracts import (
    DecodeBatch,
    DecodedChar,
    StreamUtf8Error,
    Utf8ErrorCode,
    Utf8ErrorMode,
    Utf8Issue,
    Utf8OffsetSnapshot,
)

_UTF8_BOM = b"\xef\xbb\xbf"
_REPLACEMENT_CHAR = "\ufffd"


class IncrementalUtf8Decoder:
    """Strict RFC 3629 incremental UTF-8/BOM decoder tracking byte and codepoint offsets."""

    def __init__(
        self,
        strip_bom: bool = True,
        error_mode: Utf8ErrorMode = Utf8ErrorMode.STRICT,
    ) -> None:
        self._strip_bom = strip_bom
        self._error_mode = error_mode
        self._pending = bytearray()
        self._pending_start_byte: int = 0
        self._expected_len: int = 0
        self._bytes_consumed: int = 0
        self._codepoints_emitted: int = 0
        self._at_stream_start: bool = True
        self._bom_detected: bool = False
        self._bom_buffer = bytearray()
        self._issue_count: int = 0
        self._finished: bool = False

    def feed(self, chunk: bytes) -> DecodeBatch:
        if self._finished:
            raise StreamUtf8Error(
                Utf8ErrorCode.TRUNCATED_EOF,
                self._bytes_consumed,
                "Decoder already finalized; call reset() before feeding new stream",
            )
        chars: List[DecodedChar] = []
        issues: List[Utf8Issue] = []
        bom_stripped_now = False

        idx = 0
        length = len(chunk)
        while idx < length:
            byte_val = chunk[idx]
            abs_pos = self._bytes_consumed
            self._bytes_consumed += 1
            idx += 1

            if self._at_stream_start and self._strip_bom:
                bom_pos = len(self._bom_buffer)
                if byte_val == _UTF8_BOM[bom_pos]:
                    self._bom_buffer.append(byte_val)
                    if len(self._bom_buffer) == 3:
                        self._at_stream_start = False
                        self._bom_detected = True
                        self._bom_buffer.clear()
                        bom_stripped_now = True
                    continue
                self._at_stream_start = False
                if self._bom_buffer:
                    buffered = bytes(self._bom_buffer)
                    base_offset = abs_pos - len(buffered)
                    self._bom_buffer.clear()
                    for b_idx, prev_byte in enumerate(buffered):
                        self._consume_byte(prev_byte, base_offset + b_idx, chars, issues)
                self._consume_byte(byte_val, abs_pos, chars, issues)
                continue

            self._at_stream_start = False
            self._consume_byte(byte_val, abs_pos, chars, issues)

        return DecodeBatch(
            chars=tuple(chars),
            issues=tuple(issues),
            bom_stripped=bom_stripped_now,
        )

    def finish(self) -> DecodeBatch:
        if self._finished:
            return DecodeBatch(chars=(), issues=(), bom_stripped=False)
        chars: List[DecodedChar] = []
        issues: List[Utf8Issue] = []

        if self._bom_buffer:
            buffered = bytes(self._bom_buffer)
            base_offset = self._bytes_consumed - len(buffered)
            self._bom_buffer.clear()
            self._at_stream_start = False
            for b_idx, prev_byte in enumerate(buffered):
                self._consume_byte(prev_byte, base_offset + b_idx, chars, issues)

        if self._pending:
            bad = bytes(self._pending)
            start = self._pending_start_byte
            self._pending.clear()
            self._expected_len = 0
            self._record_issue(
                Utf8ErrorCode.TRUNCATED_EOF,
                start,
                bad,
                f"Truncated UTF-8 sequence at EOF ({len(bad)} byte(s) pending)",
                chars,
                issues,
            )

        self._finished = True
        return DecodeBatch(chars=tuple(chars), issues=tuple(issues), bom_stripped=False)

    def reset(self) -> None:
        self._pending.clear()
        self._pending_start_byte = 0
        self._expected_len = 0
        self._bytes_consumed = 0
        self._codepoints_emitted = 0
        self._at_stream_start = True
        self._bom_detected = False
        self._bom_buffer.clear()
        self._issue_count = 0
        self._finished = False

    def snapshot(self) -> Utf8OffsetSnapshot:
        return Utf8OffsetSnapshot(
            total_bytes_consumed=self._bytes_consumed,
            total_codepoints_emitted=self._codepoints_emitted,
            pending_bytes=len(self._pending) + len(self._bom_buffer),
            bom_detected=self._bom_detected,
            issue_count=self._issue_count,
            finished=self._finished,
        )

    def _consume_byte(
        self,
        byte_val: int,
        abs_pos: int,
        chars: List[DecodedChar],
        issues: List[Utf8Issue],
    ) -> None:
        if self._expected_len == 0:
            if byte_val < 0x80:
                self._emit_char(chr(byte_val), abs_pos, 1, chars)
                return
            if 0x80 <= byte_val <= 0xBF:
                self._record_issue(
                    Utf8ErrorCode.UNEXPECTED_CONTINUATION,
                    abs_pos,
                    bytes([byte_val]),
                    f"Unexpected UTF-8 continuation byte 0x{byte_val:02X}",
                    chars,
                    issues,
                )
                return
            expected = self._leading_byte_length(byte_val)
            if expected is None:
                code = (
                    Utf8ErrorCode.OVERLONG_ENCODING
                    if byte_val in (0xC0, 0xC1)
                    else Utf8ErrorCode.INVALID_START_BYTE
                )
                self._record_issue(
                    code,
                    abs_pos,
                    bytes([byte_val]),
                    f"Invalid UTF-8 leading byte 0x{byte_val:02X}",
                    chars,
                    issues,
                )
                return
            self._pending.clear()
            self._pending.append(byte_val)
            self._pending_start_byte = abs_pos
            self._expected_len = expected
            return

        if not (0x80 <= byte_val <= 0xBF):
            bad = bytes(self._pending)
            start = self._pending_start_byte
            self._pending.clear()
            self._expected_len = 0
            self._record_issue(
                Utf8ErrorCode.MISSING_CONTINUATION,
                start,
                bad,
                f"Incomplete UTF-8 sequence before byte 0x{byte_val:02X}",
                chars,
                issues,
            )
            self._consume_byte(byte_val, abs_pos, chars, issues)
            return

        self._pending.append(byte_val)
        if len(self._pending) < self._expected_len:
            return

        raw = bytes(self._pending)
        start = self._pending_start_byte
        self._pending.clear()
        self._expected_len = 0
        self._decode_multibyte(raw, start, chars, issues)

    def _decode_multibyte(
        self,
        raw: bytes,
        start_offset: int,
        chars: List[DecodedChar],
        issues: List[Utf8Issue],
    ) -> None:
        length = len(raw)
        if length == 2:
            cp = ((raw[0] & 0x1F) << 6) | (raw[1] & 0x3F)
            if cp < 0x80:
                self._record_issue(
                    Utf8ErrorCode.OVERLONG_ENCODING,
                    start_offset,
                    raw,
                    "Overlong 2-byte UTF-8 sequence",
                    chars,
                    issues,
                )
                return
        elif length == 3:
            cp = ((raw[0] & 0x0F) << 12) | ((raw[1] & 0x3F) << 6) | (raw[2] & 0x3F)
            if cp < 0x800:
                self._record_issue(
                    Utf8ErrorCode.OVERLONG_ENCODING,
                    start_offset,
                    raw,
                    "Overlong 3-byte UTF-8 sequence",
                    chars,
                    issues,
                )
                return
            if 0xD800 <= cp <= 0xDFFF:
                self._record_issue(
                    Utf8ErrorCode.SURROGATE_CODEPOINT,
                    start_offset,
                    raw,
                    f"UTF-8 encoded surrogate codepoint U+{cp:04X}",
                    chars,
                    issues,
                )
                return
        else:
            cp = (
                ((raw[0] & 0x07) << 18)
                | ((raw[1] & 0x3F) << 12)
                | ((raw[2] & 0x3F) << 6)
                | (raw[3] & 0x3F)
            )
            if cp < 0x10000:
                self._record_issue(
                    Utf8ErrorCode.OVERLONG_ENCODING,
                    start_offset,
                    raw,
                    "Overlong 4-byte UTF-8 sequence",
                    chars,
                    issues,
                )
                return
            if cp > 0x10FFFF:
                self._record_issue(
                    Utf8ErrorCode.OUT_OF_RANGE_CODEPOINT,
                    start_offset,
                    raw,
                    f"UTF-8 codepoint U+{cp:X} exceeds U+10FFFF",
                    chars,
                    issues,
                )
                return

        self._emit_char(chr(cp), start_offset, length, chars)

    def _emit_char(
        self,
        char: str,
        byte_offset: int,
        byte_length: int,
        chars: List[DecodedChar],
    ) -> None:
        chars.append(
            DecodedChar(
                char=char,
                byte_offset=byte_offset,
                byte_length=byte_length,
                codepoint_offset=self._codepoints_emitted,
            )
        )
        self._codepoints_emitted += 1

    def _record_issue(
        self,
        code: Utf8ErrorCode,
        byte_offset: int,
        bad_bytes: bytes,
        message: str,
        chars: List[DecodedChar],
        issues: List[Utf8Issue],
    ) -> None:
        self._issue_count += 1
        if self._error_mode == Utf8ErrorMode.STRICT:
            raise StreamUtf8Error(code, byte_offset, message)
        issues.append(
            Utf8Issue(
                error_code=code,
                byte_offset=byte_offset,
                bad_bytes=bad_bytes,
                message=message,
            )
        )
        self._emit_char(_REPLACEMENT_CHAR, byte_offset, len(bad_bytes), chars)

    @staticmethod
    def _leading_byte_length(byte_val: int) -> Optional[int]:
        if 0xC2 <= byte_val <= 0xDF:
            return 2
        if 0xE0 <= byte_val <= 0xEF:
            return 3
        if 0xF0 <= byte_val <= 0xF4:
            return 4
        return None
