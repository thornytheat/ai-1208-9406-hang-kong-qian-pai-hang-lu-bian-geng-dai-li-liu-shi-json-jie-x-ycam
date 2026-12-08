import math
import re
from enum import Enum
from typing import Iterable, List, Optional

from flight_dispatch_stream.json_cursor.contracts import (
    CursorConfig,
    CursorErrorCode,
    CursorSnapshot,
    JsonToken,
    JsonTokenKind,
)
from flight_dispatch_stream.stream_utf8.contracts import DecodedChar

_NUMBER_RE = re.compile(r"^-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?$")
_HEX_CHARS = frozenset("0123456789abcdefABCDEF")
_WHITESPACE = frozenset(" \t\r\n")
_DELIMITERS = frozenset(" \t\r\n,]}:")
_SIMPLE_ESCAPES = {
    '"': '"',
    "\\": "\\",
    "/": "/",
    "b": "\b",
    "f": "\f",
    "n": "\n",
    "r": "\r",
    "t": "\t",
}


class _LexState(str, Enum):
    ROOT = "ROOT"
    IN_STRING = "IN_STRING"
    IN_ESCAPE = "IN_ESCAPE"
    IN_UNICODE = "IN_UNICODE"
    WAIT_LOW_SLASH = "WAIT_LOW_SLASH"
    WAIT_LOW_U = "WAIT_LOW_U"
    IN_LOW_UNICODE = "IN_LOW_UNICODE"
    IN_NUMBER = "IN_NUMBER"
    IN_LITERAL = "IN_LITERAL"
    RESYNCING = "RESYNCING"


class StreamingJsonCursor:
    """Single-pass O(N) incremental streaming JSON lexer handling arbitrary chunk splits."""

    def __init__(self, config: Optional[CursorConfig] = None) -> None:
        self._config = config or CursorConfig()
        self._config.validate()
        self._state = _LexState.ROOT
        self._depth = 0
        self._buf: List[str] = []
        self._buf_bytes = 0
        self._tok_start_byte = 0
        self._tok_start_cp = 0
        self._tok_end_byte = 0
        self._tok_end_cp = 0
        self._unicode_hex: List[str] = []
        self._pending_high_surrogate: Optional[int] = None
        self._literal_target = ""
        self._literal_value: object = None
        self._literal_kind = JsonTokenKind.NULL
        self._tokens_emitted = 0
        self._errors_emitted = 0
        self._resync_count = 0
        self._last_byte = 0
        self._last_cp = 0

    def feed_chars(self, chars: Iterable[DecodedChar]) -> List[JsonToken]:
        out: List[JsonToken] = []
        for dc in chars:
            self._last_byte = dc.byte_offset + dc.byte_length
            self._last_cp = dc.codepoint_offset + 1
            self._step(dc, out)
        return out

    def feed_text(self, text: str, base_byte_offset: int = 0, base_cp_offset: int = 0) -> List[JsonToken]:
        chars: List[DecodedChar] = []
        b_off = base_byte_offset
        c_off = base_cp_offset
        for ch in text:
            b_len = len(ch.encode("utf-8"))
            chars.append(DecodedChar(char=ch, byte_offset=b_off, byte_length=b_len, codepoint_offset=c_off))
            b_off += b_len
            c_off += 1
        return self.feed_chars(chars)

    def enter_resync(self) -> None:
        self._clear_token_buffers()
        self._depth = 0
        self._state = _LexState.RESYNCING

    def reset(self) -> None:
        self._clear_token_buffers()
        self._state = _LexState.ROOT
        self._depth = 0
        self._tokens_emitted = 0
        self._errors_emitted = 0
        self._resync_count = 0
        self._last_byte = 0
        self._last_cp = 0

    def finish(self) -> List[JsonToken]:
        out: List[JsonToken] = []
        if self._state == _LexState.IN_NUMBER:
            self._flush_number(out)
        elif self._state == _LexState.IN_LITERAL:
            if len(self._buf) == len(self._literal_target):
                self._emit_token(
                    out,
                    self._literal_kind,
                    self._literal_value,
                    self._tok_start_byte,
                    self._tok_end_byte,
                    self._tok_start_cp,
                    self._tok_end_cp,
                )
            else:
                self._emit_error(
                    out,
                    CursorErrorCode.TRUNCATED_EOF,
                    f"Truncated JSON literal '{''.join(self._buf)}' at EOF",
                    self._tok_start_byte,
                    self._last_byte,
                    self._tok_start_cp,
                    self._last_cp,
                    enter_resync=False,
                )
            self._clear_token_buffers()
            self._state = _LexState.ROOT
        elif self._state in (
            _LexState.IN_STRING,
            _LexState.IN_ESCAPE,
            _LexState.IN_UNICODE,
            _LexState.WAIT_LOW_SLASH,
            _LexState.WAIT_LOW_U,
            _LexState.IN_LOW_UNICODE,
        ):
            self._emit_error(
                out,
                CursorErrorCode.TRUNCATED_EOF,
                "Unterminated JSON string at EOF",
                self._tok_start_byte,
                self._last_byte,
                self._tok_start_cp,
                self._last_cp,
                enter_resync=False,
            )
            self._clear_token_buffers()
            self._state = _LexState.ROOT
        elif self._state == _LexState.RESYNCING:
            self._state = _LexState.ROOT

        if self._depth > 0:
            self._emit_error(
                out,
                CursorErrorCode.TRUNCATED_EOF,
                f"Unclosed JSON container at EOF (depth={self._depth})",
                self._last_byte,
                self._last_byte,
                self._last_cp,
                self._last_cp,
                enter_resync=False,
            )
            self._depth = 0
        return out

    def snapshot(self) -> CursorSnapshot:
        return CursorSnapshot(
            state=self._state.value,
            depth=self._depth,
            tokens_emitted=self._tokens_emitted,
            errors_emitted=self._errors_emitted,
            resync_count=self._resync_count,
            last_byte_offset=self._last_byte,
            last_codepoint_offset=self._last_cp,
        )

    def _step(self, dc: DecodedChar, out: List[JsonToken]) -> None:
        ch = dc.char
        end_byte = dc.byte_offset + dc.byte_length
        end_cp = dc.codepoint_offset + 1

        if self._state == _LexState.RESYNCING:
            if ch == "\n":
                self._state = _LexState.ROOT
                self._depth = 0
                self._resync_count += 1
                self._emit_token(
                    out,
                    JsonTokenKind.RESYNCED,
                    "newline_boundary",
                    dc.byte_offset,
                    end_byte,
                    dc.codepoint_offset,
                    end_cp,
                )
            return

        if self._state == _LexState.IN_NUMBER:
            if ch in _DELIMITERS:
                self._flush_number(out)
                if self._state == _LexState.RESYNCING:
                    if ch == "\n":
                        self._step(dc, out)
                    return
                self._step_root(dc, out)
                return
            if not self._append_buf(ch, dc.byte_length, end_byte, end_cp, out):
                return
            return

        if self._state == _LexState.IN_LITERAL:
            if ch in _DELIMITERS:
                if len(self._buf) == len(self._literal_target):
                    self._emit_token(
                        out,
                        self._literal_kind,
                        self._literal_value,
                        self._tok_start_byte,
                        self._tok_end_byte,
                        self._tok_start_cp,
                        self._tok_end_cp,
                    )
                    self._clear_token_buffers()
                    self._state = _LexState.ROOT
                    self._step_root(dc, out)
                else:
                    self._emit_error(
                        out,
                        CursorErrorCode.MALFORMED_JSON,
                        f"Incomplete literal '{''.join(self._buf)}'",
                        self._tok_start_byte,
                        end_byte,
                        self._tok_start_cp,
                        end_cp,
                        enter_resync=True,
                    )
                    if ch == "\n":
                        self._step(dc, out)
                return
            pos = len(self._buf)
            if pos < len(self._literal_target) and ch == self._literal_target[pos]:
                self._buf.append(ch)
                self._tok_end_byte = end_byte
                self._tok_end_cp = end_cp
                return
            self._emit_error(
                out,
                CursorErrorCode.MALFORMED_JSON,
                f"Invalid literal token near '{''.join(self._buf) + ch}'",
                self._tok_start_byte,
                end_byte,
                self._tok_start_cp,
                end_cp,
                enter_resync=True,
            )
            return

        if self._state == _LexState.ROOT:
            self._step_root(dc, out)
            return

        self._step_string(dc, out)

    def _step_root(self, dc: DecodedChar, out: List[JsonToken]) -> None:
        ch = dc.char
        end_byte = dc.byte_offset + dc.byte_length
        end_cp = dc.codepoint_offset + 1

        if ch in _WHITESPACE:
            return
        if ch == "{":
            self._depth += 1
            if self._depth > self._config.max_depth:
                self._emit_error(
                    out,
                    CursorErrorCode.DEPTH_LIMIT_EXCEEDED,
                    f"JSON nesting depth {self._depth} exceeds max_depth={self._config.max_depth}",
                    dc.byte_offset,
                    end_byte,
                    dc.codepoint_offset,
                    end_cp,
                    enter_resync=True,
                )
                return
            self._emit_token(out, JsonTokenKind.OBJECT_START, "{", dc.byte_offset, end_byte, dc.codepoint_offset, end_cp)
            return
        if ch == "}":
            if self._depth == 0:
                self._emit_error(
                    out,
                    CursorErrorCode.MALFORMED_JSON,
                    "Unexpected closing brace '}' at depth 0",
                    dc.byte_offset,
                    end_byte,
                    dc.codepoint_offset,
                    end_cp,
                    enter_resync=True,
                )
                return
            self._depth -= 1
            self._emit_token(out, JsonTokenKind.OBJECT_END, "}", dc.byte_offset, end_byte, dc.codepoint_offset, end_cp)
            return
        if ch == "[":
            self._depth += 1
            if self._depth > self._config.max_depth:
                self._emit_error(
                    out,
                    CursorErrorCode.DEPTH_LIMIT_EXCEEDED,
                    f"JSON nesting depth {self._depth} exceeds max_depth={self._config.max_depth}",
                    dc.byte_offset,
                    end_byte,
                    dc.codepoint_offset,
                    end_cp,
                    enter_resync=True,
                )
                return
            self._emit_token(out, JsonTokenKind.ARRAY_START, "[", dc.byte_offset, end_byte, dc.codepoint_offset, end_cp)
            return
        if ch == "]":
            if self._depth == 0:
                self._emit_error(
                    out,
                    CursorErrorCode.MALFORMED_JSON,
                    "Unexpected closing bracket ']' at depth 0",
                    dc.byte_offset,
                    end_byte,
                    dc.codepoint_offset,
                    end_cp,
                    enter_resync=True,
                )
                return
            self._depth -= 1
            self._emit_token(out, JsonTokenKind.ARRAY_END, "]", dc.byte_offset, end_byte, dc.codepoint_offset, end_cp)
            return
        if ch == ":":
            self._emit_token(out, JsonTokenKind.COLON, ":", dc.byte_offset, end_byte, dc.codepoint_offset, end_cp)
            return
        if ch == ",":
            self._emit_token(out, JsonTokenKind.COMMA, ",", dc.byte_offset, end_byte, dc.codepoint_offset, end_cp)
            return
        if ch == '"':
            self._clear_token_buffers()
            self._tok_start_byte = dc.byte_offset
            self._tok_start_cp = dc.codepoint_offset
            self._tok_end_byte = end_byte
            self._tok_end_cp = end_cp
            self._state = _LexState.IN_STRING
            return
        if ch == "-" or ("0" <= ch <= "9"):
            self._clear_token_buffers()
            self._tok_start_byte = dc.byte_offset
            self._tok_start_cp = dc.codepoint_offset
            self._buf.append(ch)
            self._buf_bytes = dc.byte_length
            self._tok_end_byte = end_byte
            self._tok_end_cp = end_cp
            self._state = _LexState.IN_NUMBER
            return
        if ch == "t":
            self._start_literal("true", True, JsonTokenKind.BOOL, dc)
            return
        if ch == "f":
            self._start_literal("false", False, JsonTokenKind.BOOL, dc)
            return
        if ch == "n":
            self._start_literal("null", None, JsonTokenKind.NULL, dc)
            return

        self._emit_error(
            out,
            CursorErrorCode.MALFORMED_JSON,
            f"Unexpected character '{ch}' at byte {dc.byte_offset}",
            dc.byte_offset,
            end_byte,
            dc.codepoint_offset,
            end_cp,
            enter_resync=True,
        )

    def _step_string(self, dc: DecodedChar, out: List[JsonToken]) -> None:
        ch = dc.char
        end_byte = dc.byte_offset + dc.byte_length
        end_cp = dc.codepoint_offset + 1

        if self._state == _LexState.IN_STRING:
            if ch == '"':
                val = "".join(self._buf)
                self._emit_token(
                    out,
                    JsonTokenKind.STRING,
                    val,
                    self._tok_start_byte,
                    end_byte,
                    self._tok_start_cp,
                    end_cp,
                )
                self._clear_token_buffers()
                self._state = _LexState.ROOT
                return
            if ch == "\\":
                self._state = _LexState.IN_ESCAPE
                return
            if ord(ch) < 0x20:
                self._emit_error(
                    out,
                    CursorErrorCode.MALFORMED_JSON,
                    f"Unescaped control character U+{ord(ch):04X} inside string",
                    self._tok_start_byte,
                    end_byte,
                    self._tok_start_cp,
                    end_cp,
                    enter_resync=True,
                )
                if ch == "\n":
                    self._step(dc, out)
                return
            self._append_buf(ch, dc.byte_length, end_byte, end_cp, out)
            return

        if self._state == _LexState.IN_ESCAPE:
            mapped = _SIMPLE_ESCAPES.get(ch)
            if mapped is not None:
                self._state = _LexState.IN_STRING
                self._append_buf(mapped, len(mapped.encode("utf-8")), end_byte, end_cp, out)
                return
            if ch == "u":
                self._unicode_hex.clear()
                self._state = _LexState.IN_UNICODE
                return
            self._emit_error(
                out,
                CursorErrorCode.INVALID_ESCAPE,
                f"Invalid JSON escape sequence '\\{ch}'",
                self._tok_start_byte,
                end_byte,
                self._tok_start_cp,
                end_cp,
                enter_resync=True,
            )
            return

        if self._state == _LexState.IN_UNICODE:
            if ch not in _HEX_CHARS:
                self._emit_error(
                    out,
                    CursorErrorCode.INVALID_ESCAPE,
                    f"Invalid hex digit '{ch}' in \\uXXXX escape",
                    self._tok_start_byte,
                    end_byte,
                    self._tok_start_cp,
                    end_cp,
                    enter_resync=True,
                )
                return
            self._unicode_hex.append(ch)
            if len(self._unicode_hex) < 4:
                return
            code_unit = int("".join(self._unicode_hex), 16)
            self._unicode_hex.clear()
            if 0xD800 <= code_unit <= 0xDBFF:
                self._pending_high_surrogate = code_unit
                self._state = _LexState.WAIT_LOW_SLASH
                return
            if 0xDC00 <= code_unit <= 0xDFFF:
                self._emit_error(
                    out,
                    CursorErrorCode.INVALID_ESCAPE,
                    f"Unpaired low surrogate \\u{code_unit:04X}",
                    self._tok_start_byte,
                    end_byte,
                    self._tok_start_cp,
                    end_cp,
                    enter_resync=True,
                )
                return
            decoded = chr(code_unit)
            self._state = _LexState.IN_STRING
            self._append_buf(decoded, len(decoded.encode("utf-8")), end_byte, end_cp, out)
            return

        if self._state == _LexState.WAIT_LOW_SLASH:
            if ch == "\\":
                self._state = _LexState.WAIT_LOW_U
                return
            self._emit_error(
                out,
                CursorErrorCode.INVALID_ESCAPE,
                "High surrogate not followed by low surrogate escape",
                self._tok_start_byte,
                end_byte,
                self._tok_start_cp,
                end_cp,
                enter_resync=True,
            )
            return

        if self._state == _LexState.WAIT_LOW_U:
            if ch == "u":
                self._unicode_hex.clear()
                self._state = _LexState.IN_LOW_UNICODE
                return
            self._emit_error(
                out,
                CursorErrorCode.INVALID_ESCAPE,
                "High surrogate escape not followed by \\uXXXX",
                self._tok_start_byte,
                end_byte,
                self._tok_start_cp,
                end_cp,
                enter_resync=True,
            )
            return

        if self._state == _LexState.IN_LOW_UNICODE:
            if ch not in _HEX_CHARS:
                self._emit_error(
                    out,
                    CursorErrorCode.INVALID_ESCAPE,
                    f"Invalid hex digit '{ch}' in low surrogate escape",
                    self._tok_start_byte,
                    end_byte,
                    self._tok_start_cp,
                    end_cp,
                    enter_resync=True,
                )
                return
            self._unicode_hex.append(ch)
            if len(self._unicode_hex) < 4:
                return
            low_unit = int("".join(self._unicode_hex), 16)
            self._unicode_hex.clear()
            if not (0xDC00 <= low_unit <= 0xDFFF) or self._pending_high_surrogate is None:
                self._emit_error(
                    out,
                    CursorErrorCode.INVALID_ESCAPE,
                    f"Expected low surrogate after high surrogate, got \\u{low_unit:04X}",
                    self._tok_start_byte,
                    end_byte,
                    self._tok_start_cp,
                    end_cp,
                    enter_resync=True,
                )
                return
            cp = 0x10000 + ((self._pending_high_surrogate - 0xD800) << 10) + (low_unit - 0xDC00)
            self._pending_high_surrogate = None
            decoded = chr(cp)
            self._state = _LexState.IN_STRING
            self._append_buf(decoded, len(decoded.encode("utf-8")), end_byte, end_cp, out)

    def _start_literal(
        self,
        target: str,
        value: object,
        kind: JsonTokenKind,
        dc: DecodedChar,
    ) -> None:
        self._clear_token_buffers()
        self._tok_start_byte = dc.byte_offset
        self._tok_start_cp = dc.codepoint_offset
        self._tok_end_byte = dc.byte_offset + dc.byte_length
        self._tok_end_cp = dc.codepoint_offset + 1
        self._buf.append(dc.char)
        self._literal_target = target
        self._literal_value = value
        self._literal_kind = kind
        self._state = _LexState.IN_LITERAL

    def _flush_number(self, out: List[JsonToken]) -> None:
        raw = "".join(self._buf)
        start_b, end_b = self._tok_start_byte, self._tok_end_byte
        start_c, end_c = self._tok_start_cp, self._tok_end_cp
        self._clear_token_buffers()
        self._state = _LexState.ROOT

        if not _NUMBER_RE.match(raw):
            self._emit_error(
                out,
                CursorErrorCode.INVALID_NUMBER,
                f"Malformed JSON number '{raw}'",
                start_b,
                end_b,
                start_c,
                end_c,
                enter_resync=True,
            )
            return
        if "." in raw or "e" in raw or "E" in raw:
            val: object = float(raw)
            if not math.isfinite(val):
                self._emit_error(
                    out,
                    CursorErrorCode.INVALID_NUMBER,
                    f"Non-finite JSON number '{raw}'",
                    start_b,
                    end_b,
                    start_c,
                    end_c,
                    enter_resync=True,
                )
                return
        else:
            val = int(raw)
        self._emit_token(out, JsonTokenKind.NUMBER, val, start_b, end_b, start_c, end_c)

    def _append_buf(
        self,
        ch: str,
        byte_len: int,
        end_byte: int,
        end_cp: int,
        out: List[JsonToken],
    ) -> bool:
        self._buf_bytes += byte_len
        if self._buf_bytes > self._config.max_token_bytes:
            self._emit_error(
                out,
                CursorErrorCode.TOKEN_LIMIT_EXCEEDED,
                f"Token exceeds max_token_bytes={self._config.max_token_bytes}",
                self._tok_start_byte,
                end_byte,
                self._tok_start_cp,
                end_cp,
                enter_resync=True,
            )
            return False
        self._buf.append(ch)
        self._tok_end_byte = end_byte
        self._tok_end_cp = end_cp
        return True

    def _emit_token(
        self,
        out: List[JsonToken],
        kind: JsonTokenKind,
        value: object,
        start_byte: int,
        end_byte: int,
        start_cp: int,
        end_cp: int,
    ) -> None:
        self._tokens_emitted += 1
        out.append(
            JsonToken(
                kind=kind,
                value=value,
                start_byte=start_byte,
                end_byte=end_byte,
                start_cp=start_cp,
                end_cp=end_cp,
                depth=self._depth,
            )
        )

    def _emit_error(
        self,
        out: List[JsonToken],
        code: CursorErrorCode,
        message: str,
        start_byte: int,
        end_byte: int,
        start_cp: int,
        end_cp: int,
        enter_resync: bool,
    ) -> None:
        self._errors_emitted += 1
        out.append(
            JsonToken(
                kind=JsonTokenKind.ERROR,
                value=message,
                start_byte=start_byte,
                end_byte=end_byte,
                start_cp=start_cp,
                end_cp=end_cp,
                depth=self._depth,
                error_code=code,
            )
        )
        self._clear_token_buffers()
        self._depth = 0
        self._state = _LexState.RESYNCING if enter_resync else _LexState.ROOT

    def _clear_token_buffers(self) -> None:
        self._buf.clear()
        self._buf_bytes = 0
        self._unicode_hex.clear()
        self._pending_high_surrogate = None
        self._literal_target = ""
        self._literal_value = None
