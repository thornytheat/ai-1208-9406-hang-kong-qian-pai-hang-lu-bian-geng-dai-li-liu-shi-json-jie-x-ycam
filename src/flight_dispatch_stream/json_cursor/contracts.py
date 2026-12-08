from dataclasses import dataclass
from enum import Enum
from typing import Any, Optional


class JsonTokenKind(str, Enum):
    OBJECT_START = "OBJECT_START"
    OBJECT_END = "OBJECT_END"
    ARRAY_START = "ARRAY_START"
    ARRAY_END = "ARRAY_END"
    COLON = "COLON"
    COMMA = "COMMA"
    STRING = "STRING"
    NUMBER = "NUMBER"
    BOOL = "BOOL"
    NULL = "NULL"
    ERROR = "ERROR"
    RESYNCED = "RESYNCED"


class CursorErrorCode(str, Enum):
    MALFORMED_JSON = "MALFORMED_JSON"
    INVALID_ESCAPE = "INVALID_ESCAPE"
    INVALID_NUMBER = "INVALID_NUMBER"
    DEPTH_LIMIT_EXCEEDED = "DEPTH_LIMIT_EXCEEDED"
    TOKEN_LIMIT_EXCEEDED = "TOKEN_LIMIT_EXCEEDED"
    TRUNCATED_EOF = "TRUNCATED_EOF"


@dataclass(frozen=True)
class CursorConfig:
    max_depth: int = 12
    max_token_bytes: int = 16384

    def validate(self) -> None:
        if self.max_depth < 1:
            raise ValueError("max_depth must be >= 1")
        if self.max_token_bytes < 16:
            raise ValueError("max_token_bytes must be >= 16")


@dataclass(frozen=True, slots=True)
class JsonToken:
    kind: JsonTokenKind
    value: Any
    start_byte: int
    end_byte: int
    start_cp: int
    end_cp: int
    depth: int
    error_code: Optional[CursorErrorCode] = None


@dataclass(frozen=True)
class CursorSnapshot:
    state: str
    depth: int
    tokens_emitted: int
    errors_emitted: int
    resync_count: int
    last_byte_offset: int
    last_codepoint_offset: int
