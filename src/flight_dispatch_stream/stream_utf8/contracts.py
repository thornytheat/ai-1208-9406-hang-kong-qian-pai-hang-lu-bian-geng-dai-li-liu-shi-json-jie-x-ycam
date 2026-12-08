from dataclasses import dataclass
from enum import Enum
from typing import Tuple


class Utf8ErrorCode(str, Enum):
    INVALID_START_BYTE = "INVALID_START_BYTE"
    UNEXPECTED_CONTINUATION = "UNEXPECTED_CONTINUATION"
    MISSING_CONTINUATION = "MISSING_CONTINUATION"
    OVERLONG_ENCODING = "OVERLONG_ENCODING"
    SURROGATE_CODEPOINT = "SURROGATE_CODEPOINT"
    OUT_OF_RANGE_CODEPOINT = "OUT_OF_RANGE_CODEPOINT"
    TRUNCATED_EOF = "TRUNCATED_EOF"


class Utf8ErrorMode(str, Enum):
    STRICT = "STRICT"
    COLLECT = "COLLECT"


class StreamUtf8Error(Exception):
    def __init__(self, error_code: Utf8ErrorCode, byte_offset: int, message: str) -> None:
        super().__init__(message)
        self.error_code = error_code
        self.byte_offset = byte_offset
        self.message = message


@dataclass(frozen=True, slots=True)
class DecodedChar:
    char: str
    byte_offset: int
    byte_length: int
    codepoint_offset: int


@dataclass(frozen=True)
class Utf8Issue:
    error_code: Utf8ErrorCode
    byte_offset: int
    bad_bytes: bytes
    message: str


@dataclass(frozen=True)
class DecodeBatch:
    chars: Tuple[DecodedChar, ...]
    issues: Tuple[Utf8Issue, ...]
    bom_stripped: bool

    @property
    def text(self) -> str:
        return "".join(item.char for item in self.chars)


@dataclass(frozen=True)
class Utf8OffsetSnapshot:
    total_bytes_consumed: int
    total_codepoints_emitted: int
    pending_bytes: int
    bom_detected: bool
    issue_count: int
    finished: bool
