import unittest

from flight_dispatch_stream.json_cursor import (
    CursorConfig,
    CursorErrorCode,
    JsonTokenKind,
    StreamingJsonCursor,
)
from flight_dispatch_stream.stream_utf8 import IncrementalUtf8Decoder


class TestJsonCursor(unittest.TestCase):
    def _lex_chunked(self, payload: bytes, step: int, config: CursorConfig | None = None):
        dec = IncrementalUtf8Decoder(strip_bom=True)
        cur = StreamingJsonCursor(config or CursorConfig())
        tokens = []
        for idx in range(0, len(payload), step):
            batch = dec.feed(payload[idx : idx + step])
            tokens.extend(cur.feed_chars(batch.chars))
        tokens.extend(cur.feed_chars(dec.finish().chars))
        tokens.extend(cur.finish())
        return tokens

    def test_split_escaped_quotes_and_unicode_surrogate_pairs(self) -> None:
        raw = (
            '{"note":"绕飞\\"雷雨区\\" \\u5907\\u964d\\u573a \\uD83D\\uDEEB"}'
        ).encode("utf-8")
        t_whole = self._lex_chunked(raw, len(raw))
        t_one = self._lex_chunked(raw, 1)
        self.assertEqual(t_whole, t_one)
        str_tokens = [t.value for t in t_one if t.kind == JsonTokenKind.STRING]
        self.assertEqual(str_tokens, ["note", '绕飞"雷雨区" 备降场 🛫'])

    def test_split_numbers_scientific_and_negative(self) -> None:
        raw = b'{"int":351,"neg":-12.5,"sci":1.25e+2,"zero":0,"flag":true,"nil":null}'
        t_whole = self._lex_chunked(raw, len(raw))
        t_one = self._lex_chunked(raw, 1)
        self.assertEqual(t_whole, t_one)
        nums = [t.value for t in t_one if t.kind == JsonTokenKind.NUMBER]
        self.assertEqual(nums, [351, -12.5, 125.0, 0])
        bools = [t.value for t in t_one if t.kind == JsonTokenKind.BOOL]
        self.assertEqual(bools, [True])
        nulls = [t.value for t in t_one if t.kind == JsonTokenKind.NULL]
        self.assertEqual(nulls, [None])

    def test_depth_limit_exceeded_emits_error_and_resyncs_on_newline(self) -> None:
        raw = b'{"a":{"b":{"c":1}}}\n{"ok":true}\n'
        tokens = self._lex_chunked(raw, 1, CursorConfig(max_depth=2))
        errors = [t for t in tokens if t.kind == JsonTokenKind.ERROR]
        resyncs = [t for t in tokens if t.kind == JsonTokenKind.RESYNCED]
        self.assertEqual(len(errors), 1)
        self.assertEqual(errors[0].error_code, CursorErrorCode.DEPTH_LIMIT_EXCEEDED)
        self.assertEqual(len(resyncs), 1)
        strings = [t.value for t in tokens if t.kind == JsonTokenKind.STRING]
        self.assertIn("ok", strings)

    def test_token_byte_limit_guard_blocks_oversized_string(self) -> None:
        raw = ('{"big":"' + "A" * 80 + '"}\n{"small":1}\n').encode("utf-8")
        tokens = self._lex_chunked(raw, 3, CursorConfig(max_depth=6, max_token_bytes=32))
        errors = [t for t in tokens if t.kind == JsonTokenKind.ERROR]
        self.assertEqual(len(errors), 1)
        self.assertEqual(errors[0].error_code, CursorErrorCode.TOKEN_LIMIT_EXCEEDED)
        nums = [t.value for t in tokens if t.kind == JsonTokenKind.NUMBER]
        self.assertEqual(nums, [1])

    def test_invalid_number_and_unpaired_surrogate_errors(self) -> None:
        raw = b'{"n":0123}\n{"s":"\\uD83Dabc"}\n{"v":42}\n'
        tokens = self._lex_chunked(raw, 2)
        error_codes = [t.error_code for t in tokens if t.kind == JsonTokenKind.ERROR]
        self.assertEqual(
            error_codes,
            [CursorErrorCode.INVALID_NUMBER, CursorErrorCode.INVALID_ESCAPE],
        )
        nums = [t.value for t in tokens if t.kind == JsonTokenKind.NUMBER]
        self.assertEqual(nums, [42])

    def test_truncated_string_and_unclosed_object_at_eof(self) -> None:
        tokens = self._lex_chunked(b'{"icao":"ZSH', 1)
        error_codes = [t.error_code for t in tokens if t.kind == JsonTokenKind.ERROR]
        self.assertIn(CursorErrorCode.TRUNCATED_EOF, error_codes)
        self.assertGreaterEqual(len(error_codes), 1)


if __name__ == "__main__":
    unittest.main()
