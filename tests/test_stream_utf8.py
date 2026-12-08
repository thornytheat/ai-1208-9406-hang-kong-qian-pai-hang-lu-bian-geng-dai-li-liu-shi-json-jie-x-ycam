import unittest

from flight_dispatch_stream.stream_utf8 import (
    IncrementalUtf8Decoder,
    StreamUtf8Error,
    Utf8ErrorCode,
    Utf8ErrorMode,
)


class TestStreamUtf8(unittest.TestCase):
    def test_split_chinese_and_emoji_one_byte_at_a_time(self) -> None:
        text = "杭州萧山备降场🛫ZSSS"
        raw = text.encode("utf-8")
        dec = IncrementalUtf8Decoder(strip_bom=True, error_mode=Utf8ErrorMode.STRICT)
        chars = []
        for idx in range(len(raw)):
            batch = dec.feed(raw[idx : idx + 1])
            chars.extend(batch.chars)
        end_batch = dec.finish()
        chars.extend(end_batch.chars)

        self.assertEqual("".join(c.char for c in chars), text)
        self.assertEqual(chars[0].byte_offset, 0)
        self.assertEqual(chars[0].byte_length, 3)
        self.assertEqual(chars[0].codepoint_offset, 0)
        # 7 Chinese chars = 21 bytes, followed by 4-byte emoji
        self.assertEqual(chars[7].char, "🛫")
        self.assertEqual(chars[7].byte_offset, 21)
        self.assertEqual(chars[7].byte_length, 4)
        self.assertEqual(chars[7].codepoint_offset, 7)
        snap = dec.snapshot()
        self.assertEqual(snap.total_bytes_consumed, len(raw))
        self.assertEqual(snap.total_codepoints_emitted, len(text))

    def test_leading_bom_stripped_across_single_byte_splits(self) -> None:
        raw = b"\xef\xbb\xbf" + "备降".encode("utf-8")
        dec = IncrementalUtf8Decoder(strip_bom=True)
        bom_hits = 0
        chars = []
        for b in raw:
            batch = dec.feed(bytes([b]))
            if batch.bom_stripped:
                bom_hits += 1
            chars.extend(batch.chars)
        dec.finish()

        self.assertEqual(bom_hits, 1)
        self.assertTrue(dec.snapshot().bom_detected)
        self.assertEqual("".join(c.char for c in chars), "备降")
        self.assertEqual(chars[0].byte_offset, 3)
        self.assertEqual(chars[0].codepoint_offset, 0)

    def test_non_bom_ef_prefix_decodes_valid_chinese_char(self) -> None:
        # U+FF0C fullwidth comma is EF BC 8C (starts with EF like BOM!)
        raw = "，航路".encode("utf-8")
        dec = IncrementalUtf8Decoder(strip_bom=True)
        chars = []
        for b in raw:
            chars.extend(dec.feed(bytes([b])).chars)
        dec.finish()
        self.assertFalse(dec.snapshot().bom_detected)
        self.assertEqual("".join(c.char for c in chars), "，航路")
        self.assertEqual(chars[0].byte_offset, 0)

    def test_rejects_overlong_and_surrogate_sequences_in_strict_mode(self) -> None:
        dec1 = IncrementalUtf8Decoder(error_mode=Utf8ErrorMode.STRICT)
        with self.assertRaises(StreamUtf8Error) as ctx1:
            dec1.feed(b"\xc0\xaf")
        self.assertEqual(ctx1.exception.error_code, Utf8ErrorCode.OVERLONG_ENCODING)

        dec2 = IncrementalUtf8Decoder(error_mode=Utf8ErrorMode.STRICT)
        with self.assertRaises(StreamUtf8Error) as ctx2:
            # Encoded U+D800 surrogate: ED A0 80
            dec2.feed(b"\xed\xa0\x80")
        self.assertEqual(ctx2.exception.error_code, Utf8ErrorCode.SURROGATE_CODEPOINT)

    def test_truncated_multibyte_sequence_at_eof_detected(self) -> None:
        raw = "备降场".encode("utf-8")[:-1]
        dec = IncrementalUtf8Decoder(error_mode=Utf8ErrorMode.COLLECT)
        b1 = dec.feed(raw)
        b2 = dec.finish()
        self.assertEqual(b1.text, "备降")
        self.assertEqual(len(b2.issues), 1)
        self.assertEqual(b2.issues[0].error_code, Utf8ErrorCode.TRUNCATED_EOF)
        self.assertEqual(b2.issues[0].byte_offset, 6)

    def test_collect_mode_recovers_after_invalid_byte_preserving_offsets(self) -> None:
        raw = b"AB\xffCD"
        dec = IncrementalUtf8Decoder(error_mode=Utf8ErrorMode.COLLECT)
        batch = dec.feed(raw)
        dec.finish()
        self.assertEqual(len(batch.issues), 1)
        self.assertEqual(batch.issues[0].byte_offset, 2)
        self.assertEqual(batch.text, "AB\ufffdCD")
        self.assertEqual(batch.chars[3].char, "C")
        self.assertEqual(batch.chars[3].byte_offset, 3)


if __name__ == "__main__":
    unittest.main()
