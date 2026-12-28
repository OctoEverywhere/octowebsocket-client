"""Wire-level checks for the Octo frame fast paths."""

import struct
import unittest
from unittest.mock import patch

from octowebsocket import (
    ABNF,
    WebSocket,
    WebSocketPayloadException,
    WebSocketProtocolException,
)
from octowebsocket.tests._fakes import SockMock


class ShortWriter(SockMock):
    """Capture partial writes without retaining any views of the payload."""

    def __init__(self):
        super().__init__()
        self.wire = bytearray()
        self.source = None

    def send(self, data):
        if not self.wire:
            self.source = data.obj
        count = min(113, len(data))
        self.wire.extend(data[:count])
        return count


def binary_header(length):
    # Compute the expected wire bytes independently of ABNF.format and ABNF.mask.
    if length < 126:
        return bytes([0x82, 0x80 | length])
    if length < 65536:
        return b"\x82\xfe" + struct.pack("!H", length)
    return b"\x82\xff" + struct.pack("!Q", length)


class ZeroCopyTests(unittest.TestCase):
    def test_short_writes_preserve_bytes_at_all_header_boundaries(self):
        sizes = (0, 1, 2, 124, 125, 126, 127, 65535, 65536, 65537)
        headrooms = (0, 2, 4, 5, 6, 7, 8, 14)
        key = b"\x17\xaa\x00\xff"
        for size in sizes:
            payload = (bytes(range(256)) * (size // 256 + 1))[:size]
            masked = bytes(b ^ key[i % 4] for i, b in enumerate(payload))
            header = binary_header(size)
            for use_mask in (True, False):
                wire = header + (key + masked if use_mask else bytes(4) + payload)
                for offset in headrooms:
                    original = b"!" * offset + payload + b"tail"
                    for kind in (bytes, bytearray, memoryview):
                        with self.subTest(
                            size=size, mask=use_mask, offset=offset, kind=kind
                        ):
                            backing = bytearray(original)
                            src = kind(backing) if kind is not bytearray else backing
                            ws = WebSocket(get_mask_key=lambda _: key)
                            ws.sock = writer = ShortWriter()
                            ws.connected = True
                            sent = ws.send(
                                src, ABNF.OPCODE_BINARY, use_mask, offset, size
                            )
                            self.assertEqual(sent, len(wire))
                            self.assertEqual(writer.wire, wire)
                            # Only the actual in-place header may replace headroom.
                            start = offset - len(header) - 4
                            if not use_mask and kind is not bytes and start >= 0:
                                self.assertIs(writer.source, backing)
                                self.assertEqual(backing[:start], original[:start])
                                self.assertEqual(backing[offset:], original[offset:])
                            else:
                                self.assertEqual(src, original)

    def test_offset_without_length_ends_at_buffer_boundary(self):
        for prefix, payload in ((7, b"hey"), (8, b""), (14, b"a" * 125)):
            for kind in (bytes, bytearray, memoryview):
                with self.subTest(prefix=prefix, length=len(payload), kind=kind):
                    source = kind(bytearray(b"!" * prefix + payload))
                    frame = ABNF.create_frame(
                        source,
                        ABNF.OPCODE_BINARY,
                        use_frame_mask=False,
                        data_start_offset_bytes=prefix,
                    )
                    self.assertEqual(
                        frame.format(), binary_header(len(payload)) + bytes(4) + payload
                    )

    def test_invalid_range_rejected_before_writing_or_mutating(self):
        for start, length in (
            (-1, 3),
            (12, None),
            (11, 0),
            (6, -1),
            (8, 3),
            (None, 11),
        ):
            with self.subTest(start=start, length=length):
                data = bytearray(b"0123456789")
                ws = WebSocket()
                ws.sock = writer = ShortWriter()
                ws.connected = True
                with self.assertRaises(ValueError):
                    ws.send(data, ABNF.OPCODE_BINARY, False, start, length)
                self.assertEqual(writer.wire, b"")
                self.assertEqual(data, b"0123456789")

    def test_memoryview_offsets_are_in_bytes(self):
        for view in (
            memoryview(bytearray(b"!123456789ab")).cast("H"),
            memoryview(bytearray(b".!A!B!C!D!E!F!G!H!I!J!K!"))[::2],
            memoryview(b"0123456789ab"),
            memoryview(bytearray(b"XX0123456789abYY"))[2:-2],
        ):
            original = view.tobytes()
            frame = ABNF.create_frame(
                view,
                ABNF.OPCODE_BINARY,
                use_frame_mask=False,
                data_start_offset_bytes=7,
                data_msg_length_bytes=3,
            )
            self.assertEqual(
                frame.format(), binary_header(3) + bytes(4) + original[7:10]
            )
            self.assertEqual(view.tobytes()[7:], original[7:])


class TextValidationTests(unittest.TestCase):
    @staticmethod
    def receive(wire, skip=False):
        ws = WebSocket(skip_utf8_validation=skip)
        ws.sock = SockMock()
        ws.sock.add_packet(wire)
        return ws.recv_data()

    def test_single_and_assembled_messages_reject_invalid_or_incomplete_text(self):
        for bad in (b"\xff", b"\xc0\x80", b"\xe2\x82", b"\xf0\x90\x80"):
            for wire in (
                bytes([0x81, len(bad) + 1]) + b"x" + bad,
                b"\x01\x01x" + bytes([0x80, len(bad)]) + bad,
            ):
                with self.subTest(wire=wire):
                    with self.assertRaises(WebSocketPayloadException):
                        self.receive(wire)
                    self.assertEqual(
                        self.receive(wire, skip=True), (ABNF.OPCODE_TEXT, b"x" + bad)
                    )

    def test_valid_codepoint_split_over_fragments(self):
        self.assertEqual(
            self.receive(b"\x01\x01\xe2\x80\x02\x82\xac"),
            (ABNF.OPCODE_TEXT, b"\xe2\x82\xac"),
        )

    def test_binary_and_skipped_text_do_not_invoke_validator(self):
        with patch("octowebsocket._abnf.validate_utf8") as validator:
            self.assertEqual(
                self.receive(b"\x82\x01\xff"), (ABNF.OPCODE_BINARY, b"\xff")
            )
            self.receive(b"\x81\x01\xff", skip=True)
            self.receive(b"\x01\x01\xff\x80\x00", skip=True)
            validator.assert_not_called()

    def test_incomplete_close_reason_is_invalid_utf8(self):
        frame = ABNF(fin=1, opcode=ABNF.OPCODE_CLOSE, data=b"\x03\xe8\xe2\x82")
        with self.assertRaises(WebSocketProtocolException):
            frame.validate()
        frame.validate(skip_utf8_validation=True)


if __name__ == "__main__":
    unittest.main()
