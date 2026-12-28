import array
import os
import struct
import sys
from threading import Lock
from typing import Callable, List, NoReturn, Optional, Union, Any

from ._exceptions import (
    WebSocketConnectionClosedException,
    WebSocketPayloadException,
    WebSocketProtocolException,
)
from ._utils import validate_utf8

"""
_abnf.py
websocket - WebSocket client library for Python

Copyright 2026 engn33r

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
"""

try:
    # If wsaccel is available, use compiled routines to mask data.
    # wsaccel only provides around a 10% speed boost compared
    # to the websocket-client _mask() implementation.
    # Note that wsaccel is unmaintained.
    from wsaccel.xormask import XorMaskerSimple # pyright: ignore[reportMissingImports]

    def _mask(mask_value: array.array, data_value: array.array) -> bytes:
        mask_result: bytes = XorMaskerSimple(mask_value).process(data_value)
        return mask_result

except ImportError:
    # wsaccel is not available, use websocket-client _mask()
    native_byteorder = sys.byteorder

    def _mask(mask_value: array.array, data_value: array.array) -> bytes:
        datalen = len(data_value)
        int_data_value = int.from_bytes(data_value, native_byteorder)
        int_mask_value = int.from_bytes(
            mask_value * (datalen // 4) + mask_value[: datalen % 4], native_byteorder
        )
        return (int_data_value ^ int_mask_value).to_bytes(datalen, native_byteorder)


__all__ = [
    "ABNF",
    "continuous_frame",
    "frame_buffer",
    "STATUS_NORMAL",
    "STATUS_GOING_AWAY",
    "STATUS_PROTOCOL_ERROR",
    "STATUS_UNSUPPORTED_DATA_TYPE",
    "STATUS_STATUS_NOT_AVAILABLE",
    "STATUS_ABNORMAL_CLOSED",
    "STATUS_INVALID_PAYLOAD",
    "STATUS_POLICY_VIOLATION",
    "STATUS_MESSAGE_TOO_BIG",
    "STATUS_INVALID_EXTENSION",
    "STATUS_UNEXPECTED_CONDITION",
    "STATUS_SERVICE_RESTART",
    "STATUS_TRY_AGAIN_LATER",
    "STATUS_BAD_GATEWAY",
    "STATUS_TLS_HANDSHAKE_ERROR",
]

# closing frame status codes.
STATUS_NORMAL = 1000
STATUS_GOING_AWAY = 1001
STATUS_PROTOCOL_ERROR = 1002
STATUS_UNSUPPORTED_DATA_TYPE = 1003
STATUS_STATUS_NOT_AVAILABLE = 1005
STATUS_ABNORMAL_CLOSED = 1006
STATUS_INVALID_PAYLOAD = 1007
STATUS_POLICY_VIOLATION = 1008
STATUS_MESSAGE_TOO_BIG = 1009
STATUS_INVALID_EXTENSION = 1010
STATUS_UNEXPECTED_CONDITION = 1011
STATUS_SERVICE_RESTART = 1012
STATUS_TRY_AGAIN_LATER = 1013
STATUS_BAD_GATEWAY = 1014
STATUS_TLS_HANDSHAKE_ERROR = 1015

VALID_CLOSE_STATUS = (
    STATUS_NORMAL,
    STATUS_GOING_AWAY,
    STATUS_PROTOCOL_ERROR,
    STATUS_UNSUPPORTED_DATA_TYPE,
    STATUS_INVALID_PAYLOAD,
    STATUS_POLICY_VIOLATION,
    STATUS_MESSAGE_TOO_BIG,
    STATUS_INVALID_EXTENSION,
    STATUS_UNEXPECTED_CONDITION,
    STATUS_SERVICE_RESTART,
    STATUS_TRY_AGAIN_LATER,
    STATUS_BAD_GATEWAY,
)


class ABNF:
    """
    ABNF frame class.
    See http://tools.ietf.org/html/rfc5234
    and http://tools.ietf.org/html/rfc6455#section-5.2
    """

    # operation code values.
    OPCODE_CONT = 0x0
    OPCODE_TEXT = 0x1
    OPCODE_BINARY = 0x2
    OPCODE_CLOSE = 0x8
    OPCODE_PING = 0x9
    OPCODE_PONG = 0xA

    # available operation code value tuple
    OPCODES = (
        OPCODE_CONT,
        OPCODE_TEXT,
        OPCODE_BINARY,
        OPCODE_CLOSE,
        OPCODE_PING,
        OPCODE_PONG,
    )

    # opcode human readable string
    OPCODE_MAP = {
        OPCODE_CONT: "cont",
        OPCODE_TEXT: "text",
        OPCODE_BINARY: "binary",
        OPCODE_CLOSE: "close",
        OPCODE_PING: "ping",
        OPCODE_PONG: "pong",
    }

    # data length threshold.
    LENGTH_7 = 0x7E
    LENGTH_16 = 1 << 16
    LENGTH_63 = 1 << 63

    def __init__(
        self,
        fin: int = 0,
        rsv1: int = 0,
        rsv2: int = 0,
        rsv3: int = 0,
        opcode: int = OPCODE_TEXT,
        mask_value: int = 1,
        data: Optional[Union[str, bytes, bytearray, memoryview]] = "",
        data_start_offset_bytes: Union[int, None] = None,
        data_msg_length_bytes: Union[int, None] = None,
        mask_payload_data: bool = True,
    ) -> None:
        """
        Constructor for ABNF. Please check RFC for arguments.
        """
        self.fin = fin
        self.rsv1 = rsv1
        self.rsv2 = rsv2
        self.rsv3 = rsv3
        self.opcode = opcode
        self.mask_value = mask_value
        if data is None:
            data = ""
        if isinstance(data, memoryview):
            # The wire length and offsets count bytes. A strided view also needs
            # a contiguous backing buffer before it can be passed to socket.send.
            if not data.c_contiguous:
                data = data.tobytes()
            elif data.ndim != 1 or data.format != "B":
                data = data.cast("B")
        self.data = data
        self.data_start_offset_bytes = 0 if data_start_offset_bytes is None else data_start_offset_bytes
        self.data_msg_length_bytes = (
            len(data) - self.data_start_offset_bytes
            if data_msg_length_bytes is None else data_msg_length_bytes
        )
        self.get_mask_key = os.urandom
        self.mask_payload_data = mask_payload_data

    def validate(self, skip_utf8_validation: bool = False) -> None:
        """
        Validate the ABNF frame.

        Parameters
        ----------
        skip_utf8_validation: skip utf8 validation.
        """
        if self.rsv1 or self.rsv2 or self.rsv3:
            raise WebSocketProtocolException("rsv is not implemented, yet")

        if self.opcode not in ABNF.OPCODES:
            raise WebSocketProtocolException(f"Invalid opcode {self.opcode!r}")

        if self.opcode in (ABNF.OPCODE_CLOSE, ABNF.OPCODE_PING, ABNF.OPCODE_PONG):
            if not self.fin or len(self.data) >= ABNF.LENGTH_7:
                raise WebSocketProtocolException("Invalid control frame.")

        if self.opcode == ABNF.OPCODE_CLOSE:
            data_length = len(self.data)
            if not data_length:
                return
            if data_length == 1:
                raise WebSocketProtocolException("Invalid close frame.")
            if (
                data_length > 2
                and not skip_utf8_validation
                and not validate_utf8(self.data[2:])
            ):
                raise WebSocketProtocolException("Invalid close frame.")

            data_bytes = (
                self.data[:2]
                if isinstance(self.data, (bytes, bytearray, memoryview))
                else self.data[:2].encode("utf-8")
            )
            code = struct.unpack("!H", data_bytes)[0]
            if not self._is_valid_close_status(code):
                raise WebSocketProtocolException(f"Invalid close opcode {code!r}")

    @staticmethod
    def _is_valid_close_status(code: int) -> bool:
        return code in VALID_CLOSE_STATUS or (3000 <= code < 5000)

    def __str__(self) -> str:
        data_repr = self.data if isinstance(self.data, str) else repr(self.data)
        return f"fin={self.fin} opcode={self.opcode} data={data_repr}"

    @staticmethod
    def create_frame(data: Union[bytes, bytearray, memoryview, str], opcode: int, fin: int = 1, use_frame_mask: bool = True, data_start_offset_bytes: Union[int, None] = None, data_msg_length_bytes: Union[int, None] = None) -> "ABNF":
        """
        Create frame to send text, binary and other data.

        Parameters
        ----------
        data: str
            data to send. This is string value(byte array).
            If opcode is OPCODE_TEXT and this value is unicode,
            data value is converted into unicode string, automatically.
        opcode: int
            operation code. please see OPCODE_MAP.
        fin: int
            fin flag. if set to 0, create continue fragmentation.
        use_frame_mask: bool
            Whether to xor the payload data with a random websocket mask.
            When False, a zero-value mask key is still emitted in the frame.
        data_start_offset_bytes: int
            First payload byte in the buffer, after any reserved header space.
        data_msg_length_bytes: int
            Payload size. Defaults to all bytes remaining after the offset.
        """
        if opcode == ABNF.OPCODE_TEXT and isinstance(data, str):
            if data_start_offset_bytes is not None:
                raise ValueError("data_start_offset_bytes must be None if data is str")
            data = data.encode("utf-8")
            data_start_offset_bytes = None
            data_msg_length_bytes = None

        # OctoChange
        # From the websocket RFC, client frames must carry a mask key.
        # When masking is disabled for performance, emit a zero mask key so the
        # wire format stays masked without paying the XOR cost.
        return ABNF(
            fin,
            0,
            0,
            0,
            opcode,
            1,
            data,
            data_start_offset_bytes,
            data_msg_length_bytes,
            mask_payload_data=use_frame_mask,
        )

    def format(self) -> memoryview:
        """
        Format this object to string(byte array) to send data to server.
        """
        if any(x not in (0, 1) for x in [self.fin, self.rsv1, self.rsv2, self.rsv3]):
            raise ValueError("not 0 or 1")
        if self.opcode not in ABNF.OPCODES:
            raise ValueError("Invalid OPCODE")

        if isinstance(self.data, str):
            self.data = self.data.encode("utf-8")
            self.data_start_offset_bytes = 0
            self.data_msg_length_bytes = len(self.data)

        # Reject invalid ranges before writing anything into the caller's buffer.
        # A Python slice would silently truncate a payload larger than the buffer.
        if (
            self.data_start_offset_bytes < 0
            or self.data_msg_length_bytes < 0
            or self.data_start_offset_bytes + self.data_msg_length_bytes > len(self.data)
        ):
            raise ValueError("Frame payload range is outside the buffer")
        if self.data_msg_length_bytes >= ABNF.LENGTH_63:
            raise ValueError("data is too long")

        frame_header = chr(
            self.fin << 7
            | self.rsv1 << 6
            | self.rsv2 << 5
            | self.rsv3 << 4
            | self.opcode
        ).encode("latin-1")
        if self.data_msg_length_bytes < ABNF.LENGTH_7:
            frame_header += chr(self.mask_value << 7 | self.data_msg_length_bytes).encode("latin-1")
        elif self.data_msg_length_bytes < ABNF.LENGTH_16:
            frame_header += chr(self.mask_value << 7 | 0x7E).encode("latin-1")
            frame_header += struct.pack("!H", self.data_msg_length_bytes)
        else:
            frame_header += chr(self.mask_value << 7 | 0x7F).encode("latin-1")
            frame_header += struct.pack("!Q", self.data_msg_length_bytes)

        if self.mask_value:
            if self.mask_payload_data:
                self.data = self._get_masked(self.get_mask_key(4))
                self.data_start_offset_bytes = 0
                self.data_msg_length_bytes = len(self.data)
            else:
                # OctoChange: prepend the header and zero key in a single write.
                # A copy fallback must leave the caller's entire buffer intact.
                frame_header += b"\x00\x00\x00\x00"

        if not self._prepend(frame_header):
            start = self.data_start_offset_bytes
            self.data = frame_header + memoryview(self.data)[start:start + self.data_msg_length_bytes]
            self.data_start_offset_bytes = 0
            self.data_msg_length_bytes = len(self.data)

        # Return a memoryview of the data buffer that contains the frame.
        return memoryview(self.data)[self.data_start_offset_bytes:self.data_start_offset_bytes + self.data_msg_length_bytes]

    def _prepend(self, prefix: bytes) -> bool:
        prefix_len = len(prefix)
        if prefix_len > self.data_start_offset_bytes or isinstance(self.data, (str, bytes)):
            return False

        start_offset_bytes = self.data_start_offset_bytes - prefix_len
        try:
            self.data[start_offset_bytes:self.data_start_offset_bytes] = prefix
        except TypeError:
            return False

        self.data_start_offset_bytes = start_offset_bytes
        self.data_msg_length_bytes += prefix_len
        return True

    def _get_payload(self) -> Union[str, bytes, bytearray, memoryview]:
        if isinstance(self.data, str):
            return self.data

        data_end_offset_bytes = self.data_start_offset_bytes + self.data_msg_length_bytes
        return self.data[self.data_start_offset_bytes:data_end_offset_bytes]

    def _get_masked(self, mask_key: Union[str, bytes], mask_data: bool = True) -> bytes:
        payload = self._get_payload()
        if mask_data:
            s = ABNF.mask(mask_key, payload)
        elif isinstance(payload, str):
            s = payload.encode("utf-8")
        else:
            s = bytes(payload)

        if isinstance(mask_key, str):
            mask_key = mask_key.encode("utf-8")

        return mask_key + s

    @staticmethod
    def mask(mask_key: Union[str, bytes, bytearray], data: Union[str, bytes, bytearray]) -> bytes:
        """
        Mask or unmask data. Just do xor for each byte

        Parameters
        ----------
        mask_key: bytes or str
            4 byte mask.
        data: bytes or str
            data to mask/unmask.
        """
        if data is None:
            data = ""

        if isinstance(mask_key, str):
            mask_key = mask_key.encode("latin-1")

        if isinstance(data, str):
            data = data.encode("latin-1")

        return _mask(array.array("B", mask_key), array.array("B", data))


class frame_buffer:
    _HEADER_MASK_INDEX = 5
    _HEADER_LENGTH_INDEX = 6

    def __init__(
        self, recv_into_fn: Callable[[Union[bytearray, memoryview]], int], skip_utf8_validation: bool
    ) -> None:
        self.recv = recv_into_fn
        self.recv_into = recv_into_fn
        # A legacy recv callback may return data for more than one frame.
        self.recv_buffer = bytearray()
        self.skip_utf8_validation = skip_utf8_validation
        # Set once the stream has lost frame sync; see _lose_sync().
        self.sync_error: Optional[str] = None
        self.close_frame: Optional[ABNF] = None
        self.ping_deadline = None
        self.clear()
        self.lock = Lock()

    def clear(self) -> None:
        self.header: Optional[tuple] = None
        self.length: Optional[int] = None
        self.mask_value: Optional[Union[bytes, bytearray, str]] = None

    def needs_header(self) -> bool:
        return self.header is None

    def recv_header(self) -> None:
        header_buffer = self.recv_strict(2)
        b1 = header_buffer[0]
        fin = b1 >> 7 & 1
        rsv1 = b1 >> 6 & 1
        rsv2 = b1 >> 5 & 1
        rsv3 = b1 >> 4 & 1
        opcode = b1 & 0xF
        b2 = header_buffer[1]
        has_mask = b2 >> 7 & 1
        length_bits = b2 & 0x7F
        self.header = (fin, rsv1, rsv2, rsv3, opcode, has_mask, length_bits)

    def has_mask(self) -> Union[bool, int]:
        if not self.header:
            return False
        header_val: int = self.header[frame_buffer._HEADER_MASK_INDEX]
        return header_val

    def needs_length(self) -> bool:
        return self.length is None

    def recv_length(self) -> None:
        if self.header is None:
            raise WebSocketProtocolException("Header not received")
        bits = self.header[frame_buffer._HEADER_LENGTH_INDEX]
        length_bits = bits & 0x7F
        if length_bits == 0x7E:
            v = self.recv_strict(2)
            length = struct.unpack("!H", v)[0]
            if length < ABNF.LENGTH_7:
                self._lose_sync("Invalid 16-bit frame length.")
        elif length_bits == 0x7F:
            v = self.recv_strict(8)
            length = struct.unpack("!Q", v)[0]
            if length < ABNF.LENGTH_16 or length >= ABNF.LENGTH_63:
                self._lose_sync("Invalid 64-bit frame length.")
        else:
            length = length_bits
        self.length = length

    def _lose_sync(self, message: str) -> NoReturn:
        # The length field has been consumed but the payload has not, so the
        # stream is no longer at a frame boundary. Reading on would parse the
        # payload as frame headers, letting the peer hide frames inside what
        # intermediaries see as one frame's data. Fail the connection instead
        # (RFC 6455 7.1.7): this read and every later one raise.
        self.clear()
        self.recv_buffer.clear()
        self.sync_error = message
        raise WebSocketProtocolException(message)

    def needs_mask(self) -> bool:
        return self.mask_value is None

    def recv_mask(self) -> None:
        self.mask_value = self.recv_strict(4) if self.has_mask() else ""

    def recv_frame(self, *, closing: bool = False) -> ABNF:
        with self.lock:
            # A reader already inside recv_frame can consume the CLOSE while
            # the closing thread waits for this lock. Share that one reply.
            if closing and self.close_frame is not None:
                return self.close_frame
            if self.sync_error is not None:
                raise WebSocketProtocolException(
                    f"Frame stream out of sync after an earlier error: {self.sync_error}"
                )
            # Header
            if self.needs_header():
                self.recv_header()
            if self.header is None:
                raise WebSocketProtocolException("Header not received")
            fin, rsv1, rsv2, rsv3, opcode, has_mask, _ = self.header

            # Frame length
            if self.needs_length():
                self.recv_length()
            length = self.length

            # Mask
            if self.needs_mask():
                self.recv_mask()
            mask_value = self.mask_value

            # Payload
            if length is None:
                raise WebSocketProtocolException("Length not received")
            payload = self.recv_strict(length)
            if has_mask:
                if mask_value is None:
                    raise WebSocketProtocolException("Mask not received")
                payload = ABNF.mask(mask_value, payload)

            # Give a slow frame time to finish, but subsequent data frames
            # cannot indefinitely extend the unanswered PING's deadline.
            self.ping_deadline = None
            self.clear()

            frame = ABNF(fin, rsv1, rsv2, rsv3, opcode, has_mask, payload)
            frame.validate(self.skip_utf8_validation)
            if frame.opcode == ABNF.OPCODE_CLOSE:
                self.close_frame = frame

        return frame

    def recv_strict(self, bufsize: int) -> bytearray:
        if not isinstance(bufsize, int):
            raise ValueError("bufsize must be an integer")
        shortage = bufsize
        # Allocate the full buffer size we are using, we will copy from the socket directly into it.
        buffer = bytearray(bufsize)
        if self.recv_buffer:
            cached_bytes = self.recv_buffer[:bufsize]
            cached_len = len(cached_bytes)
            buffer[:cached_len] = cached_bytes
            del self.recv_buffer[:cached_len]
            shortage -= cached_len
        else:
            cached_len = 0
        with memoryview(buffer) as view:
            recv_so_far_bytes = cached_len
            while shortage > 0:
                # Limit buffer size that we pass to socket.recv() to avoid
                # fragmenting the heap -- the number of bytes recv() actually
                # reads is limited by socket buffer and is relatively small,
                # yet passing large numbers repeatedly causes lots of large
                # buffers allocated and then shrunk, which results in
                # fragmentation. 131072 is the default TCP buffer size on most Linux systems.
                this_read_size_bytes = min(16384, shortage)

                # Slicing the view isn't a copy, but it's sending a view of just that chunk of the buffer.
                # As long as the buffer is under 16384, this recv_into will fill the full buffer in the first call.
                chunk_view = view[
                    recv_so_far_bytes : recv_so_far_bytes + this_read_size_bytes
                ]
                try:
                    try:
                        read_result = self.recv_into(chunk_view)
                    except TypeError:
                        # Backward-compatible path for legacy recv(size)->bytes callables.
                        read_result = self.recv(this_read_size_bytes)
                except Exception:
                    if recv_so_far_bytes:
                        self.recv_buffer[:0] = view[:recv_so_far_bytes]
                    raise

                if isinstance(read_result, int):
                    bytes_read = read_result
                elif isinstance(read_result, (bytes, bytearray, memoryview)):
                    # OctoChange: recv_into writes directly into our view. Only legacy recv
                    # callbacks can return more data than we asked for, including the next frame.
                    bytes_read = min(len(read_result), this_read_size_bytes)
                    chunk_view[:bytes_read] = read_result[:bytes_read]
                    if bytes_read < len(read_result):
                        self.recv_buffer.extend(read_result[bytes_read:])
                else:
                    # Match upstream when a legacy callback stops returning bytes.
                    return buffer[:recv_so_far_bytes]

                if bytes_read == 0:
                    raise WebSocketConnectionClosedException(
                        "Connection to remote host was lost."
                    )
                recv_so_far_bytes += bytes_read
                shortage -= bytes_read
                # OctoChange: extend the idle budget only on a multi-read field.
                # A healthy large transfer can defer the next control frame.
                deadline = self.ping_deadline
                if deadline is not None and (shortage or recv_so_far_bytes > bytes_read):
                    deadline.progress()

            return buffer


class continuous_frame:
    def __init__(self, fire_cont_frame: bool, skip_utf8_validation: bool) -> None:
        self.fire_cont_frame = fire_cont_frame
        self.skip_utf8_validation = skip_utf8_validation
        self.cont_data: Optional[List[Any]] = None
        self.recving_frames: Optional[int] = None

    def is_building(self) -> bool:
        return self.recving_frames is not None or self.cont_data is not None

    def validate(self, frame: ABNF) -> None:
        if not self.recving_frames and frame.opcode == ABNF.OPCODE_CONT:
            raise WebSocketProtocolException("Illegal frame")
        if self.recving_frames and frame.opcode in (
            ABNF.OPCODE_TEXT,
            ABNF.OPCODE_BINARY,
        ):
            raise WebSocketProtocolException("Illegal frame")

    def add(self, frame: ABNF) -> None:
        if self.fire_cont_frame:
            if frame.opcode in (ABNF.OPCODE_TEXT, ABNF.OPCODE_BINARY):
                self.recving_frames = frame.opcode
            self.cont_data = [frame.opcode, frame.data]
            if frame.fin:
                self.recving_frames = None
            return

        if self.cont_data:
            self.cont_data[1] += frame.data
        else:
            if frame.opcode in (ABNF.OPCODE_TEXT, ABNF.OPCODE_BINARY):
                self.recving_frames = frame.opcode
            self.cont_data = [frame.opcode, frame.data]

        if frame.fin:
            self.recving_frames = None

    def is_fire(self, frame: ABNF) -> Union[bool, int]:
        return frame.fin or self.fire_cont_frame

    @staticmethod
    def validate_text(data: Union[str, bytes, bytearray]) -> None:
        # Only validate complete messages. A code point can straddle frames.
        if not validate_utf8(data):
            raise WebSocketPayloadException("Invalid UTF-8 text payload")

    def extract(self, frame: ABNF) -> tuple:
        data = self.cont_data
        if data is None:
            raise WebSocketProtocolException("No continuation data available")
        frame.data = data[1]
        self.cont_data = None
        if self.fire_cont_frame:
            return data[0], frame
        if data[0] == ABNF.OPCODE_TEXT and not self.skip_utf8_validation:
            self.validate_text(frame.data)
        return data[0], frame
