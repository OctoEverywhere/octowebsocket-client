"""Force specific orderings at the socket and the send lock."""

import threading
import unittest
from unittest.mock import Mock, patch

import octowebsocket as ws
from octowebsocket.tests._concurrency import finish, isolated, worker
from octowebsocket.tests._fakes import FakePeer


class ThreadSafetyTest(unittest.TestCase):
    def setUp(self):
        self.peer = FakePeer(timeout=4)
        self.addCleanup(self.peer.close)
        self.sock = ws.WebSocket()
        self.sock.sock = self.peer.client
        self.sock.connected = True

    @isolated()
    def test_writer_queued_before_close_cannot_send_afterwards(self):
        formatted, release = threading.Event(), threading.Event()
        frame = ws.ABNF.create_frame(b"late", ws.ABNF.OPCODE_BINARY)
        original = frame.format
        rejected = []

        def format_late():
            data = original()
            formatted.set()
            self.assertTrue(release.wait(2))
            return data

        def write():
            try:
                self.sock.send_frame(frame)
            except ws.WebSocketConnectionClosedException:
                rejected.append(True)

        frame.format = format_late
        writer = worker(write)
        self.assertTrue(formatted.wait(2))
        closer = worker(self.sock.close)
        self.assertEqual(self.peer.read_frame()[0], ws.ABNF.OPCODE_CLOSE)
        release.set()
        finish(writer)
        self.peer.send_frame(ws.ABNF.OPCODE_CLOSE, b"\x03\xe8")
        finish(closer)
        self.assertEqual(self.peer.peer.recv(1), b"")
        self.assertEqual(rejected, [True])

    @isolated()
    def test_simultaneous_local_and_peer_close_sends_one_close(self):
        # The reader already owns the first half of the peer's CLOSE.
        partial = threading.Event()
        original = self.sock.frame_buffer.recv_into

        def read(buf):
            if len(buf) == 1:
                partial.set()
            return original(buf)

        self.sock.frame_buffer.recv_into = read
        self.peer.send_raw(b"\x88")
        reader = worker(self.sock.recv_data_frame, True)
        self.assertTrue(partial.wait(2))
        closer = worker(self.sock.close)
        self.assertEqual(self.peer.read_frame()[0], ws.ABNF.OPCODE_CLOSE)
        self.peer.send_raw(b"\x02\x03\xe8")
        finish(reader)
        finish(closer, timeout=2)
        self.assertEqual(self.peer.peer.recv(1), b"")
        self.assertEqual(self.sock.close_frame.data, b"\x03\xe8")

    @isolated()
    def test_partial_writes_serialize_ping_pong_and_binary(self):
        gate = threading.Barrier(4, timeout=2)
        original = self.sock._send
        self.sock._send = lambda data: original(data[:3])

        def write(payload, opcode):
            gate.wait()
            self.sock.send(payload, opcode)

        frames = [(b"abc" * 250, 2), (b"ping", 9), (b"pong", 10)]
        threads = [worker(write, *pair) for pair in frames]
        gate.wait()
        wire = [self.peer.read_frame() for _ in threads]
        for t in threads:
            finish(t)
        self.assertCountEqual([(op, bytes(data)) for op, data in wire],
                              [(op, data) for data, op in frames])

    def test_nonblocking_zero_write_does_not_spin(self):
        self.peer.client.settimeout(0)
        with patch.object(self.sock, "_send", side_effect=[0, AssertionError("spin")]):
            with self.assertRaises(ws.WebSocketTimeoutException):
                self.sock.send(b"test", 2)

    @isolated()
    def test_reentrant_close_during_ping_cancellation(self):
        app = ws.WebSocketApp("ws://unused.invalid/")
        app.sock = Mock(close_frame=None)
        deadline = app._ping_deadline = Mock()
        deadline.cancel.side_effect = app.close
        closer = worker(app.close)
        finish(closer)
        deadline.cancel.assert_called_once()
        self.assertIsNone(app.sock)

    @isolated()
    def test_many_close_callers_never_wait_for_each_other(self):
        first = worker(self.sock.close)
        self.assertEqual(self.peer.read_frame()[0], 8)
        followers = [worker(self.sock.close) for _ in range(6)]
        for follower in followers:
            finish(follower, timeout=1)
        self.peer.send_frame(8, b"\x03\xe8")
        finish(first)
        self.assertEqual(self.peer.peer.recv(1), b"")
