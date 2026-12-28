"""Real local transports with broken peers. Scale deadlines down, not frame sizes."""

import socket
import threading
import time
import unittest
from unittest.mock import patch

import octowebsocket as ws
from octowebsocket.tests._concurrency import finish, isolated, upgrade, worker
from octowebsocket.tests._fakes import FakePeer


class StalledSocketTests(unittest.TestCase):
    def setUp(self):
        self.peer = FakePeer(timeout=5)
        self.addCleanup(self.peer.close)
        self.sock = ws.WebSocket()
        self.sock.sock = self.peer.client
        self.sock.connected = True

    @isolated()
    def test_cannot_start_watchdog_closes_instead_of_hanging(self):
        with patch.object(threading.Thread, "start", side_effect=RuntimeError("thread limit")):
            self.sock.close()
        self.assertIsNone(self.sock.sock)
        self.assertEqual(self.peer.peer.recv(1), b"")

    @isolated()
    def test_close_interrupts_stalled_frame(self):
        reading = threading.Event()
        recv = self.sock.frame_buffer.recv_into

        def receive(view):
            if len(view) == 5:
                reading.set()
            return recv(view)

        def reader():
            with self.assertRaises((OSError, ws.WebSocketException)):
                self.sock.recv_frame()

        self.sock.frame_buffer.recv_into = receive
        self.peer.send_raw(b"\x82\x05")
        thread = worker(reader)
        self.assertTrue(reading.wait(2))
        with patch.object(ws.WebSocket, "CLOSE_DEADLINE", .25, create=True):
            closer = worker(self.sock.close)
            finish(closer, timeout=2)
            finish(thread, timeout=2)
        self.assertIsNone(self.sock.sock)

    @isolated()
    def test_close_interrupts_stalled_writer_and_waiting_ping(self):
        self.peer.client.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)
        self.peer.peer.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        entered = threading.Event()
        send = self.sock._send

        def observe_write(data):
            entered.set()
            return send(data[:4096])

        def write(op, data):
            with self.assertRaises((OSError, ws.WebSocketException)):
                self.sock.send(data, op, False)

        self.sock._send = observe_write
        writer = worker(write, 2, b"a" * 2097152)
        self.assertTrue(entered.wait(2))
        ping = worker(write, 9, b"ping")
        with patch.object(ws.WebSocket, "CLOSE_DEADLINE", .25, create=True):
            closer = worker(self.sock.close)
            for thread in (writer, closer, ping):
                finish(thread, timeout=2)
        self.assertIsNone(self.sock.sock)

    @isolated()
    def test_no_pong_during_partial_header_or_payload(self):
        for prefix in (b"\x82", b"\x82\x05a"):
            peer = FakePeer(timeout=5)
            self.addCleanup(peer.close)
            events = []
            app = ws.WebSocketApp(
                "ws://local.invalid/", socket=peer.client,
                on_error=lambda _, err: events.append(type(err)),
                on_close=lambda *_: events.append("closed"),
            )
            runner = worker(app.run_forever, ping_interval=.25, ping_timeout=.15)
            upgrade(peer)
            peer.send_raw(prefix)
            self.assertEqual(peer.read_frame()[0], ws.ABNF.OPCODE_PING)
            finish(runner, timeout=2)
            self.assertEqual(events, [ws.WebSocketTimeoutException, "closed"])
            self.assertIsNone(app.ping_thread)
            self.assertEqual(peer.client.fileno(), -1)

    @isolated()
    def test_continuous_frames_cannot_replace_a_pong(self):
        errors = []
        app = ws.WebSocketApp(
            "ws://local.invalid/", socket=self.peer.client,
            on_error=lambda _, err: errors.append(type(err)),
        )
        runner = worker(app.run_forever, ping_interval=.25, ping_timeout=.15)
        upgrade(self.peer)
        self.assertEqual(self.peer.read_frame()[0], 9)
        # These multi-read frames are individually healthy. There is still
        # a frame boundary at which the peer must answer the original ping.
        for _ in range(25):
            if not runner.is_alive():
                break
            try:
                self.peer.send_frame(2, b"x" * 20000)
            except OSError:
                break
            time.sleep(.04)
        try:
            # The peer can see EOF before the dispatch thread has run on_close.
            runner.join(1)
            self.assertFalse(runner.is_alive())
        finally:
            self.peer.peer.close()
            finish(runner)
        self.assertEqual(errors, [ws.WebSocketTimeoutException])

    @isolated()
    def test_progress_during_one_long_frame_allows_pong_at_frame_boundary(self):
        events = []
        app = ws.WebSocketApp(
            "ws://local.invalid/", socket=self.peer.client,
            on_error=lambda _, err: events.append(str(err)),
            on_message=lambda _, msg: events.append(bytes(msg)),
            on_pong=lambda *_: events.append("pong"),
        )
        runner = worker(app.run_forever, ping_interval=.5, ping_timeout=.3)
        upgrade(self.peer)
        self.peer.send_raw(b"\x82\x06")
        self.assertEqual(self.peer.read_frame()[0], 9)
        # A PONG cannot be interleaved in the middle of a frame.
        for _ in range(5):
            self.peer.send_raw(b"x")
            time.sleep(.09)
        self.peer.send_raw(b"x\x8a\x00\x88\x02\x03\xe8")
        self.assertEqual(self.peer.read_frame()[0], 8)
        finish(runner)
        self.assertEqual(events, [b"xxxxxx", "pong"])
