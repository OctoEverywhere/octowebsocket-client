"""Run short cases by default. Set OCTOWS_STRESS=1 for the full local counts."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import os
from queue import Queue
import threading
import unittest
from unittest.mock import patch

from octowebsocket import (
    ABNF,
    WebSocket,
    WebSocketApp,
    WebSocketConnectionClosedException,
)
from octowebsocket.tests._concurrency import finish, isolated, upgrade, worker
from octowebsocket.tests._fakes import FakePeer


FULL = os.environ.get("OCTOWS_STRESS") == "1"
DEADLINE = 180 if FULL else 20


class ConnectionStressTests(unittest.TestCase):
    @contextmanager
    def connection(self, drop=False):
        peer = FakePeer(timeout=5)
        received = Queue()
        opened = threading.Event()
        events = []
        app = WebSocketApp(
            "ws://local.invalid/",
            socket=peer.client,
            on_open=lambda _: opened.set(),
            on_data=lambda _, data, *args: received.put(bytes(data)),
            on_error=lambda *_: events.append("error"),
            on_close=lambda *_: events.append("close"),
        )
        try:
            runner = worker(
                app.run_forever,
                ping_interval=30,
                ping_timeout=5,
                skip_utf8_validation=True,
            )
            upgrade(peer)
            self.assertTrue(opened.wait(5), events)
            yield app, peer, received
            if drop:
                peer.peer.close()
            else:
                peer.send_frame(ABNF.OPCODE_CLOSE, b"\x03\xe8")
                self.assertEqual(peer.read_frame()[0], ABNF.OPCODE_CLOSE)
            finish(runner, timeout=5)
            self.assertTrue(received.empty())
            self.assertEqual(events, ["error", "close"] if drop else ["close"])
            self.assertEqual(peer.client.fileno(), -1)
            self.assertIsNone(app.sock)
            self.assertIsNone(app.ping_thread)
        finally:
            peer.close()

    def exchange(self, connection, payload):
        app, peer, received = connection
        # The plugins queue a view into a larger buffer and use the zero mask.
        app.send(
            bytearray(14) + payload + b"tail",
            ABNF.OPCODE_BINARY,
            False,
            14,
            len(payload),
        )
        self.assertEqual(peer.read_frame(), (ABNF.OPCODE_BINARY, payload))
        peer.send_frame(ABNF.OPCODE_BINARY, payload[:3], fin=0)
        peer.send_frame(ABNF.OPCODE_PING, b"check")
        peer.send_frame(ABNF.OPCODE_CONT, payload[3:])
        self.assertEqual(peer.read_frame(), (ABNF.OPCODE_PONG, b"check"))
        self.assertEqual(received.get(timeout=5), payload)

    @isolated(timeout=DEADLINE)
    def test_sequential_connections(self):
        for i in range(1000 if FULL else 3):
            with self.connection() as client:
                self.exchange(client, f"connection-{i}".encode())

    @isolated(timeout=DEADLINE)
    def test_forced_disconnects(self):
        for _ in range(500 if FULL else 3):
            with self.connection(drop=True) as (_, peer, _):
                peer.send_raw(b"\x82\x06abc")

    @isolated(timeout=DEADLINE)
    def test_frontend_churn_alongside_service_traffic(self):
        count = 1000 if FULL else 8
        parallel = 25 if FULL else 4
        ready = threading.Barrier(parallel + 1, timeout=10)

        def frontend(i):
            with self.connection() as client:
                # The first group must actually be open together.
                if i < parallel:
                    ready.wait()
                self.exchange(client, f"frontend-{i}".encode())

        with self.connection() as service, ThreadPoolExecutor(parallel) as pool:
            jobs = [pool.submit(frontend, i) for i in range(count)]
            ready.wait()
            for i, job in enumerate(jobs):
                self.exchange(service, f"service-{i}".encode())
                job.result(timeout=10)

    @isolated(timeout=DEADLINE)
    def test_send_during_close(self):
        for i in range(500 if FULL else 6):
            peer = FakePeer(timeout=3)
            sock = WebSocket()
            sock.sock = peer.client
            sock.connected = True
            start = threading.Barrier(2, timeout=3)

            def send():
                start.wait()
                try:
                    sock.send_binary(b"payload")
                except WebSocketConnectionClosedException:
                    pass

            def close():
                start.wait()
                sock.close()

            try:
                # Alternate which worker releases the barrier.
                if i % 2:
                    sender, closer = worker(send), worker(close)
                else:
                    closer, sender = worker(close), worker(send)
                opcode, payload = peer.read_frame()
                if opcode == ABNF.OPCODE_BINARY:
                    self.assertEqual(payload, b"payload")
                    opcode, _ = peer.read_frame()
                self.assertEqual(opcode, ABNF.OPCODE_CLOSE)
                # A losing writer must reject the send even before the ACK.
                finish(sender)
                peer.send_frame(ABNF.OPCODE_CLOSE, b"\x03\xe8")
                finish(closer)
                self.assertEqual(peer.peer.recv(1), b"", "bytes sent after CLOSE")
            finally:
                peer.close()

    @isolated()
    def test_local_close_while_peer_close_reply_is_queued(self):
        peer = FakePeer(timeout=3)
        self.addCleanup(peer.close)
        sock = WebSocket()
        sock.sock = peer.client
        sock.connected = True
        queued = threading.Event()
        release = threading.Event()
        received = []
        send_frame = sock.send_frame

        def pause_reply(frame):
            # Only hold the reader's reply, not a concurrent local CLOSE.
            if threading.current_thread() is reader:
                queued.set()
                self.assertTrue(release.wait(3))
            return send_frame(frame)

        sock.send_frame = pause_reply
        reader = worker(lambda: received.append(sock.recv_data_frame(True)))
        peer.send_frame(ABNF.OPCODE_CLOSE, b"\x03\xe8bye")
        self.assertTrue(queued.wait(3))
        try:
            finish(worker(sock.close), timeout=2)
        finally:
            release.set()
        finish(reader)
        self.assertEqual(received[0][0], ABNF.OPCODE_CLOSE)
        self.assertEqual(received[0][1].data, b"\x03\xe8bye")
        sock.close()
        self.assertEqual(peer.read_frame()[0], ABNF.OPCODE_CLOSE)
        self.assertEqual(peer.peer.recv(1), b"", "duplicate CLOSE")

    @isolated(timeout=DEADLINE)
    def test_delayed_ping_worker_during_reconnect(self):
        for _ in range(500 if FULL else 5):
            started = threading.Event()
            release = threading.Event()
            unexpected = []

            class BlockedSocket:
                def ping(self, payload):
                    started.set()
                    release.wait(3)

            class Replacement:
                def ping(self, payload):
                    unexpected.append(payload)

            app = WebSocketApp("ws://local.invalid/")
            app.keep_running = True
            app.sock = BlockedSocket()
            app.ping_interval = 0.001
            app._start_ping_thread()
            old = app.ping_thread
            self.assertTrue(started.wait(3))
            # Simulate the three-second join deadline without 500 real waits.
            with patch.object(old, "join", return_value=None):
                app._stop_ping_thread()
            app.sock = Replacement()
            app.stop_ping = threading.Event()
            release.set()
            finish(old)
            self.assertEqual(unexpected, [])
