"""Cancellation must win even when connect(), callbacks and close() overlap."""

import threading
import unittest
from unittest.mock import Mock, patch

import octowebsocket as ws
from octowebsocket.tests._concurrency import finish, isolated, upgrade, worker
from octowebsocket.tests._fakes import FakePeer


class ConnectionLifecycleTest(unittest.TestCase):
    def app(self):
        return ws.WebSocketApp(
            "ws://unused.invalid/", on_error=Mock(), on_close=Mock(), on_open=Mock()
        )

    def assert_cancelled(self, app):
        app.on_open.assert_not_called()
        app.on_error.assert_not_called()
        app.on_close.assert_called_once()
        self.assertIsNone(app.sock)
        self.assertIsNone(app.ping_thread)
        self.assertFalse(app.keep_running)

    def test_cancel_before_run_does_not_dial(self):
        app = self.app()
        app.cancel_event = threading.Event()
        app.cancel_event.set()
        with patch("octowebsocket._app.WebSocket") as create:
            create.return_value.connect.side_effect = AssertionError("unexpected dial")
            self.assertFalse(app.run_forever())
            create.assert_not_called()
        self.assert_cancelled(app)

    @isolated()
    def test_close_after_upgrade_before_connect_returns(self):
        peer = FakePeer(timeout=3)
        self.addCleanup(peer.close)
        app = self.app()
        app.prepared_socket = peer.client
        ready, release = threading.Event(), threading.Event()
        original = ws.WebSocket.connect

        def slow_return(sock, *args, **kwargs):
            original(sock, *args, **kwargs)
            ready.set()
            self.assertTrue(release.wait(3))

        with patch.object(ws.WebSocket, "connect", slow_return), patch.object(
            app, "_start_ping_thread", wraps=app._start_ping_thread
        ) as ping:
            runner = worker(app.run_forever, ping_interval=1)
            upgrade(peer)
            self.assertTrue(ready.wait(2))
            closer = worker(app.close)
            self.assertEqual(peer.read_frame()[0], ws.ABNF.OPCODE_CLOSE)
            peer.send_frame(ws.ABNF.OPCODE_CLOSE, b"\x03\xe8bye")
            finish(closer)
            release.set()
            finish(runner)
            ping.assert_not_called()
        self.assert_cancelled(app)
        app.on_close.assert_called_with(app, 1000, "bye")
        self.assertEqual(peer.client.fileno(), -1)

    @isolated()
    def test_cancel_while_waiting_for_upgrade(self):
        peer = FakePeer(timeout=5)
        self.addCleanup(peer.close)
        app = self.app()
        app.prepared_socket = peer.client
        runner = worker(app.run_forever, ping_interval=1)
        self.assertTrue(peer.peer.recv(1))
        app.close()
        finish(runner, timeout=2)
        self.assert_cancelled(app)
        self.assertEqual(peer.client.fileno(), -1)

    @isolated()
    def test_close_in_open_does_not_enter_dispatcher(self):
        app = self.app()
        peer = FakePeer(timeout=3)
        self.addCleanup(peer.close)
        app.prepared_socket = peer.client
        app.on_open.side_effect = lambda conn: conn.close()
        with patch("octowebsocket._app.Dispatcher.read") as read:
            runner = worker(app.run_forever)
            upgrade(peer)
            self.assertEqual(peer.read_frame()[0], ws.ABNF.OPCODE_CLOSE)
            peer.send_frame(ws.ABNF.OPCODE_CLOSE, b"\x03\xe8bye")
            finish(runner)
            read.assert_not_called()
        app.on_open.assert_called_once()
        app.on_error.assert_not_called()
        app.on_close.assert_called_once_with(app, 1000, "bye")

    def test_no_late_data_after_cancellation(self):
        app = self.app()
        app.on_data = Mock()
        app.on_message = Mock()

        def receive(_):
            app.close()
            return ws.ABNF.OPCODE_BINARY, ws.ABNF(opcode=2, data=b"late")

        with patch("octowebsocket._app.WebSocket") as create, patch(
            "octowebsocket._app.Dispatcher.read", side_effect=lambda _, read, check: read()
        ):
            create.return_value.close_frame = None
            create.return_value.recv_data_frame.side_effect = receive
            self.assertFalse(app.run_forever())
        app.on_close.assert_called_once()
        app.on_data.assert_not_called()
        app.on_message.assert_not_called()
        app.on_error.assert_not_called()
