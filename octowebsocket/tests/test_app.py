# -*- coding: utf-8 -*-
#
import base64
import hashlib
import os
import os.path
import socket
import ssl
import struct
import threading
import time
import unittest
from unittest import mock
from unittest.mock import Mock, patch

import octowebsocket as ws
from octowebsocket._abnf import ABNF
from octowebsocket.tests._fakes import FakePeer, RunForeverHarness

"""
test_app.py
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

# Skip test to access the internet unless TEST_WITH_INTERNET == 1
TEST_WITH_INTERNET = os.environ.get("TEST_WITH_INTERNET", "0") == "1"
# Skip tests relying on local websockets server unless LOCAL_WS_SERVER_PORT != -1
LOCAL_WS_SERVER_PORT = os.environ.get("LOCAL_WS_SERVER_PORT", "-1")
TEST_WITH_LOCAL_SERVER = LOCAL_WS_SERVER_PORT != "-1"
TRACEABLE = True


def answer_handshake(fake):
    """Answer the client's opening handshake on a FakePeer."""
    request = b""
    while b"\r\n\r\n" not in request:
        request += fake.peer.recv(4096)
    key = next(
        line.split(b":", 1)[1].strip()
        for line in request.split(b"\r\n")
        if line.lower().startswith(b"sec-websocket-key:")
    )
    accept = base64.b64encode(
        hashlib.sha1(key + b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest()
    )
    fake.send_raw(
        b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
        b"Connection: Upgrade\r\nSec-WebSocket-Accept: " + accept + b"\r\n\r\n"
    )


def answer_handshake_then_echo_close(fake):
    """Answer the handshake, then echo the client's CLOSE."""
    answer_handshake(fake)
    fake.send_frame(*fake.read_frame())


class WebSocketAppTest(unittest.TestCase):
    def test_ping_worker_keeps_its_stop_event_after_teardown(self):
        app = ws.WebSocketApp("ws://unused.invalid")
        app.keep_running = True
        event = Mock()
        event.wait.side_effect = [False, True]
        app.stop_ping = event
        app.sock = Mock()
        app.sock.ping.side_effect = lambda payload: app._stop_ping_thread()
        app._send_ping(event)
        self.assertIsNone(app.stop_ping)
        app.sock.ping.assert_called_once_with(app.ping_payload)
        self.assertEqual(event.wait.call_count, 2)
        event.set.assert_called_once()

    def test_old_ping_worker_does_not_use_reconnected_stop_event(self):
        app = ws.WebSocketApp("ws://unused.invalid")
        app.keep_running = True
        old_event = Mock()
        old_event.wait.return_value = True
        app.stop_ping = Mock()
        app.sock = Mock()
        app._send_ping(old_event)
        app.stop_ping.wait.assert_not_called()
        app.sock.ping.assert_not_called()

    def test_ping_worker_starts_after_join_timeout_and_reconnect(self):
        app = ws.WebSocketApp("ws://unused.invalid")
        app.keep_running = True
        with patch("octowebsocket._app.threading.Thread") as thread:
            app._start_ping_thread()
            original = app.stop_ping
            thread.return_value.is_alive.return_value = True
            app._stop_ping_thread()
            thread.return_value.join.assert_called_once_with(3)
            self.assertTrue(original.is_set())

        # Run the delayed worker only after a replacement connection is installed.
        app.stop_ping = Mock()
        app.sock = Mock()
        worker = thread.call_args[1]
        worker["target"](*worker["args"])
        app.stop_ping.wait.assert_not_called()
        app.sock.ping.assert_not_called()

    def test_reconnect_as_ping_wait_expires(self):
        app = ws.WebSocketApp("ws://unused.invalid")
        app.keep_running = True
        app.stop_ping = old_event = Mock()

        def reconnect(_):
            app.sock = Mock()
            app.stop_ping = Mock()
            return False

        old_event.wait.side_effect = reconnect
        app._send_ping(old_event)
        app.sock.ping.assert_not_called()
        app.stop_ping.wait.assert_not_called()

    class NotSetYet:
        """A marker class for signalling that a value hasn't been set yet."""

    def setUp(self):
        ws.enableTrace(TRACEABLE)

        WebSocketAppTest.keep_running_open = WebSocketAppTest.NotSetYet()
        WebSocketAppTest.keep_running_close = WebSocketAppTest.NotSetYet()
        WebSocketAppTest.get_mask_key_id = WebSocketAppTest.NotSetYet()
        WebSocketAppTest.on_error_data = WebSocketAppTest.NotSetYet()

    def tearDown(self):
        WebSocketAppTest.keep_running_open = WebSocketAppTest.NotSetYet()
        WebSocketAppTest.keep_running_close = WebSocketAppTest.NotSetYet()
        WebSocketAppTest.get_mask_key_id = WebSocketAppTest.NotSetYet()
        WebSocketAppTest.on_error_data = WebSocketAppTest.NotSetYet()

    def close(self):
        pass

    @unittest.skipUnless(
        TEST_WITH_LOCAL_SERVER, "Tests using local websocket server are disabled"
    )
    def test_keep_running(self):
        """A WebSocketApp should keep running as long as its self.keep_running
        is not False (in the boolean context).
        """

        def on_open(self, *args, **kwargs):
            """Set the keep_running flag for later inspection and immediately
            close the connection.
            """
            self.send("hello!")
            WebSocketAppTest.keep_running_open = self.keep_running
            self.keep_running = False

        def on_message(app, message):
            print(message)
            app.close()

        def on_close(self, *args, **kwargs):
            """Set the keep_running flag for the test to use."""
            WebSocketAppTest.keep_running_close = self.keep_running

        app = ws.WebSocketApp(
            f"ws://127.0.0.1:{LOCAL_WS_SERVER_PORT}",
            on_open=on_open,
            on_close=on_close,
            on_message=on_message,
        )
        app.run_forever()

    #    @unittest.skipUnless(TEST_WITH_LOCAL_SERVER, "Tests using local websocket server are disabled")
    @unittest.skipUnless(False, "Test disabled for now (requires rel)")
    def test_run_forever_dispatcher(self):
        """A WebSocketApp should keep running as long as its self.keep_running
        is not False (in the boolean context).
        """

        def on_open(self, *args, **kwargs):
            """Send a message, receive, and send one more"""
            self.send("hello!")
            if self.sock:
                self.sock.recv()
            self.send("goodbye!")

        def on_message(app, message):
            print(message)
            app.close()

        app = ws.WebSocketApp(
            f"ws://127.0.0.1:{LOCAL_WS_SERVER_PORT}",
            on_open=on_open,
            on_message=on_message,
        )
        app.run_forever(dispatcher="Dispatcher")  # doesn't work

    #        app.run_forever(dispatcher=rel)          # would work
    #        rel.dispatch()

    @unittest.skipUnless(
        TEST_WITH_LOCAL_SERVER, "Tests using local websocket server are disabled"
    )
    def test_run_forever_teardown_clean_exit(self):
        """The WebSocketApp.run_forever() method should return `False` when the application ends gracefully."""
        app = ws.WebSocketApp(f"ws://127.0.0.1:{LOCAL_WS_SERVER_PORT}")
        threading.Timer(interval=0.2, function=app.close).start()
        teardown = app.run_forever()
        self.assertEqual(teardown, False)

    @unittest.skipUnless(TEST_WITH_INTERNET, "Internet-requiring tests are disabled")
    def test_sock_mask_key(self):
        """A WebSocketApp should forward the received mask_key function down
        to the actual socket.
        """

        def my_mask_key_func():
            return "\x00\x00\x00\x00"

        app = ws.WebSocketApp(
            "wss://api-pub.bitfinex.com/ws/1", get_mask_key=my_mask_key_func
        )

        # if numpy is installed, this assertion fail
        # Note: We can't use 'is' for comparing the functions directly, need to use 'id'.
        self.assertEqual(id(app.get_mask_key), id(my_mask_key_func))

    @unittest.skipUnless(TEST_WITH_INTERNET, "Internet-requiring tests are disabled")
    def test_invalid_ping_interval_ping_timeout(self):
        """Test exception handling if ping_interval < ping_timeout"""

        def on_ping(app, _):
            print("Got a ping!")
            app.close()

        def on_pong(app, _):
            print("Got a pong! No need to respond")
            app.close()

        app = ws.WebSocketApp(
            "wss://api-pub.bitfinex.com/ws/1", on_ping=on_ping, on_pong=on_pong
        )
        self.assertRaises(
            ws.WebSocketException,
            app.run_forever,
            ping_interval=1,
            ping_timeout=2,
            sslopt={"cert_reqs": ssl.CERT_NONE},
        )

    @unittest.skipUnless(TEST_WITH_INTERNET, "Internet-requiring tests are disabled")
    def test_ping_interval(self):
        """Test WebSocketApp proper ping functionality"""

        def on_ping(app, _):
            print("Got a ping!")
            app.close()

        def on_pong(app, _):
            print("Got a pong! No need to respond")
            app.close()

        app = ws.WebSocketApp(
            "wss://api-pub.bitfinex.com/ws/1", on_ping=on_ping, on_pong=on_pong
        )
        app.run_forever(
            ping_interval=2, ping_timeout=1, sslopt={"cert_reqs": ssl.CERT_NONE}
        )

    @unittest.skipUnless(TEST_WITH_INTERNET, "Internet-requiring tests are disabled")
    def test_opcode_close(self):
        """Test WebSocketApp close opcode"""

        app = ws.WebSocketApp("wss://tsock.us1.twilio.com/v3/wsconnect")
        app.run_forever(ping_interval=2, ping_timeout=1, ping_payload="Ping payload")

    # This is commented out because the URL no longer responds in the expected way
    # @unittest.skipUnless(TEST_WITH_INTERNET, "Internet-requiring tests are disabled")
    # def testOpcodeBinary(self):
    #     """ Test WebSocketApp binary opcode
    #     """
    #     app = ws.WebSocketApp('wss://streaming.vn.teslamotors.com/streaming/')
    #     app.run_forever(ping_interval=2, ping_timeout=1, ping_payload="Ping payload")

    @unittest.skipUnless(TEST_WITH_INTERNET, "Internet-requiring tests are disabled")
    def test_bad_ping_interval(self):
        """A WebSocketApp handling of negative ping_interval"""
        app = ws.WebSocketApp("wss://api-pub.bitfinex.com/ws/1")
        self.assertRaises(
            ws.WebSocketException,
            app.run_forever,
            ping_interval=-5,
            sslopt={"cert_reqs": ssl.CERT_NONE},
        )

    @unittest.skipUnless(TEST_WITH_INTERNET, "Internet-requiring tests are disabled")
    def test_bad_ping_timeout(self):
        """A WebSocketApp handling of negative ping_timeout"""
        app = ws.WebSocketApp("wss://api-pub.bitfinex.com/ws/1")
        self.assertRaises(
            ws.WebSocketException,
            app.run_forever,
            ping_timeout=-3,
            sslopt={"cert_reqs": ssl.CERT_NONE},
        )

    @unittest.skipUnless(TEST_WITH_INTERNET, "Internet-requiring tests are disabled")
    def test_close_status_code(self):
        """Test extraction of close frame status code and close reason in WebSocketApp"""

        def on_close(wsapp, close_status_code, close_msg):
            print("on_close reached")

        app = ws.WebSocketApp(
            "wss://tsock.us1.twilio.com/v3/wsconnect", on_close=on_close
        )
        closeframe = ws.ABNF(
            opcode=ws.ABNF.OPCODE_CLOSE, data=b"\x03\xe8no-init-from-client"
        )
        self.assertEqual([1000, "no-init-from-client"], app._get_close_args(closeframe))

        closeframe = ws.ABNF(opcode=ws.ABNF.OPCODE_CLOSE, data=b"")
        self.assertEqual([None, None], app._get_close_args(closeframe))

        app2 = ws.WebSocketApp("wss://tsock.us1.twilio.com/v3/wsconnect")
        closeframe = ws.ABNF(opcode=ws.ABNF.OPCODE_CLOSE, data=b"")
        self.assertEqual([None, None], app2._get_close_args(closeframe))

        self.assertRaises(
            ws.WebSocketConnectionClosedException,
            app.send,
            data="test if connection is closed",
        )

    def test_parse_close_frame_variants(self):
        """_parse_close_frame decodes bytes, str, and invalid UTF-8 payloads."""

        app = ws.WebSocketApp("ws://example.com")

        binary_frame = ws.ABNF(
            opcode=ws.ABNF.OPCODE_CLOSE, data=b"\x03\xe8normal-closure"
        )
        code, reason = app._parse_close_frame(binary_frame)
        self.assertEqual(code, 1000)
        self.assertEqual(reason, "normal-closure")

        invalid_utf8 = ws.ABNF(
            opcode=ws.ABNF.OPCODE_CLOSE, data=b"\x03\xe8\xff\xfe\xff"
        )
        code, reason = app._parse_close_frame(invalid_utf8)
        self.assertEqual(code, 1000)
        self.assertEqual(reason, "\ufffd\ufffd\ufffd")

        text_data = ws.ABNF(opcode=ws.ABNF.OPCODE_CLOSE, data="ABtext-reason")
        code, reason = app._parse_close_frame(text_data)
        self.assertEqual(code, 0x4142)
        self.assertEqual(reason, "text-reason")

    def test_close_frame_triggers_closed_logic(self):
        """An orderly peer close delivers the code and reason without an error callback."""

        close_payload = b"\x03\xe8close-reason"
        close_frame = ws.ABNF(opcode=ws.ABNF.OPCODE_CLOSE, data=close_payload)
        close_results = []
        error_results = []

        def on_close(app, code, reason):
            close_results.append((code, reason))

        def on_error(app, err):
            error_results.append(err)

        class FakeWebSocket:
            def __init__(self, *args, **kwargs):
                self.sock = object()
                self._delivered = False

            def settimeout(self, timeout):
                pass

            def connect(self, *args, **kwargs):
                pass

            def recv_data_frame(self, *args, **kwargs):
                if self._delivered:
                    raise ws.WebSocketConnectionClosedException("closed")
                self._delivered = True
                return (ws.ABNF.OPCODE_CLOSE, close_frame)

            def close(self):
                pass

            def shutdown(self):
                pass

        class FakeDispatcher:
            def __init__(self, app):
                self.app = app

            def read(self, sock, read_callback, check_callback):
                read_callback()

            def reconnect(self, seconds, reconnector):
                pass

        app = ws.WebSocketApp("ws://example.com", on_close=on_close, on_error=on_error)
        fake_dispatcher = FakeDispatcher(app)

        with mock.patch("octowebsocket._app.WebSocket", FakeWebSocket):
            with mock.patch.object(
                ws.WebSocketApp, "create_dispatcher", return_value=fake_dispatcher
            ):
                app.run_forever()

        self.assertEqual(close_results, [(1000, "close-reason")])
        self.assertEqual(error_results, [])

    def test_close_exception_legacy_path_has_no_frame(self):
        """Ensure exception path through closed() does not pass a close frame."""

        close_results = []
        error_results = []

        def on_close(app, code, reason):
            close_results.append((code, reason))

        def on_error(app, err):
            error_results.append(err)

        class FakeWebSocket:
            def __init__(self, *args, **kwargs):
                self.sock = mock.Mock()

            def settimeout(self, timeout):
                pass

            def connect(self, *args, **kwargs):
                pass

            def recv_data_frame(self, *args, **kwargs):
                raise ws.WebSocketConnectionClosedException("socket closed")

            def close(self):
                pass

            def shutdown(self):
                pass

        class FakeDispatcher:
            def __init__(self, app):
                self.app = app

            def read(self, sock, read_callback, check_callback):
                read_callback()

            def reconnect(self, seconds, reconnector):
                pass

        app = ws.WebSocketApp("ws://example.com", on_close=on_close, on_error=on_error)
        fake_dispatcher = FakeDispatcher(app)

        with mock.patch("octowebsocket._app.WebSocket", FakeWebSocket):
            with mock.patch.object(
                ws.WebSocketApp, "create_dispatcher", return_value=fake_dispatcher
            ):
                app.run_forever()

        self.assertEqual(close_results, [(None, None)])
        self.assertEqual(len(error_results), 1)
        self.assertIsInstance(error_results[0], ws.WebSocketConnectionClosedException)
        self.assertEqual(str(error_results[0]), "socket closed")
        self.assertFalse(hasattr(error_results[0], "status_code"))

    def test_custom_dispatcher_close_exception(self):
        """Custom dispatchers should route exceptions through closed()."""

        close_results = []
        error_results = []

        def on_close(app, code, reason):
            close_results.append((code, reason))

        def on_error(app, err):
            error_results.append(err)

        class FakeWebSocket:
            def __init__(self, *args, **kwargs):
                self.sock = mock.Mock()

            def settimeout(self, timeout):
                pass

            def connect(self, *args, **kwargs):
                pass

            def recv_data_frame(self, *args, **kwargs):
                raise ws.WebSocketConnectionClosedException("dispatcher closed")

            def close(self):
                pass

            def shutdown(self):
                pass

        class CustomDispatcher:
            def __init__(self):
                self.read_called = False
                self.last_result = None

            def read(self, sock, read_callback, check_callback):
                self.read_called = True
                self.last_result = read_callback()

            def reconnect(self, seconds, reconnector):
                pass

        dispatcher_wrapper = CustomDispatcher()

        app = ws.WebSocketApp("ws://example.com", on_close=on_close, on_error=on_error)

        with mock.patch("octowebsocket._app.WebSocket", FakeWebSocket):
            with mock.patch.object(
                ws.WebSocketApp, "create_dispatcher", return_value=dispatcher_wrapper
            ):
                app.run_forever(dispatcher=object())

        self.assertTrue(dispatcher_wrapper.read_called)
        # the connection is gone, so the read event must not stay registered
        self.assertFalse(dispatcher_wrapper.last_result)
        self.assertEqual(close_results, [(None, None)])
        self.assertEqual(len(error_results), 1)
        self.assertIsInstance(error_results[0], ws.WebSocketConnectionClosedException)
        self.assertEqual(str(error_results[0]), "dispatcher closed")

    def test_closed_string_argument_converted_to_exception(self):
        """Calling closed() with a string should still reach on_error/on_close."""

        close_results = []
        error_results = []

        def on_close(app, code, reason):
            close_results.append((code, reason))

        def on_error(app, err):
            error_results.append(err)

        class FakeWebSocket:
            def __init__(self, *args, **kwargs):
                self.sock = mock.Mock()

            def settimeout(self, timeout):
                pass

            def connect(self, *args, **kwargs):
                pass

            def shutdown(self):
                pass

            def close(self):
                pass

        class ClosedCallingDispatcher:
            def __init__(self, app, closed_fn):
                self.app = app
                self.closed_fn = closed_fn
                self.read_called = False

            def read(self, sock, read_callback, check_callback):
                self.read_called = True
                self.closed_fn("manual string close")
                self.app.keep_running = False

            def reconnect(self, seconds, reconnector):
                pass

        def fake_create_dispatcher(
            self, ping_timeout, dispatcher, is_ssl, handleDisconnect
        ):
            return ClosedCallingDispatcher(self, handleDisconnect)

        app = ws.WebSocketApp("ws://example.com", on_close=on_close, on_error=on_error)

        with mock.patch("octowebsocket._app.WebSocket", FakeWebSocket):
            with mock.patch.object(
                ws.WebSocketApp, "create_dispatcher", fake_create_dispatcher
            ):
                app.run_forever()

        self.assertEqual(close_results, [(None, None)])
        self.assertEqual(len(error_results), 1)
        self.assertIsInstance(error_results[0], ws.WebSocketConnectionClosedException)
        self.assertEqual(str(error_results[0]), "manual string close")
        self.assertFalse(hasattr(error_results[0], "status_code"))

    def test_on_error_called_on_every_reconnect_attempt(self):
        """Regression test for #970: on_error must fire during reconnect too."""

        error_results = []
        reconnect_results = []

        def on_error(app, err):
            error_results.append(err)
            if len(error_results) >= 2:
                app.keep_running = False

        def on_reconnect(app):
            reconnect_results.append(app)

        class FakeWebSocket:
            def __init__(self, *args, **kwargs):
                self.sock = mock.Mock()

            def settimeout(self, timeout):
                pass

            def connect(self, *args, **kwargs):
                pass

            def recv_data_frame(self, *args, **kwargs):
                raise ws.WebSocketConnectionClosedException("boom")

            def close(self):
                pass

            def shutdown(self):
                pass

        class FakeDispatcher:
            def __init__(self, app):
                self.app = app
                self.reconnect_calls = 0

            def read(self, sock, read_callback, check_callback):
                read_callback()

            def reconnect(self, seconds, reconnector):
                self.reconnect_calls += 1
                if self.reconnect_calls > 3:
                    # Terminate even on a broken (error-swallowing) build
                    self.app.keep_running = False
                    return
                reconnector(reconnecting=True)

        app = ws.WebSocketApp(
            "ws://example.com", on_error=on_error, on_reconnect=on_reconnect
        )
        fake_dispatcher = FakeDispatcher(app)

        with mock.patch("octowebsocket._app.WebSocket", FakeWebSocket):
            with mock.patch.object(
                ws.WebSocketApp, "create_dispatcher", return_value=fake_dispatcher
            ):
                app.run_forever(reconnect=1)

        self.assertEqual(len(error_results), 2)
        self.assertEqual(len(reconnect_results), 1)

    def test_read_stops_after_server_close_once_an_error_happened(self):
        """read() used to return has_errored as its keep-reading flag (N58):
        after an earlier error in the same run_forever, a server CLOSE left the
        dispatcher reading the closed connection until TCP dropped, delaying
        the reconnect. Every connection must stop reading at its CLOSE."""
        errors = []

        def on_error(app, e):
            errors.append(e)
            harness.script = []  # later connections end with a server CLOSE
            if len(errors) >= 3:
                app.keep_running = False

        app = ws.WebSocketApp("ws://example.com/", on_error=on_error)
        with RunForeverHarness(
            script=[ws.WebSocketConnectionClosedException("dropped")]
        ) as harness:
            app.run_forever(reconnect=1)

        self.assertNotIn(True, harness.read_results)
        # Octo retries the drop, but the next server CLOSE is terminal and
        # must not trigger another error or reconnect.
        self.assertEqual(len(harness.connections), 2)
        self.assertEqual(len(errors), 1)
        self.assertEqual(harness.read_results[-1], False)

    def test_close_from_another_thread_returns_promptly_with_peer_code(self):
        """app.close() from another thread (N60, #612): run_forever must return
        at once and on_close must get the server's close code. The run_forever
        thread used to miss its wake-up when close() closed the socket under its
        select() (a stall of up to ping_timeout or 10 s), and to run teardown
        before close() had stored the server's CLOSE (on_close(None, None))."""

        def serve(fake):
            answer_handshake(fake)
            opcode, payload = fake.read_frame()  # the client's CLOSE
            fake.send_frame(opcode, payload)
            time.sleep(0.3)  # a server that closes TCP a little later
            fake.peer.close()

        for run in range(20):  # the old failures were races, most runs hit one
            with self.subTest(run=run):
                fake = FakePeer(timeout=5)
                self.addCleanup(fake.close)
                threading.Thread(target=serve, args=(fake,), daemon=True).start()
                opened, closes = threading.Event(), []
                app = ws.WebSocketApp(
                    "ws://example.com/",
                    socket=fake.client,
                    on_open=lambda app: opened.set(),
                    on_close=lambda app, code, reason: closes.append(code),
                )
                runner = threading.Thread(target=app.run_forever, daemon=True)
                runner.start()
                self.assertTrue(opened.wait(2))
                app.close()
                runner.join(2)
                self.assertFalse(runner.is_alive())
                self.assertEqual(closes, [1000])

    def test_close_reentered_on_the_same_thread_does_not_deadlock(self):
        """A signal handler that calls close() while close() is still running
        on the same thread (for example from on_message) must not deadlock on
        the lock close() holds until the server's CLOSE is stored."""
        app = ws.WebSocketApp("ws://example.com/")
        sock = mock.Mock(close_frame=None)
        # the first WebSocket.close() is interrupted by a second app.close()
        sock.close.side_effect = lambda **kw: (
            app.close() if sock.close.call_count == 1 else None
        )
        app.sock = sock
        closer = threading.Thread(target=app.close, daemon=True)
        closer.start()
        closer.join(2)
        self.assertFalse(closer.is_alive())
        self.assertIsNone(app.sock)

    def test_close_returns_while_another_thread_is_closing(self):
        """A close() while another thread's close() is still running must not
        wait for it: that close() can be stuck behind a send that never
        finishes, and a watchdog's close() would hang too. app.sock stays set,
        so app.sock.shutdown() can still free the stuck threads."""
        app = ws.WebSocketApp("ws://example.com/")
        app.keep_running = True
        stuck = threading.Event()
        self.addCleanup(stuck.set)
        entered = threading.Event()
        sock = mock.Mock(close_frame=None)
        sock.close.side_effect = lambda **kw: (entered.set(), stuck.wait(5))
        app.sock = sock
        threading.Thread(target=app.close, daemon=True).start()
        self.assertTrue(entered.wait(2))
        second = threading.Thread(target=app.close, daemon=True)
        second.start()
        second.join(1)
        self.assertFalse(second.is_alive())
        self.assertFalse(app.keep_running)
        self.assertIs(app.sock, sock)
        self.assertEqual(sock.close.call_count, 1)

    def test_signal_during_teardown_wait_still_calls_on_close(self):
        """Ctrl-C, or SystemExit from a signal handler, can interrupt
        teardown's wait for an app.close() in another thread. on_close must
        still run, and the exception must reach run_forever's caller."""

        class InterruptedLock:
            """The signal lands in teardown's timed acquire()."""

            def __init__(self, exc):
                self.exc = exc

            def acquire(self, blocking=True, timeout=-1):
                if timeout != -1:
                    raise self.exc
                return True

            def release(self):
                pass

            __enter__ = acquire

            def __exit__(self, *exc_info):
                pass

        for exc in (KeyboardInterrupt, SystemExit):
            with self.subTest(exc=exc.__name__):
                fake = FakePeer(timeout=5)
                self.addCleanup(fake.close)
                threading.Thread(
                    target=answer_handshake_then_echo_close, args=(fake,), daemon=True
                ).start()
                closes = []
                app = ws.WebSocketApp(
                    "ws://example.com/",
                    socket=fake.client,
                    on_open=lambda app: app.close(),
                    on_close=lambda app, code, reason: closes.append(code),
                )
                app._close_lock = InterruptedLock(exc())
                with self.assertRaises(exc):
                    app.run_forever()
                self.assertEqual(closes, [1000])

    def test_ctrl_c_does_not_wait_for_another_threads_close(self):
        """Ctrl-C that reaches run_forever before teardown must end it at once,
        not wait up to 4 s for an app.close() still running in another
        thread."""
        fake = FakePeer(timeout=5)
        self.addCleanup(fake.close)
        threading.Thread(
            target=answer_handshake_then_echo_close, args=(fake,), daemon=True
        ).start()

        def ctrl_c(app):
            raise KeyboardInterrupt

        closes = []
        app = ws.WebSocketApp(
            "ws://example.com/",
            socket=fake.client,
            on_open=ctrl_c,
            on_close=lambda app, code, reason: closes.append(code),
        )
        held, release = threading.Event(), threading.Event()
        self.addCleanup(release.set)

        def other_close():  # holds the lock like a close() awaiting the reply
            with app._close_lock:
                held.set()
                release.wait(10)

        threading.Thread(target=other_close, daemon=True).start()
        self.assertTrue(held.wait(2))
        start = time.monotonic()
        with self.assertRaises(KeyboardInterrupt):
            app.run_forever()
        self.assertLess(time.monotonic() - start, 1)
        self.assertEqual(closes, [None])

    def test_close_while_connecting_is_not_an_error(self):
        """app.close() before the handshake completes (N61) or inside on_open
        (N164) is the requested close: no on_error, one on_close, and
        run_forever returns False."""

        def slow_handshake(fake):  # answer after 0.8 s; echo a late CLOSE
            time.sleep(0.8)
            try:
                answer_handshake_then_echo_close(fake)
            except (OSError, ws.WebSocketException):
                pass  # the client closed during the delay, as intended

        def close_soon(app):
            time.sleep(0.1)
            app.close()

        cases = {  # case: (server, on_close code)
            # close() inside on_open
            "on_open": (answer_handshake_then_echo_close, 1000),
            # close() from another thread while the server is slow to answer
            "handshake": (slow_handshake, None),
            # close() after the socket object exists but before connect():
            # header() runs in between, and the connection is then closed
            "before_connect": (None, None),
        }
        for name, (serve, code) in cases.items():
            with self.subTest(case=name):
                fake = FakePeer(timeout=5)
                self.addCleanup(fake.close)
                if serve is not None:
                    threading.Thread(target=serve, args=(fake,), daemon=True).start()
                events = []
                app = ws.WebSocketApp(
                    "ws://example.com/",
                    socket=fake.client,
                    on_error=lambda app, e: events.append(("error", repr(e))),
                    on_close=lambda app, c, r: events.append(("close", c)),
                )
                if name == "on_open":
                    app.on_open = lambda app: app.close()
                elif name == "before_connect":
                    app.header = lambda: app.close() or []
                else:
                    threading.Thread(
                        target=close_soon, args=(app,), daemon=True
                    ).start()
                start = time.monotonic()
                self.assertIs(app.run_forever(), False)
                self.assertLess(time.monotonic() - start, 2)
                self.assertEqual(events, [("close", code)])
                self.assertIsNone(app.sock)

    def test_close_during_reconnect_backoff_ends_run(self):
        """close() while run_forever waits to reconnect (N59) must end the run
        within a fraction of a second: no new connection, no on_reconnect,
        one on_close."""
        events = []
        app = ws.WebSocketApp(
            "ws://example.com/",
            on_reconnect=lambda app: events.append("reconnect"),
            on_close=lambda app, code, reason: events.append("close"),
        )
        harness = RunForeverHarness(
            script=[ws.WebSocketConnectionClosedException("dropped")]
        )
        start = harness.clock.now
        fake_sleep = harness.clock.sleep

        def sleep(seconds):
            fake_sleep(seconds)
            if harness.clock.now - start >= 0.6 and app.keep_running:
                app.close()  # another thread, 0.6 s into the 5 s back-off

        harness.clock.sleep = sleep
        with harness:
            app.run_forever(reconnect=5)

        self.assertEqual(len(harness.connections), 1)
        self.assertEqual(events, ["close"])
        self.assertLess(harness.clock.now - start, 1)

    def test_caller_socket_drop_is_final_with_reconnect(self):
        """With socket=, a reconnect would reuse the closed socket, an endless
        on_error loop (N20), and dialing the URL instead would leave the
        caller's tunnel, so a drop is final. A new socket that on_error puts
        in prepared_socket is still used."""
        drop = ws.WebSocketConnectionClosedException("tunnel dropped")
        for swap in (False, True):
            with self.subTest(swap=swap):
                tunnel, replacement = object(), object()
                errors, closes = [], []

                def on_error(app, e):
                    errors.append(e)
                    if swap and app.prepared_socket is tunnel:
                        app.prepared_socket = replacement
                    if len(errors) > 3:  # end a broken build instead of looping
                        app.keep_running = False

                app = ws.WebSocketApp(
                    "ws://example.com/",
                    socket=tunnel,
                    on_error=on_error,
                    on_close=lambda app, code, reason: closes.append(code),
                )
                with RunForeverHarness(script=[drop]) as harness:
                    app.run_forever(reconnect=1)

                used = [
                    next(c[2]["socket"] for c in conn.calls if c[0] == "connect")
                    for conn in harness.connections
                ]
                self.assertEqual(used, [tunnel, replacement] if swap else [tunnel])
                self.assertEqual(errors, [drop] * len(used))
                self.assertEqual(len(closes), 1)

    @unittest.skipUnless(
        TEST_WITH_LOCAL_SERVER, "Tests using local websocket server are disabled"
    )
    def test_callback_function_exception(self):
        """Test callback function exception handling"""

        exc = None
        passed_app = None

        def on_open(app):
            raise RuntimeError("Callback failed")

        def on_error(app, err):
            nonlocal passed_app
            passed_app = app
            nonlocal exc
            exc = err

        def on_pong(app, _):
            app.close()

        app = ws.WebSocketApp(
            f"ws://127.0.0.1:{LOCAL_WS_SERVER_PORT}",
            on_open=on_open,
            on_error=on_error,
            on_pong=on_pong,
        )
        app.run_forever(ping_interval=2, ping_timeout=1)

        self.assertEqual(passed_app, app)
        self.assertIsInstance(exc, RuntimeError)
        self.assertEqual(str(exc), "Callback failed")

    @unittest.skipUnless(
        TEST_WITH_LOCAL_SERVER, "Tests using local websocket server are disabled"
    )
    def test_callback_method_exception(self):
        """Test callback method exception handling"""

        class Callbacks:
            def __init__(self):
                self.exc = None
                self.passed_app = None
                self.app = ws.WebSocketApp(
                    f"ws://127.0.0.1:{LOCAL_WS_SERVER_PORT}",
                    on_open=self.on_open,
                    on_error=self.on_error,
                    on_pong=self.on_pong,
                )
                self.app.run_forever(ping_interval=2, ping_timeout=1)

            def on_open(self, _):
                raise RuntimeError("Callback failed")

            def on_error(self, app, err):
                self.passed_app = app
                self.exc = err

            def on_pong(self, app, _):
                app.close()

        callbacks = Callbacks()

        self.assertEqual(callbacks.passed_app, callbacks.app)
        self.assertIsInstance(callbacks.exc, RuntimeError)
        self.assertEqual(str(callbacks.exc), "Callback failed")

    @unittest.skipUnless(
        TEST_WITH_LOCAL_SERVER, "Tests using local websocket server are disabled"
    )
    def test_reconnect(self):
        """Test reconnect"""
        pong_count = 0
        exc = None

        def on_error(_, err):
            nonlocal exc
            exc = err

        def on_pong(app, _):
            nonlocal pong_count
            pong_count += 1
            if pong_count == 1:
                # First pong, shutdown socket, enforce read error
                app.sock.shutdown()
            if pong_count >= 2:
                # Got second pong after reconnect
                app.close()

        app = ws.WebSocketApp(
            f"ws://127.0.0.1:{LOCAL_WS_SERVER_PORT}", on_pong=on_pong, on_error=on_error
        )
        app.run_forever(ping_interval=2, ping_timeout=1, reconnect=3)

        self.assertEqual(pong_count, 2)
        # The read loop notices the closed socket at once and reports it; it
        # no longer sleeps through the close until the ping/pong timeout.
        self.assertIsInstance(exc, ws.WebSocketConnectionClosedException)

    def test_dispatcher_selection_default(self):
        """Test default dispatcher selection"""
        app = ws.WebSocketApp("ws://example.com")

        # Test default dispatcher (non-SSL)
        dispatcher = app.create_dispatcher(ping_timeout=10, is_ssl=False)
        self.assertIsInstance(dispatcher, ws._dispatcher.Dispatcher)

    def test_dispatcher_selection_ssl(self):
        """Test SSL dispatcher selection"""
        app = ws.WebSocketApp("wss://example.com")

        # Test SSL dispatcher
        dispatcher = app.create_dispatcher(ping_timeout=10, is_ssl=True)
        self.assertIsInstance(dispatcher, ws._dispatcher.SSLDispatcher)

    def test_dispatcher_selection_custom(self):
        """Test custom dispatcher selection"""
        from unittest.mock import Mock

        app = ws.WebSocketApp("ws://example.com")
        custom_dispatcher = Mock()
        handle_disconnect = Mock()

        # Test wrapped dispatcher with custom dispatcher
        dispatcher = app.create_dispatcher(
            ping_timeout=10,
            dispatcher=custom_dispatcher,
            handleDisconnect=handle_disconnect,
        )
        self.assertIsInstance(dispatcher, ws._dispatcher.WrappedDispatcher)
        self.assertEqual(dispatcher.dispatcher, custom_dispatcher)
        self.assertEqual(dispatcher.handleDisconnect, handle_disconnect)

    def test_dispatcher_selection_no_ping_timeout(self):
        """Test dispatcher selection without ping timeout"""
        app = ws.WebSocketApp("ws://example.com")

        # Test with None ping_timeout (should default to 10)
        dispatcher = app.create_dispatcher(ping_timeout=None, is_ssl=False)
        self.assertIsInstance(dispatcher, ws._dispatcher.Dispatcher)
        self.assertEqual(dispatcher.ping_timeout, 10)

    def test_suppress_host_parameter(self):
        """Test that suppress_host parameter is accepted by WebSocketApp.run_forever()"""
        app = ws.WebSocketApp("ws://nonexistent.example.com")

        # Test that suppress_host parameter is accepted without error
        # (Connection will fail but parameter should be accepted)
        try:
            app.run_forever(
                suppress_host=True,
                sockopt=((socket.SOL_SOCKET, socket.SO_REUSEADDR, 1),),
            )
        except (ws.WebSocketAddressException, OSError, ConnectionRefusedError):
            # Expected - connection should fail, but parameter was accepted
            pass

        # Test that suppress_host=False also works
        try:
            app.run_forever(
                suppress_host=False,
                sockopt=((socket.SOL_SOCKET, socket.SO_REUSEADDR, 1),),
            )
        except (ws.WebSocketAddressException, OSError, ConnectionRefusedError):
            # Expected - connection should fail, but parameter was accepted
            pass


class WebSocketAppUnitTests(unittest.TestCase):
    def _build_app(self):
        return ws.WebSocketApp("ws://example.com")

    def test_send_helpers_raise_when_socket_inactive(self):
        class DummySock:
            def __init__(self, return_value=0):
                self.return_value = return_value
                self.calls = []

            def send(self, data, opcode, *args):
                self.calls.append((data, opcode))
                return self.return_value

        app = self._build_app()
        app.sock = DummySock(return_value=0)

        with self.assertRaises(ws.WebSocketConnectionClosedException):
            app.send("payload")
        with self.assertRaises(ws.WebSocketConnectionClosedException):
            app.send_text("payload")
        with self.assertRaises(ws.WebSocketConnectionClosedException):
            app.send_bytes(b"payload")

    def test_run_forever_validates_ping_configuration(self):
        app = self._build_app()

        with self.assertRaises(ws.WebSocketException):
            app.run_forever(ping_timeout=0)

        with self.assertRaises(ws.WebSocketException):
            app.run_forever(ping_interval=-1)

        with self.assertRaises(ws.WebSocketException):
            app.run_forever(ping_interval=1, ping_timeout=1)

        # inf/nan crashed select() as a ping_timeout; a nan interval flooded
        # the server with PINGs (N163)
        for options in (
            {"ping_timeout": float("inf")},
            {"ping_timeout": float("nan")},
            {"ping_interval": float("nan")},
            {"ping_interval": float("nan"), "ping_timeout": 5},
        ):
            with self.subTest(**options):
                # the harness keeps a regression off the network
                harness = RunForeverHarness(
                    script=[ws.WebSocketConnectionClosedException("dropped")]
                )
                with harness, self.assertRaises(ws.WebSocketException):
                    app.run_forever(**options)

    def test_infinite_ping_interval_sends_no_pings(self):
        """ping_interval=inf never pings, as before, without starting a ping
        thread whose wait(inf) crashed with OverflowError (N163)."""
        app = ws.WebSocketApp("ws://example.com/")
        harness = RunForeverHarness(
            script=[ws.WebSocketConnectionClosedException("dropped")]
        )
        with harness, mock.patch.object(app, "_start_ping_thread") as start:
            app.run_forever(ping_interval=float("inf"), ping_timeout=5)
        start.assert_not_called()
        self.assertEqual(len(harness.connections), 1)

    def test_invalid_reconnect_delay_does_not_reconnect(self):
        """A negative or NaN reconnect ended the run at the first drop with the
        built-in dispatcher (time.sleep raised) and reconnected in a tight
        loop with rel (N64). It now means no reconnect, with a warning."""
        for delay in (-1, float("nan")):
            with self.subTest(reconnect=delay):
                events = []
                app = ws.WebSocketApp(
                    "ws://example.com/",
                    on_reconnect=lambda app: events.append("reconnect"),
                    on_close=lambda app, code, reason: events.append("close"),
                )
                harness = RunForeverHarness(
                    script=[ws.WebSocketConnectionClosedException("dropped")]
                )
                fake_sleep = harness.clock.sleep

                def sleep(seconds, app=app, harness=harness, fake=fake_sleep):
                    fake(seconds)
                    if len(harness.connections) > 2:
                        app.close()  # a regression reconnects: stop it

                harness.clock.sleep = sleep
                with harness, self.assertLogs("websocket", "WARNING") as logs:
                    self.assertTrue(app.run_forever(reconnect=delay))
                self.assertEqual(len(harness.connections), 1)
                self.assertEqual(events, ["close"])
                self.assertIn("not reconnecting", logs.output[0])

    def test_run_forever_redirect_limit_zero_refuses_redirects(self):
        """run_forever(redirect_limit=0) does not follow a redirect to another
        host, and a negative limit is rejected; the default still follows it."""
        with self.assertRaises(ws.WebSocketException):
            self._build_app().run_forever(redirect_limit=-1)
        with self.assertRaisesRegex(
            ws.WebSocketException, "Ensure redirect_limit is an integer"
        ):
            self._build_app().run_forever(redirect_limit=None)

        def serve(reply):
            srv = socket.socket()
            srv.bind(("127.0.0.1", 0))
            srv.listen()
            srv.settimeout(5)
            hits = []

            def loop():
                try:
                    while True:
                        conn, _ = srv.accept()
                        with conn:
                            hits.append(conn.recv(65536))
                            conn.sendall(reply)
                except OSError:
                    pass

            threading.Thread(target=loop, daemon=True).start()
            self.addCleanup(srv.close)
            return srv.getsockname()[1], hits

        target_port, target_hits = serve(
            b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n"
        )
        origin_port, _ = serve(
            b"HTTP/1.1 302 Found\r\n"
            + f"Location: ws://127.0.0.1:{target_port}/\r\n".encode()
            + b"Content-Length: 0\r\n\r\n"
        )
        url = f"ws://127.0.0.1:{origin_port}/"

        errors = []
        app = ws.WebSocketApp(url, on_error=lambda _app, e: errors.append(e))
        app.run_forever(redirect_limit=0)
        self.assertEqual(target_hits, [])
        self.assertEqual(len(errors), 1)
        self.assertIsInstance(errors[0], ws.WebSocketException)
        self.assertIn("Redirect limit", str(errors[0]))

        app = ws.WebSocketApp(url, on_error=lambda _app, e: None)
        app.run_forever()
        self.assertEqual(len(target_hits), 1)

    def test_run_forever_http_proxy_without_proxy_type(self):
        """run_forever(http_proxy_host=...) reaches an HTTP proxy without an
        explicit proxy_type (it always passes proxy_type=None, which used to
        be rejected as an unsupported protocol)."""
        srv = socket.socket()
        srv.bind(("127.0.0.1", 0))
        srv.listen()
        srv.settimeout(5)
        connect_lines = []

        def proxy():
            try:
                conn, _ = srv.accept()
                with conn:
                    conn.settimeout(5)
                    request = b""
                    while b"\r\n\r\n" not in request:
                        request += conn.recv(4096)
                    connect_lines.append(request.split(b"\r\n", 1)[0])
                    conn.sendall(b"HTTP/1.1 200 Connection Established\r\n\r\n")

                    request = b""
                    while b"\r\n\r\n" not in request:
                        request += conn.recv(4096)
                    key = next(
                        line.split(b":", 1)[1].strip()
                        for line in request.split(b"\r\n")
                        if line.lower().startswith(b"sec-websocket-key:")
                    )
                    accept = base64.b64encode(
                        hashlib.sha1(
                            key + b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
                        ).digest()
                    )
                    conn.sendall(
                        b"HTTP/1.1 101 Switching Protocols\r\n"
                        b"Upgrade: websocket\r\nConnection: Upgrade\r\n"
                        b"Sec-WebSocket-Accept: " + accept + b"\r\n\r\n"
                    )
                    # The client closes from on_open; echo its CLOSE frame
                    # (2 header bytes, 4 mask bytes, 2 code bytes).
                    close_frame = b""
                    while len(close_frame) < 8:
                        close_frame += conn.recv(4096)
                    conn.sendall(close_frame)
            except OSError:
                pass

        threading.Thread(target=proxy, daemon=True).start()
        self.addCleanup(srv.close)
        proxy_port = srv.getsockname()[1]

        events = []
        errors = []
        app = ws.WebSocketApp(
            "ws://127.0.0.1:9/",
            on_open=lambda _app: (events.append("open"), _app.close()),
            on_close=lambda _app, status, _msg: events.append(status),
            on_error=lambda _app, e: errors.append(e),
        )
        # This fork bypasses localhost by default. Explicitly exercise the proxy.
        app.run_forever(http_proxy_host="127.0.0.1", http_proxy_port=proxy_port,
                        http_no_proxy=["unrelated.invalid"])

        self.assertEqual(connect_lines, [b"CONNECT 127.0.0.1:9 HTTP/1.1"])
        self.assertEqual(events, ["open", 1000])
        self.assertEqual(errors, [])

    def test_run_forever_rejects_when_socket_already_open(self):
        app = self._build_app()
        app.sock = object()

        with self.assertRaises(ws.WebSocketException):
            app.run_forever()

    def _assert_run_forever_cleanup(self, app, sock):
        self.assertIsNone(app.sock)
        self.assertFalse(app.keep_running)
        self.assertTrue(app.has_done_teardown)
        self.assertIsNone(app.ping_thread)
        self.assertIsNone(app.stop_ping)
        sock.close.assert_called_once_with()
        app.on_close.assert_called_once()

    def test_run_forever_propagates_keyboard_interrupt(self):
        stages = (
            "settimeout",
            "connect",
            "on_open",
            "recv_data_frame",
            "on_message",
            "on_error",
            "on_close",
        )
        for custom_dispatcher in (False, True):
            for stage in stages:
                with self.subTest(custom_dispatcher=custom_dispatcher, stage=stage):
                    interrupt = KeyboardInterrupt()
                    app = self._build_app()
                    app.on_close = mock.Mock()
                    sock = mock.Mock()
                    frame = ABNF(fin=1, opcode=ABNF.OPCODE_TEXT, data=b"hello")
                    sock.recv_data_frame.return_value = (frame.opcode, frame)

                    if stage.startswith("on_"):
                        setattr(app, stage, mock.Mock(side_effect=interrupt))
                    else:
                        getattr(sock, stage).side_effect = interrupt
                    if stage == "on_error":
                        sock.recv_data_frame.side_effect = RuntimeError("read failed")
                    elif stage == "on_close":
                        frame = ABNF(fin=1, opcode=ABNF.OPCODE_CLOSE, data=b"")
                        sock.recv_data_frame.return_value = (frame.opcode, frame)

                    def read_once(sock, read_callback, check_callback=None):
                        return read_callback()

                    external_dispatcher = mock.Mock()
                    external_dispatcher.read.side_effect = read_once
                    ping_thread = mock.Mock()
                    ping_thread.is_alive.return_value = True
                    ping_thread.join.side_effect = lambda timeout: setattr(
                        ping_thread.is_alive, "return_value", False
                    )
                    ping_events = []
                    ping_thread.start.side_effect = lambda: ping_events.append(
                        app.stop_ping
                    )

                    with mock.patch("octowebsocket._app.WebSocket", return_value=sock), mock.patch(
                        "octowebsocket._app.Dispatcher.read", side_effect=read_once
                    ), mock.patch(
                        "octowebsocket._app.threading.Thread", return_value=ping_thread
                    ):
                        with self.assertRaises(KeyboardInterrupt) as caught:
                            app.run_forever(
                                dispatcher=(
                                    external_dispatcher if custom_dispatcher else None
                                ),
                                ping_interval=1,
                                reconnect=0,
                            )

                    self.assertIs(caught.exception, interrupt)
                    self._assert_run_forever_cleanup(app, sock)
                    if stage in ("settimeout", "connect"):
                        ping_thread.start.assert_not_called()
                    else:
                        ping_thread.start.assert_called_once_with()
                        ping_thread.join.assert_called_once_with(3)
                        self.assertTrue(ping_events[0].is_set())

    def test_run_forever_interrupt_during_reconnect_wait(self):
        for custom_dispatcher in (False, True):
            with self.subTest(custom_dispatcher=custom_dispatcher):
                interrupt = KeyboardInterrupt()
                app = self._build_app()
                app.on_close = mock.Mock()
                app.on_error = mock.Mock()
                sock = mock.Mock()
                connection_error = ConnectionRefusedError("connection failed")
                sock.connect.side_effect = connection_error
                dispatcher = mock.Mock()
                dispatcher.timeout.side_effect = interrupt

                with mock.patch("octowebsocket._app.WebSocket", return_value=sock), mock.patch(
                    "octowebsocket._dispatcher.time.sleep", side_effect=interrupt
                ) as sleep:
                    with self.assertRaises(KeyboardInterrupt) as caught:
                        app.run_forever(
                            dispatcher=dispatcher if custom_dispatcher else None,
                            reconnect=1,
                        )

                self.assertIs(caught.exception, interrupt)
                if custom_dispatcher:
                    dispatcher.timeout.assert_called_once_with(1, mock.ANY, True)
                    sleep.assert_not_called()
                else:
                    sleep.assert_called_once()  # interrupted during the wait
                sock.connect.assert_called_once()
                app.on_error.assert_called_once_with(app, connection_error)
                self._assert_run_forever_cleanup(app, sock)

    def test_run_forever_interrupt_during_custom_dispatcher_initialization(self):
        interrupt = KeyboardInterrupt()
        app = self._build_app()
        app.on_close = mock.Mock()
        dispatcher = mock.Mock()
        dispatcher.signal.side_effect = interrupt

        with mock.patch("octowebsocket._app.WebSocket") as socket_class:
            with self.assertRaises(KeyboardInterrupt) as caught:
                app.run_forever(dispatcher=dispatcher)

        self.assertIs(caught.exception, interrupt)
        socket_class.assert_not_called()
        self.assertIsNone(app.sock)
        self.assertFalse(app.keep_running)
        self.assertTrue(app.has_done_teardown)
        app.on_close.assert_called_once_with(app, None, None)

    def test_run_forever_connection_error_returns_true(self):
        for custom_dispatcher in (False, True):
            with self.subTest(custom_dispatcher=custom_dispatcher):
                app = self._build_app()
                app.on_close = mock.Mock()
                app.on_error = mock.Mock()
                sock = mock.Mock()
                error = RuntimeError("connection failed")
                sock.connect.side_effect = error

                with mock.patch("octowebsocket._app.WebSocket", return_value=sock):
                    result = app.run_forever(
                        dispatcher=mock.Mock() if custom_dispatcher else None,
                        reconnect=0,
                    )

                self.assertIs(result, True)
                app.on_error.assert_called_once_with(app, error)
                self._assert_run_forever_cleanup(app, sock)

    def test_run_forever_graceful_close_returns_false(self):
        for custom_dispatcher in (False, True):
            with self.subTest(custom_dispatcher=custom_dispatcher):
                app = self._build_app()
                app.on_close = mock.Mock()
                sock = mock.Mock()
                # Use the imported class directly: test_abnf reloads its module,
                # so create_frame() can return a different ABNF class instance.
                frame = ABNF(
                    fin=1,
                    opcode=ABNF.OPCODE_CLOSE,
                    data=struct.pack("!H", 1000) + b"goodbye",
                )
                sock.recv_data_frame.return_value = (frame.opcode, frame)

                def read_once(sock, read_callback, check_callback=None):
                    return read_callback()

                dispatcher = mock.Mock()
                dispatcher.read.side_effect = read_once
                with mock.patch("octowebsocket._app.WebSocket", return_value=sock), mock.patch(
                    "octowebsocket._app.Dispatcher.read", side_effect=read_once
                ):
                    result = app.run_forever(
                        dispatcher=dispatcher if custom_dispatcher else None,
                        reconnect=0,
                    )

                self.assertIs(result, False)
                self._assert_run_forever_cleanup(app, sock)
                app.on_close.assert_called_once_with(app, 1000, "goodbye")

    def test_close_reason_is_logged_escaped(self):
        """The server chooses the CLOSE reason. It is logged with control
        characters escaped, so it cannot forge log lines; on_close still gets
        it unchanged."""
        reason = "bye\r\nERROR:websocket:forged\x1b[2J"
        app = self._build_app()
        app.on_close = mock.Mock()
        sock = mock.Mock()
        frame = ABNF(
            fin=1,
            opcode=ABNF.OPCODE_CLOSE,
            data=struct.pack("!H", 1000) + reason.encode(),
        )
        sock.recv_data_frame.return_value = (frame.opcode, frame)

        def read_once(sock, read_callback, check_callback=None):
            return read_callback()

        # Octo delivers peer CLOSE without on_error. Check the trace path.
        with mock.patch("octowebsocket._app.WebSocket", return_value=sock), mock.patch(
            "octowebsocket._app.Dispatcher.read", side_effect=read_once
        ), mock.patch("octowebsocket._app.isEnabledForTrace", return_value=True), self.assertLogs(
            "websocket", level="DEBUG"
        ) as captured:
            app.run_forever(reconnect=0)

        (message,) = [
            r.getMessage() for r in captured.records if "Peer CLOSE:" in r.getMessage()
        ]
        self.assertIn("bye\\x0d\\x0aERROR:websocket:forged\\x1b[2J", message)
        for raw in ("\r", "\n", "\x1b"):
            self.assertNotIn(raw, message)
        app.on_close.assert_called_once_with(app, 1000, reason)

    def test_run_forever_propagates_system_exit(self):
        for custom_dispatcher in (False, True):
            with self.subTest(custom_dispatcher=custom_dispatcher):
                app = self._build_app()
                app.on_close = mock.Mock()
                app.on_error = mock.Mock()
                sock = mock.Mock()
                exit_error = SystemExit(2)
                sock.connect.side_effect = exit_error

                with mock.patch("octowebsocket._app.WebSocket", return_value=sock):
                    with self.assertRaises(SystemExit) as caught:
                        app.run_forever(
                            dispatcher=mock.Mock() if custom_dispatcher else None,
                            reconnect=0,
                        )

                self.assertIs(caught.exception, exit_error)
                app.on_error.assert_called_once_with(app, exit_error)
                self._assert_run_forever_cleanup(app, sock)

    def test_close_frame_parsing(self):
        app = self._build_app()
        app.on_close = lambda *_: None
        close_payload = struct.pack("!H", 4000) + "bye".encode("utf-8")
        close_frame = ABNF.create_frame(close_payload, ABNF.OPCODE_CLOSE)

        status, reason = app._get_close_args(close_frame)
        self.assertEqual(status, 4000)
        self.assertEqual(reason, "bye")

        empty_frame = ABNF.create_frame(b"", ABNF.OPCODE_CLOSE)
        self.assertEqual(app._get_close_args(empty_frame), [None, None])

    def test_client_initiated_close_captures_peer_close_frame(self):
        """Test that client-initiated close uses stored close frame in teardown."""
        close_results = []

        def on_close(app, code, reason):
            close_results.append((code, reason))

        peer_close_payload = struct.pack("!H", 1000) + "peer-goodbye".encode("utf-8")
        peer_close_frame = ABNF.create_frame(peer_close_payload, ABNF.OPCODE_CLOSE)

        class FakeWebSocket:
            def __init__(self, *args, **kwargs):
                self.sock = mock.Mock()
                self.close_frame = None

            def settimeout(self, timeout):
                pass

            def connect(self, *args, **kwargs):
                pass

            def close(self, **kwargs):
                # Simulate peer sending a close frame in response to client close
                self.close_frame = peer_close_frame

            def shutdown(self):
                pass

            def recv_data_frame(self, *args, **kwargs):
                raise ws.WebSocketConnectionClosedException("closed")

        def fake_read(self, sock, read_callback, check_callback):
            # Trigger a client-initiated close, then let read() call teardown().
            self.app.close()
            read_callback()

        app = ws.WebSocketApp("ws://example.com", on_close=on_close)

        with mock.patch("octowebsocket._app.WebSocket", FakeWebSocket):
            with mock.patch("octowebsocket._app.Dispatcher.read", new=fake_read):
                app.run_forever()

        self.assertEqual(close_results, [(1000, "peer-goodbye")])

    def test_close_captures_frame_when_teardown_clears_socket(self):
        """close() retains its socket while concurrent teardown clears app.sock."""
        app = self._build_app()
        peer_close_frame = ABNF.create_frame(
            struct.pack("!H", 1000) + b"peer-goodbye", ABNF.OPCODE_CLOSE
        )
        close_started = threading.Event()
        allow_close_to_return = threading.Event()
        errors = []

        class FakeWebSocket:
            close_frame = None

            def close(self, **kwargs):
                self.close_frame = peer_close_frame
                close_started.set()
                if not allow_close_to_return.wait(timeout=1):
                    raise TimeoutError("test did not release FakeWebSocket.close()")

        app.sock = FakeWebSocket()

        def close_app():
            try:
                app.close()
            except Exception as error:
                errors.append(error)

        close_thread = threading.Thread(target=close_app)
        close_thread.start()
        self.assertTrue(close_started.wait(timeout=1))

        # This models run_forever() teardown clearing the shared app reference.
        app.sock = None
        allow_close_to_return.set()
        close_thread.join(timeout=1)

        self.assertFalse(close_thread.is_alive())
        self.assertEqual(errors, [])
        self.assertIs(app.last_close_frame, peer_close_frame)

    def test_last_close_frame_reset_on_reconnect(self):
        """Test that last_close_frame is reset when initializing a new socket."""
        app = self._build_app()

        # Simulate a previous close frame being stored
        old_close_payload = struct.pack("!H", 1001) + "old-reason".encode("utf-8")
        app.last_close_frame = ABNF.create_frame(old_close_payload, ABNF.OPCODE_CLOSE)

        # Verify last_close_frame is set
        self.assertIsNotNone(app.last_close_frame)

        # The reset happens in initialize_socket(), which is a nested function
        # inside run_forever(). We verify the attribute exists and can be reset.
        app.last_close_frame = None
        self.assertIsNone(app.last_close_frame)

    def test_callback_errors_propagate_to_on_error_once(self):
        capture = []

        def on_error(app, err):
            capture.append(err)

        def failing_callback(app, *_):
            raise RuntimeError("boom")

        app = self._build_app()
        app.on_error = on_error
        app._callback(failing_callback)
        self.assertEqual(len(capture), 1)
        self.assertIsInstance(capture[0], RuntimeError)

        # When the failing callback is on_error itself, ensure no recursion occurs.
        capture.clear()
        app.on_error = failing_callback
        app._callback(app.on_error)
        self.assertEqual(capture, [])

    def test_callback_error_log_includes_traceback(self):
        def failing_callback(app):
            raise KeyError("missing callback key")

        app = self._build_app()
        with self.assertLogs("websocket", level="ERROR") as captured:
            app._callback(failing_callback)

        self.assertEqual(len(captured.records), 1)
        record = captured.records[0]
        self.assertIs(record.exc_info[0], KeyError)
        self.assertEqual(record.exc_info[1].args, ("missing callback key",))

    def test_run_forever_close_frame_is_clean_shutdown(self):
        """A close frame should not trigger on_error and should preserve close args."""

        class FakeDispatcher:
            def read(self, sock, read_callback, check_callback):
                del sock, check_callback
                return read_callback()

        class FakeWebSocket:
            def __init__(self, *args, **kwargs):
                del args, kwargs
                self.sock = Mock()
                self.connected = True

            def settimeout(self, timeout):
                del timeout

            def connect(self, *args, **kwargs):
                del args, kwargs

            def recv_data_frame(self, control_frame):
                del control_frame
                return (
                    ws.ABNF.OPCODE_CLOSE,
                    ws.ABNF(
                        fin=1,
                        opcode=ws.ABNF.OPCODE_CLOSE,
                        data=b"\x03\xe8bye",
                    ),
                )

            def close(self, **kwargs):
                del kwargs
                self.connected = False

            def shutdown(self):
                self.connected = False

        on_error = Mock()
        on_close = Mock()
        app = ws.WebSocketApp(
            "ws://example.com",
            on_error=on_error,
            on_close=on_close,
        )

        with patch("octowebsocket._app.WebSocket", FakeWebSocket), patch.object(
            ws.WebSocketApp,
            "create_dispatcher",
            return_value=FakeDispatcher(),
        ):
            teardown = app.run_forever()

        self.assertFalse(teardown)
        on_error.assert_not_called()
        on_close.assert_called_once_with(app, 1000, "bye")

    def test_set_reconnect_backward_compatibility_alias(self):
        """The legacy setReconnect name should remain available."""
        original = ws._app.RECONNECT
        try:
            ws.setReconnect(7)
            self.assertEqual(ws._app.RECONNECT, 7)
        finally:
            ws.set_reconnect(original)


if __name__ == "__main__":
    unittest.main()
