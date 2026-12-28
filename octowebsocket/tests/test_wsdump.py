import unittest
from unittest import mock

import octowebsocket
from octowebsocket import _wsdump

"""
test_wsdump.py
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

# OSC title, clear screen, OSC 52 clipboard query: what a hostile server sends
EVIL = "\x1b]0;pwned\x07\x1b[2J\x1b]52;c;?\x07"


class WsdumpEscapingTest(unittest.TestCase):
    def test_escape_control_chars_keeps_newlines(self):
        self.assertEqual(
            _wsdump.escape_control_chars(f"a{EVIL}\tb\nc\r\x9b"),
            "a\\x1b]0;pwned\\x07\\x1b[2J\\x1b]52;c;?\\x07\tb\nc\\x0d\\x9b",
        )

    def test_reader_escapes_text_and_binary_from_recv_into(self):
        # Run the reader inline so an exception in the worker fails this test.
        peer = mock.Mock()
        peer.recv_frame.side_effect = [
            octowebsocket.ABNF(opcode=1, data=bytearray(b"hello\x1b")),
            octowebsocket.ABNF(opcode=2, data=bytearray(b"\x00\xff")),
            octowebsocket.ABNF(opcode=8, data=bytearray()),
        ]
        console = mock.Mock()
        console.read.side_effect = KeyboardInterrupt

        def inline(target):
            return mock.Mock(start=target)

        with mock.patch("sys.argv", ["wsdump", "--raw", "ws://unused.invalid/"]), mock.patch(
            "octowebsocket.create_connection", return_value=peer
        ), mock.patch.object(_wsdump, "NonInteractive", return_value=console), mock.patch(
            "threading.Thread", side_effect=inline
        ):
            _wsdump.main()
        self.assertEqual(console.write.call_args_list, [
            mock.call(r"hello\x1b"), mock.call(repr(b"\x00\xff")), mock.call(""),
        ])
        peer.send_close.assert_called_once()

    def test_console_script_escapes_server_text_in_errors(self):
        """The installed wsdump command calls main() directly (N165): an error
        still ends with a traceback and exit status 1, but the server's text
        in it is escaped."""
        error = octowebsocket.WebSocketException(f"Handshake status 500 Oops{EVIL}")
        with mock.patch("sys.argv", ["wsdump", "ws://example.com/"]), mock.patch(
            "octowebsocket.create_connection", side_effect=error
        ), self.assertRaises(SystemExit) as cm:
            _wsdump.main()
        message = cm.exception.code
        assert isinstance(message, str), message  # printed to stderr, exit status 1
        self.assertIn("Traceback (most recent call last)", message)
        self.assertIn("Oops\\x1b]0;pwned\\x07\\x1b[2J", message)
        self.assertNotIn("\x1b", message)


if __name__ == "__main__":
    unittest.main()
