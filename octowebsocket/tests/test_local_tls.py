"""Exercise the TLS dispatcher and frame reader over local sockets."""

from pathlib import Path
import shutil
import ssl
import subprocess
import tempfile
import unittest

from octowebsocket import ABNF, WebSocketApp, WebSocketConnectionClosedException
from octowebsocket._abnf import frame_buffer
from octowebsocket.tests._concurrency import finish, isolated, upgrade, worker
from octowebsocket.tests._fakes import FakePeer


def tls_contexts():
    # Keep the test key out of the source tree. Only the temporary certificate
    # is trusted by this client and the hostname is checked by the SSL layer.
    with tempfile.TemporaryDirectory() as tmp:
        cert = str(Path(tmp) / "cert.pem")
        key = str(Path(tmp) / "key.pem")
        config = Path(tmp) / "test.cnf"
        config.write_text(
            "[req]\nprompt = no\ndistinguished_name = dn\nx509_extensions = server\n"
            "[dn]\nCN = localhost\n[server]\nsubjectAltName = DNS:localhost\n",
            encoding="ascii",
        )
        subprocess.run(
            [
                "openssl",
                "req",
                "-new",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-days",
                "1",
                "-config",
                str(config),
                "-keyout",
                key,
                "-out",
                cert,
            ],
            check=True,
            timeout=10,
        )
        server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        server.load_cert_chain(cert, key)
        client = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        client.load_verify_locations(cafile=cert)
        return server, client


@unittest.skipUnless(shutil.which("openssl"), "Local TLS tests require the openssl CLI")
class LocalTLSTests(unittest.TestCase):
    @isolated(timeout=30)
    def test_tls_exchange_and_interrupted_payload(self):
        server, client = tls_contexts()
        for interrupted in (False, True):
            with self.subTest(interrupted=interrupted):
                self.exchange(server, client, interrupted)

    def exchange(self, server, client, interrupted):
        peer = FakePeer(timeout=5)
        messages = []
        errors = []
        closed = []
        payload = bytes(range(256)) * 512
        app = WebSocketApp(
            "wss://localhost/",
            socket=peer.client,
            on_open=lambda ws: ws.send(
                bytearray(14) + payload, ABNF.OPCODE_BINARY, False, 14, len(payload)
            ),
            on_message=lambda _, msg: messages.append(msg),
            on_error=lambda _, error: errors.append(type(error)),
            on_close=lambda _, code, reason: closed.append((code, reason)),
        )
        try:
            runner = worker(app.run_forever, sslopt={"context": client})
            peer.peer = server.wrap_socket(peer.peer, server_side=True)
            reader = frame_buffer(peer.peer.recv_into, skip_utf8_validation=True)
            upgrade(peer)
            frame = reader.recv_frame()
            self.assertEqual(frame.opcode, ABNF.OPCODE_BINARY)
            self.assertEqual(frame.data, payload)
            if interrupted:
                peer.send_raw(b"\x82\x08ab")
                peer.peer.close()
                finish(runner, timeout=6)
                self.assertEqual(len(errors), 1)
                self.assertTrue(
                    issubclass(
                        errors[0], (WebSocketConnectionClosedException, OSError)
                    ),
                    errors,
                )
                self.assertEqual(messages, [])
                self.assertEqual(closed, [(None, None)])
            else:
                # Two frames in one TLS record also exercise SSL pending().
                peer.send_raw(b"\x81\x02ok\x89\x01x")
                pong = reader.recv_frame()
                self.assertEqual((pong.opcode, pong.data), (ABNF.OPCODE_PONG, b"x"))
                peer.send_frame(ABNF.OPCODE_CLOSE, b"\x03\xe8bye")
                self.assertEqual(reader.recv_frame().opcode, ABNF.OPCODE_CLOSE)
                finish(runner, timeout=6)
                self.assertEqual(errors, [])
                self.assertEqual(messages, ["ok"])
                self.assertEqual(closed, [(1000, "bye")])
            self.assertIsNone(app.sock)
        finally:
            peer.close()
