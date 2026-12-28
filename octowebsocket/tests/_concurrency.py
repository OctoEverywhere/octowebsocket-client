"""Local WebSocket peers and hard deadlines for tests that can deadlock."""

import base64
import faulthandler
import functools
import hashlib
from pathlib import Path
import subprocess
import sys
import threading
import traceback
import unittest


_in_child = False


def isolated(timeout=10):
    """Run a unittest method in a subprocess, dumping all stacks on timeout."""
    def decorate(method):
        @functools.wraps(method)
        def run(self):
            if _in_child:
                return method(self)

            # pytest and unittest discovery may use different module names.
            module = Path(method.__code__.co_filename).stem
            test = f"octowebsocket.tests.{module}.{type(self).__name__}.{method.__name__}"
            # The embeddable Python 3.7 runtime may ignore PYTHONPATH.
            command = [
                sys.executable, "-B", "-c",
                "import sys; sys.path.insert(0, sys.argv[1]); "
                "from octowebsocket.tests._concurrency import _run_child; "
                "_run_child(sys.argv[2], float(sys.argv[3]))",
                str(Path(__file__).resolve().parents[2]), test, str(timeout),
            ]
            result = subprocess.run(
                command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                timeout=timeout + 5,
            )
            output = result.stdout.decode("utf-8", errors="replace")
            if result.returncode == 77:
                self.skipTest(output)
            if result.returncode:
                self.fail(f"{test} exited with {result.returncode}\n{output}")

        return run
    return decorate


def _run_child(test, timeout):
    global _in_child
    _in_child = True
    faulthandler.dump_traceback_later(timeout, exit=True)

    # An uncaught exception on a ping thread normally leaves unittest green.
    # Watch Thread.run inside this short-lived interpreter, including on 3.7
    # where threading.excepthook isn't available.
    failures = []
    original = threading.Thread.run

    def checked_run(thread):
        try:
            original(thread)
        except BaseException:
            traceback.print_exc()
            failures.append(thread.name)

    threading.Thread.run = checked_run
    suite = unittest.defaultTestLoader.loadTestsFromName(test)
    result = unittest.TextTestRunner().run(suite)
    if failures or not result.wasSuccessful():
        sys.exit(1)
    if result.skipped:
        print(result.skipped[0][1])
        sys.exit(77)


def worker(target, *args, **kwargs):
    """Start a daemon worker. finish() propagates errors on the test thread."""
    def invoke():
        try:
            target(*args, **kwargs)
        except BaseException as exc:
            thread.failure = exc
            raise

    thread = threading.Thread(target=invoke, daemon=True)
    thread.failure = None
    thread.start()
    return thread


def finish(thread, timeout=3):
    thread.join(timeout)
    if thread.is_alive():
        faulthandler.dump_traceback()
        raise AssertionError(f"{thread.name} still running after {timeout}s")
    if getattr(thread, "failure", None) is not None:
        raise thread.failure


def upgrade(peer):
    """Complete a real WebSocket HTTP upgrade on a FakePeer's server socket."""
    request = bytearray()
    while b"\r\n\r\n" not in request:
        chunk = peer.peer.recv(4096)
        if not chunk:
            raise AssertionError("Client closed before sending its handshake")
        request.extend(chunk)
        if len(request) > 65536:
            raise AssertionError("Oversized handshake")
    key = next(
        line.split(b":", 1)[1].strip() for line in request.split(b"\r\n")
        if line.lower().startswith(b"sec-websocket-key:")
    )
    digest = hashlib.sha1(key + b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest()
    peer.send_raw(
        b"HTTP/1.1 101 Switching Protocols\r\n"
        b"Upgrade: websocket\r\nConnection: Upgrade\r\n"
        b"Sec-WebSocket-Accept: " + base64.b64encode(digest) + b"\r\n\r\n"
    )
