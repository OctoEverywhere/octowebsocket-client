"""Check lifetimes independently of Python's eventual socket finalizers."""

import gc
from pathlib import Path
import threading
import tracemalloc
import unittest
import weakref

from octowebsocket import ABNF, WebSocketApp
from octowebsocket.tests._concurrency import finish, isolated, upgrade, worker
from octowebsocket.tests._fakes import FakePeer


class ResourceCleanupTests(unittest.TestCase):
    def run_connection(self, interrupted):
        peer = FakePeer(timeout=3)
        opened = threading.Event()
        events = []
        app = WebSocketApp(
            "ws://local.invalid/",
            socket=peer.client,
            on_open=lambda _: opened.set(),
            on_data=lambda *_: events.append("unexpected data"),
            on_error=lambda *_: events.append("error"),
            on_close=lambda *_: events.append("close"),
        )
        try:
            runner = worker(app.run_forever, ping_interval=30, ping_timeout=1)
            upgrade(peer)
            self.assertTrue(opened.wait(3))
            refs = [
                weakref.ref(obj)
                for obj in (
                    app,
                    app.sock,
                    app.sock.frame_buffer,
                    app.sock.cont_frame,
                    app.ping_thread,
                    runner,
                    peer.client,
                )
            ]
            if interrupted:
                # Leave a large, unfinished message in the fragment assembler.
                peer.send_frame(ABNF.OPCODE_BINARY, b"x" * 65536, fin=0)
                peer.send_raw(b"\x80\x05ab")
                peer.peer.close()
            else:
                peer.send_frame(ABNF.OPCODE_CLOSE, b"\x03\xe8")
                self.assertEqual(peer.read_frame()[0], ABNF.OPCODE_CLOSE)
            finish(runner)
            self.assertEqual(events, ["error", "close"] if interrupted else ["close"])
            self.assertIsNone(app.sock)
            self.assertIsNone(app.ping_thread)
            self.assertIsNone(app.stop_ping)
            self.assertEqual(peer.client.fileno(), -1)
            return refs
        finally:
            peer.close()

    @isolated(timeout=30)
    def test_clean_and_interrupted_connections_release_resources(self):
        # Warm up imports and caches before measuring growth.
        tracemalloc.start()
        for interrupted in (False, True):
            self.run_connection(interrupted)
        gc.collect()
        fd_dir = Path("/proc/self/fd")
        before_fds = len(list(fd_dir.iterdir())) if fd_dir.is_dir() else None
        before_threads = set(threading.enumerate())
        before_bytes = tracemalloc.get_traced_memory()[0]

        for _ in range(3):
            refs = []
            for i in range(10):
                refs.extend(self.run_connection(i % 2 == 0))
            gc.collect()
            self.assertFalse([ref for ref in refs if ref() is not None])
            self.assertFalse(set(threading.enumerate()) - before_threads)
            if before_fds is not None:
                self.assertLessEqual(len(list(fd_dir.iterdir())), before_fds)
            # Allow allocator/cache noise but catch retention of the 64 KiB
            # payloads, even when their original WebSocket has been collected.
            self.assertLess(
                tracemalloc.get_traced_memory()[0] - before_bytes, 256 * 1024
            )
        tracemalloc.stop()
