"""Bound stalled socket operations without a watchdog thread per connection."""

import socket
import threading
import time


class SocketDeadline:
    """Only interrupt the transport captured when this operation started.

    A single daemon waits for outstanding deadlines. It never owns a WebSocket
    or calls application code. A cancelled entry releases the socket at once.
    """

    _condition = threading.Condition()
    _pending = set()
    _worker = None

    def __init__(self, transport, seconds):
        self.expired = False
        self._transport = transport
        self._seconds = seconds
        self.when = time.monotonic() + seconds
        if transport is None:
            return
        with self._condition:
            cls = type(self)
            if cls._worker is None or not cls._worker.is_alive():
                cls._worker = threading.Thread(
                    target=cls._run, name="WebSocket deadlines", daemon=True
                )
                try:
                    cls._worker.start()
                except RuntimeError:
                    # Out of threads. Fail closed instead of risking a lock wait
                    # with no way to wake the socket.
                    cls._worker = None
                    self.expired = True
            if not self.expired:
                self._pending.add(self)
                self._condition.notify()
        if self.expired:
            self.interrupt()

    def progress(self):
        """A PONG cannot arrive partway through another frame."""
        # The deadline only moves later. The worker will recheck at the old time.
        self.when = time.monotonic() + self._seconds

    def cancel(self):
        with self._condition:
            if not self.expired:
                self._pending.discard(self)
                self._transport = None
                if not self._pending:
                    self._condition.notify()

    @classmethod
    def _run(cls):
        while True:
            with cls._condition:
                # Reuse one worker across a burst, release it when idle.
                if not cls._condition.wait_for(lambda: cls._pending, timeout=1):
                    cls._worker = None
                    return
                first = min(cls._pending, key=lambda timer: timer.when)
                delay = first.when - time.monotonic()
                if delay > 0:
                    cls._condition.wait(min(delay, threading.TIMEOUT_MAX))
                    continue
                cls._pending.remove(first)
                first.expired = True
            first.interrupt()

    def interrupt(self):
        # shutdown wakes blocked POSIX I/O. Windows may also need close to
        # interrupt the select inside a socket with a long timeout.
        transport, self._transport = self._transport, None
        try:
            transport.shutdown(socket.SHUT_RDWR)
        except Exception:
            # A wrapper can already be closed or omit shutdown.
            pass
        try:
            transport.close()
        except Exception:
            # Never let one wrapper stop the watchdog for other sockets.
            pass
