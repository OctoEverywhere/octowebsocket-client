import errno
import selectors
import math
import operator
import socket
from typing import Optional, Union, Any, List, Dict

from ._exceptions import (
    WebSocketConnectionClosedException,
    WebSocketException,
    WebSocketTimeoutException,
)
from ._ssl_compat import SSLError, SSLEOFError, SSLWantReadError, SSLWantWriteError
from ._utils import extract_error_code, extract_err_message

"""
_socket.py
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

DEFAULT_SOCKET_OPTION = [(socket.SOL_TCP, socket.TCP_NODELAY, 1)]
if hasattr(socket, "SO_KEEPALIVE"):
    DEFAULT_SOCKET_OPTION.append((socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1))
if hasattr(socket, "TCP_KEEPIDLE"):
    DEFAULT_SOCKET_OPTION.append((socket.SOL_TCP, socket.TCP_KEEPIDLE, 30))
if hasattr(socket, "TCP_KEEPINTVL"):
    DEFAULT_SOCKET_OPTION.append((socket.SOL_TCP, socket.TCP_KEEPINTVL, 10))
if hasattr(socket, "TCP_KEEPCNT"):
    DEFAULT_SOCKET_OPTION.append((socket.SOL_TCP, socket.TCP_KEEPCNT, 3))
MAX_LINE_BYTES = 65536

_default_timeout = None

__all__ = [
    "DEFAULT_SOCKET_OPTION",
    "sock_opt",
    "setdefaulttimeout",
    "getdefaulttimeout",
    "recv",
    "recv_into",
    "recv_line",
    "send",
]


class sock_opt:
    def __init__(
        self, sockopt: Optional[List[tuple]], sslopt: Optional[Dict[str, Any]]
    ) -> None:
        if sockopt is None:
            sockopt = []
        if sslopt is None:
            sslopt = {}
        self.sockopt = sockopt
        self.sslopt = sslopt
        self.timeout: Optional[Union[int, float]] = None


def _validate_timeout(
    timeout: Optional[Union[int, float]],
) -> Optional[Union[int, float]]:
    """Reject timeouts that the socket layer would misread or reject late, and
    return the timeout to store: an int-like value (numpy.int64, any type with
    __index__, as socket.settimeout accepts) becomes an int."""
    if timeout is None:
        return None
    # bool subclasses int (and has __index__); True would become 1.0s on the
    # socket, so it is rejected before any conversion.
    if isinstance(timeout, bool):
        raise TypeError("timeout must be an int or float, not 'bool'")
    if not isinstance(timeout, (int, float)):
        try:
            timeout = operator.index(timeout)
        except TypeError:
            raise TypeError(
                "timeout must be an int or float, not %r" % (type(timeout).__name__,)
            ) from None
    if not math.isfinite(timeout):
        raise ValueError("timeout must be a finite number, got %r" % (timeout,))
    return timeout


def setdefaulttimeout(timeout: Optional[Union[int, float]]) -> None:
    """
    Set the global timeout setting to connect.

    Parameters
    ----------
    timeout: int or float
        default socket timeout time (in seconds).
        None clears the default timeout.
    """
    global _default_timeout
    _default_timeout = _validate_timeout(timeout)


def getdefaulttimeout() -> Optional[Union[int, float]]:
    """
    Get default timeout

    Returns
    ----------
    _default_timeout: int or float
        Return the global timeout setting (in seconds) to connect.
    """
    return _default_timeout


def recv(sock: socket.socket, bufsize: int) -> bytes:
    if not sock:
        raise WebSocketConnectionClosedException("socket is already closed.")

    def _recv():
        try:
            return sock.recv(bufsize)
        except SSLWantReadError:
            # Don't return None implicitly - fall through to retry logic
            pass
        except socket.error as exc:
            error_code = extract_error_code(exc)
            if error_code not in [errno.EAGAIN, errno.EWOULDBLOCK]:
                raise
            # Don't return None implicitly - fall through to retry logic

        # Retry logic using selector for both SSLWantReadError and EAGAIN/EWOULDBLOCK
        sel = selectors.DefaultSelector()
        try:
            sel.register(sock, selectors.EVENT_READ)
            r = sel.select(sock.gettimeout())
        finally:
            sel.close()

        if r:
            try:
                return sock.recv(bufsize)
            except (BlockingIOError, SSLWantReadError, SSLWantWriteError) as e:
                # BlockingIOError covers EAGAIN and EWOULDBLOCK. A TLS socket may
                # want either direction on a retried recv, recv_into or send.
                # Ready but still nothing to read (e.g. a partial TLS record on
                # a non-blocking socket): a timeout, not a raw socket error.
                raise WebSocketTimeoutException(
                    "Connection timed out waiting for data"
                ) from e
        else:
            # Selector timeout should raise WebSocketTimeoutException
            # not return None which gets misclassified as connection closed
            raise WebSocketTimeoutException("Connection timed out waiting for data")

    try:
        bytes_ = _recv()
    except TimeoutError:
        raise WebSocketTimeoutException("Connection timed out")
    except socket.timeout as e:
        message = extract_err_message(e)
        raise WebSocketTimeoutException(message)
    except SSLError as e:
        message = extract_err_message(e)
        if isinstance(message, str) and "timed out" in message:
            raise WebSocketTimeoutException(message)
        else:
            raise

    if bytes_ is None:
        raise WebSocketConnectionClosedException("Connection to remote host was lost.")
    if not bytes_:
        raise WebSocketConnectionClosedException("Connection to remote host was lost.")

    return bytes_


# OctoChange: read directly into the frame buffer. Keep timeout behavior in sync with recv().
def recv_into(sock: socket.socket, buffer: Union[bytearray, memoryview]) -> int:
    if not sock:
        raise WebSocketConnectionClosedException("socket is already closed.")
    if not hasattr(sock, "recv_into"):
        data = recv(sock, len(buffer))
        buffer[: len(data)] = data
        return len(data)

    def _recv():
        try:
            return sock.recv_into(buffer)
        except SSLWantReadError:
            pass
        except socket.error as exc:
            error_code = extract_error_code(exc)
            if error_code not in [errno.EAGAIN, errno.EWOULDBLOCK]:
                raise

        with selectors.DefaultSelector() as sel:
            sel.register(sock, selectors.EVENT_READ)
            r = sel.select(sock.gettimeout())
            if r:
                return sock.recv_into(buffer)
            raise WebSocketTimeoutException("Connection timed out waiting for data")

    bytes_read = 0
    try:
        if sock.gettimeout() == 0:
            bytes_read = sock.recv_into(buffer)
        else:
            bytes_read = _recv()
    except (BlockingIOError, SSLWantReadError, SSLWantWriteError) as e:
        # Either the socket is nonblocking or readiness changed before the retry.
        raise WebSocketTimeoutException("Connection timed out waiting for data") from e
    except TimeoutError:
        raise WebSocketTimeoutException("Connection timed out")
    except socket.timeout as e:
        message = extract_err_message(e)
        raise WebSocketTimeoutException(message)
    except SSLError as e:
        message = extract_err_message(e)
        if isinstance(message, str) and "timed out" in message:
            raise WebSocketTimeoutException(message)
        else:
            raise

    if bytes_read == 0:
        raise WebSocketConnectionClosedException("Connection to remote host was lost.")

    return bytes_read


def recv_line(sock: socket.socket) -> bytes:
    line = []
    while True:
        c = recv(sock, 1)
        line.append(c)
        if c == b"\n":
            break
        if len(line) > MAX_LINE_BYTES:
            raise WebSocketException(f"Header line exceeds {MAX_LINE_BYTES} bytes")
    return b"".join(line)


def send(sock: socket.socket, data: Union[bytes, str]) -> int:
    if isinstance(data, str):
        data = data.encode("utf-8")

    if not sock:
        raise WebSocketConnectionClosedException("socket is already closed.")

    def _send() -> int:
        try:
            return sock.send(data)
        except SSLEOFError:
            raise WebSocketConnectionClosedException("socket is already closed.")
        except SSLWantWriteError:
            pass
        except socket.error as exc:
            error_code = extract_error_code(exc)
            if error_code is None:
                raise
            if error_code not in [errno.EAGAIN, errno.EWOULDBLOCK]:
                raise

        sel = selectors.DefaultSelector()
        try:
            sel.register(sock, selectors.EVENT_WRITE)
            w = sel.select(sock.gettimeout())
        finally:
            sel.close()

        if w:
            try:
                return sock.send(data)
            except (BlockingIOError, SSLWantReadError, SSLWantWriteError) as e:
                raise WebSocketTimeoutException(
                    "Connection timed out waiting to send data"
                ) from e
        raise WebSocketTimeoutException("Connection timed out waiting to send data")

    try:
        return _send()
    except socket.timeout as e:
        message = extract_err_message(e)
        raise WebSocketTimeoutException(message)
    except (OSError, SSLError) as e:
        message = extract_err_message(e)
        if isinstance(message, str) and "timed out" in message:
            raise WebSocketTimeoutException(message)
        else:
            raise


def _send_all(sock: socket.socket, data: Union[bytes, str]) -> int:
    """send() until all of data is written. One sock.send() may accept only
    part of a large request (a big header against a slow reader), and the
    handshake and CONNECT requests must not be truncated. WebSocket frames
    do not need this: send_frame() loops over send() itself."""
    if isinstance(data, str):
        data = data.encode("utf-8")
    total = 0
    while True:
        # data[total:] is data itself until the first partial send
        sent = send(sock, data[total:])
        total += sent
        if total >= len(data):
            return total
        if not sent:
            # No progress: another call would spin on the same data.
            raise WebSocketConnectionClosedException("socket is already closed.")
