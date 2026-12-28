import inspect
import math
import socket
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Tuple, Union

from ._logging import _escape_control_chars, debug, error, info, warning, isEnabledForTrace
from ._abnf import ABNF
from ._core import WebSocket, getdefaulttimeout
from ._deadline import SocketDeadline
from ._exceptions import (
    WebSocketConnectionClosedException,
    WebSocketException,
    WebSocketTimeoutException,
)
from ._ssl_compat import SSLError
from ._url import parse_url
from ._dispatcher import Dispatcher, DispatcherBase, SSLDispatcher, WrappedDispatcher

"""
_app.py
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

__all__ = ["WebSocketApp"]

RECONNECT = 0


def set_reconnect(reconnectInterval: int) -> None:
    global RECONNECT
    RECONNECT = reconnectInterval


# Backward-compatible alias kept for existing callers.
def setReconnect(reconnectInterval: int) -> None:
    set_reconnect(reconnectInterval)


class WebSocketApp:
    """
    Higher level of APIs are provided. The interface is like JavaScript WebSocket object.
    """

    def __init__(
        self,
        url: str,
        header: Optional[
            Union[
                List[str],
                Dict[str, str],
                Callable[[], Union[List[str], Dict[str, str]]],
            ]
        ] = None,
        on_open: Optional[Callable[["WebSocketApp"], None]] = None,
        on_reconnect: Optional[Callable[["WebSocketApp"], None]] = None,
        on_message: Optional[Callable[["WebSocketApp", Any], None]] = None,
        on_error: Optional[Callable[["WebSocketApp", Any], None]] = None,
        on_close: Optional[Callable[["WebSocketApp", Any, Any], None]] = None,
        on_ping: Optional[Callable] = None,
        on_pong: Optional[Callable] = None,
        on_cont_message: Optional[Callable] = None,
        keep_running: bool = True,
        get_mask_key: Optional[Callable] = None,
        cookie: Optional[str] = None,
        subprotocols: Optional[List[str]] = None,
        on_data: Optional[Callable] = None,
        socket: Optional[socket.socket] = None,
    ) -> None:
        """
        WebSocketApp initialization

        Parameters
        ----------
        url: str
            Websocket url.
        header: list or dict or Callable
            Custom header for websocket handshake.
            If the parameter is a callable object, it is called just before the connection attempt.
            The returned dict or list is used as custom header value.
            This could be useful in order to properly setup timestamp dependent headers.
        on_open: function
            Callback object which is called at opening websocket.
            on_open has one argument.
            The 1st argument is this class object.
        on_reconnect: function
            Callback object which is called at reconnecting websocket.
            on_reconnect has one argument.
            The 1st argument is this class object.
        on_message: function
            Callback object which is called when received data.
            on_message has 2 arguments.
            The 1st argument is this class object.
            The 2nd argument is utf-8 data received from the server.
        on_error: function
            Callback object which is called when we get error.
            on_error has 2 arguments.
            The 1st argument is this class object.
            The 2nd argument is exception object.
            Called for every error, including errors during reconnect
            attempts (since 1.10.0). To distinguish reconnect-phase
            errors from the initial failure, track state with the
            on_reconnect and on_open callbacks.
        on_close: function
            Callback object which is called when connection is closed.
            on_close has 3 arguments.
            The 1st argument is this class object.
            The 2nd argument is close_status_code.
            The 3rd argument is close_msg.
        on_cont_message: function
            Callback object which is called when a continuation
            frame is received.
            on_cont_message has 3 arguments.
            The 1st argument is this class object.
            The 2nd argument is utf-8 string which we get from the server.
            The 3rd argument is continue flag. if 0, the data continue
            to next frame data
        on_data: function
            Callback object which is called when a message received.
            This is called before on_message or on_cont_message,
            and then on_message or on_cont_message is called.
            on_data has 4 argument.
            The 1st argument is this class object.
            The 2nd argument is utf-8 string which we get from the server.
            The 3rd argument is data type. ABNF.OPCODE_TEXT or ABNF.OPCODE_BINARY will be came.
            The 4th argument is continue flag. If 0, the data continue
        keep_running: bool
            This parameter is obsolete and ignored.
        get_mask_key: function
            A callable function to get new mask keys, see the
            WebSocket.set_mask_key's docstring for more information.
        cookie: str
            Cookie value.
        subprotocols: list
            List of available sub protocols. Default is None.
        socket: socket
            Pre-initialized stream socket. With a wss:// URL, a socket that is
            not already an ssl.SSLSocket is wrapped in TLS using sslopt.
            A redirect is not followed on such a socket (that would connect
            outside it); it is reported to on_error. A dropped connection on
            such a socket is not reconnected: run_forever ends, unless on_error
            puts a new socket into prepared_socket.
        """
        self.url = url
        self.header = header if header is not None else []
        self.cookie = cookie

        self.on_open = on_open
        self.on_reconnect = on_reconnect
        self.on_message = on_message
        self.on_data = on_data
        self.on_error = on_error
        self.on_close = on_close
        self.on_ping = on_ping
        self.on_pong = on_pong
        self.on_cont_message = on_cont_message
        self.keep_running = False
        # OctoChange: an async owner may cancel before run_forever even starts.
        # The owner sets this once, before handing the app to the worker.
        self.cancel_event: Optional[threading.Event] = None
        self.get_mask_key = get_mask_key
        self.sock: Optional[WebSocket] = None
        self.last_ping_tm = float(0)
        self.last_pong_tm = float(0)
        self.ping_thread: Optional[threading.Thread] = None
        self.stop_ping: Optional[threading.Event] = None
        self.ping_interval = float(0)
        self.ping_timeout: Optional[Union[float, int]] = None
        self.ping_payload = ""
        self._ping_lock = threading.RLock()
        self._ping_deadline: Optional[SocketDeadline] = None
        self.subprotocols = subprotocols
        self.prepared_socket = socket
        self.has_errored = False
        self.has_done_teardown = False
        self.has_done_teardown_lock = threading.Lock()
        self.last_close_frame: Optional[ABNF] = None
        # Held by close() until the server's CLOSE is stored; teardown waits.
        # Re-entrant: a signal handler may call close() during close().
        self._close_lock = threading.RLock()

    def send(self, data: Union[bytes, str], opcode: int = ABNF.OPCODE_TEXT, use_frame_mask: bool = True, data_start_offset_bytes: Union[int, None] = None, data_msg_length_bytes: Union[int, None] = None) -> None:
        """
        send message

        Parameters
        ----------
        data: str
            Message to send. If you set opcode to OPCODE_TEXT,
            data must be utf-8 string or unicode.
        opcode: int
            Operation code of data. Default is OPCODE_TEXT.
        # OctoChange
        use_frame_mask: bool
            Whether to xor the data with a random websocket mask. Default is True.
            When False, a zero-value mask key is still written into the frame.
        data_start_offset_bytes: int
            Optional - The start offset into the buffer of data to send.
            If there's enough room at the front of the buffer to append the websocket frame header this will avoid a buffer copy.
            The `data` buffer type must be an bytearray or memoryview for this to work.
        data_msg_length_bytes: int
            Optional - The size of the data in the buffer send.
            Defaults to all remaining bytes after data_start_offset_bytes.
        """

        sock = self.sock  # read once: close() in another thread clears it
        if not sock or sock.send(data, opcode, use_frame_mask, data_start_offset_bytes, data_msg_length_bytes) == 0:
            raise WebSocketConnectionClosedException("Connection is already closed.")

    def send_text(self, text_data: str, use_frame_mask: bool = True) -> None:
        """
        Sends UTF-8 encoded text.
        """
        sock = self.sock
        if not sock or sock.send(text_data, ABNF.OPCODE_TEXT, use_frame_mask) == 0:
            raise WebSocketConnectionClosedException("Connection is already closed.")

    def send_bytes(self, data: Union[bytes, bytearray], use_frame_mask: bool = True) -> None:
        """
        Sends a sequence of bytes.
        """
        sock = self.sock
        if not sock or sock.send(data, ABNF.OPCODE_BINARY, use_frame_mask) == 0:
            raise WebSocketConnectionClosedException("Connection is already closed.")

    def close(self, **kwargs: Any) -> None:
        """
        Close websocket connection.
        """
        # Hold the lock until the server's CLOSE is stored: teardown() waits
        # for it, so on_close gets the server's code even when run_forever's
        # thread sees keep_running go False first. If another thread is
        # already closing, leave it to that thread: waiting here would hang
        # this caller too when that close() is stuck in a blocked send.
        if not self._close_lock.acquire(blocking=False):  # pylint: disable=consider-using-with
            self.keep_running = False
            return
        try:
            self.keep_running = False
            self._cancel_ping_deadline()
            sock = self.sock
            if sock:
                sock.close(**kwargs)
                # Capture the peer's close frame before clearing socket reference
                if sock.close_frame is not None:
                    self.last_close_frame = sock.close_frame
                if self.sock is sock:
                    self.sock = None
        finally:
            self._close_lock.release()

    def _start_ping_thread(self) -> None:
        self.last_ping_tm = self.last_pong_tm = float(0)
        stop_ping = threading.Event()
        self.stop_ping = stop_ping
        self.ping_thread = threading.Thread(target=self._send_ping, args=(stop_ping,))
        self.ping_thread.daemon = True
        self.ping_thread.start()

    def _cancel_ping_deadline(self) -> None:
        with self._ping_lock:
            if self._ping_deadline is not None:
                deadline, self._ping_deadline = self._ping_deadline, None
                deadline.cancel()
                sock = self.sock
                if sock is not None:
                    sock.frame_buffer.ping_deadline = None

    def _stop_ping_thread(self) -> None:
        if self.stop_ping:
            self.stop_ping.set()
        self._cancel_ping_deadline()
        if (self.ping_thread and self.ping_thread is not threading.current_thread()
                and self.ping_thread.is_alive()):
            self.ping_thread.join(3)
            if self.ping_thread.is_alive():
                # The worker keeps its own stop event and will exit when the blocked ping returns.
                warning(
                    "Ping thread failed to terminate within 3 seconds, "
                    "forcing cleanup. Thread may be blocked."
                )

        # Always clean up references regardless of thread state
        self.ping_thread = None
        self.stop_ping = None
        self.last_ping_tm = self.last_pong_tm = float(0)

    def _send_ping(self, stop_ping: Optional[threading.Event] = None) -> None:
        # OctoChange: teardown clears self.stop_ping, and a reconnect can replace it
        # before a blocked ping returns. Always wait on this worker's original event.
        if stop_ping is None:
            stop_ping = self.stop_ping
        if stop_ping is None or self.keep_running is False:
            return
        while not stop_ping.wait(self.ping_interval) and self.keep_running is True:
            with self._ping_lock:
                sock = self.sock
                # A reconnect may have completed just as the wait timed out.
                if stop_ping is not self.stop_ping or not self.keep_running:
                    return
                if not sock or self._ping_deadline is not None:
                    continue
                self.last_ping_tm = time.time()
                if self.ping_timeout and sock.sock is not None:
                    # Start before writing. A blocked sender or an incomplete
                    # frame can prevent the dispatcher from checking timeouts.
                    self._ping_deadline = SocketDeadline(sock.sock, self.ping_timeout)
                    sock.frame_buffer.ping_deadline = self._ping_deadline
            try:
                debug("Sending ping")
                sock.ping(self.ping_payload)
            except Exception as e:
                debug(f"Failed to send ping: {e}")

    def ready(self):
        return self.sock and self.sock.connected

    def run_forever(
        self,
        sockopt: Optional[list] = None,
        sslopt: Optional[dict] = None,
        ping_interval: Union[float, int] = 0,
        ping_timeout: Optional[Union[float, int]] = None,
        ping_payload: str = "",
        http_proxy_host: Optional[str] = None,
        http_proxy_port: Optional[Union[int, str]] = None,
        http_no_proxy: Optional[list] = None,
        http_proxy_auth: Optional[tuple] = None,
        http_proxy_timeout: Optional[float] = None,
        skip_utf8_validation: bool = False,
        host: Optional[str] = None,
        origin: Optional[str] = None,
        dispatcher: Any = None,
        suppress_origin: bool = False,
        suppress_host: bool = False,
        proxy_type: Optional[str] = None,
        reconnect: Optional[int] = None,
        redirect_limit: int = 3,
    ) -> bool:
        """
        Run event loop for WebSocket framework.

        This loop is an infinite loop and is alive while websocket is available.

        Parameters
        ----------
        sockopt: tuple
            Values for socket.setsockopt.
            sockopt must be tuple
            and each element is argument of sock.setsockopt.
        sslopt: dict
            Optional dict object for ssl socket option.
        ping_interval: int or float
            Automatically send "ping" command
            every specified period (in seconds).
            If set to 0, no ping is sent periodically.
        ping_timeout: int or float
            Timeout (in seconds) if the pong message is not received.
        ping_payload: str
            Payload message to send with each ping.
        http_proxy_host: str
            HTTP proxy host name.
        http_proxy_port: int or str
            HTTP proxy port. Required when http_proxy_host is set. Proxies
            from environment variables default to port 80.
        http_no_proxy: list
            Whitelisted host names that don't use the proxy.
        http_proxy_timeout: int or float
            HTTP proxy timeout, default is 60 sec as per python-socks.
        http_proxy_auth: tuple
            HTTP proxy auth information. tuple of username and password. Default is None.
        skip_utf8_validation: bool
            skip utf8 validation.
        host: str
            update host header.
        origin: str
            update origin header.
        dispatcher: Dispatcher object
            customize reading data from socket.
        suppress_origin: bool
            suppress outputting origin header.
        suppress_host: bool
            suppress outputting host header.
        proxy_type: str
            type of proxy from: http, socks4, socks4a, socks5, socks5h
        reconnect: int
            delay interval when reconnecting. A connection on a caller-supplied
            socket is not reconnected (see socket in __init__).
        redirect_limit: int
            Number of HTTP redirects to follow during each opening handshake,
            the same as ``WebSocket.connect(redirect_limit=...)``. Default is 3.
            Set it to 0 to refuse redirects, for example when the URL was
            validated against an allowlist and a redirect could point the
            connection at another host. A refused redirect is reported to
            ``on_error`` as a ``WebSocketException``.

        Returns
        -------
        teardown: bool
            False if the `WebSocketApp` is closed gracefully,
            True if an error was handled during the loop.

        Raises
        ------
        KeyboardInterrupt
            If interrupted during the loop. The connection is torn down before
            the interrupt is propagated to the caller.
        """

        if reconnect is None:
            reconnect = RECONNECT
        elif not reconnect >= 0:
            # A negative (or NaN) delay ended the run at the first drop on the
            # built-in dispatchers (time.sleep raised) and reconnected in a
            # tight loop with rel. Keep the built-in outcome everywhere.
            warning(f"reconnect={reconnect!r} is not a delay >= 0; not reconnecting")
            reconnect = 0

        if ping_timeout is not None and ping_timeout <= 0:
            raise WebSocketException("Ensure ping_timeout > 0")
        if ping_interval is not None and ping_interval < 0:
            raise WebSocketException("Ensure ping_interval >= 0")
        # inf/nan crash select() as a ping_timeout, and a nan ping_interval
        # sends PINGs in a tight loop.
        if ping_timeout is not None and not math.isfinite(ping_timeout):
            raise WebSocketException("Ensure ping_timeout is a finite number")
        if ping_interval is not None and math.isnan(ping_interval):
            raise WebSocketException("Ensure ping_interval is a number")
        if ping_timeout and ping_interval and ping_interval <= ping_timeout:
            raise WebSocketException("Ensure ping_interval > ping_timeout")
        if redirect_limit is None:
            raise WebSocketException("Ensure redirect_limit is an integer")
        if redirect_limit < 0:
            raise WebSocketException("Ensure redirect_limit >= 0")
        if not sockopt:
            sockopt = []
        if not sslopt:
            sslopt = {}
        if self.sock:
            raise WebSocketException("socket is already opened")

        self.ping_interval = ping_interval
        self.ping_timeout = ping_timeout
        self.ping_payload = ping_payload
        self.has_done_teardown = False
        self.has_errored = False
        self.keep_running = True
        # The caller-supplied socket the last connection attempt used.
        used_socket = None

        def teardown(close_frame: Optional[ABNF] = None, wait: bool = True) -> None:
            """
            Tears down the connection.

            Parameters
            ----------
            close_frame: ABNF frame
                If close_frame is set, the on_close handler is invoked
                with the statusCode and reason from the provided frame.
            wait: bool
                Wait for an app.close() running in another thread to store
                the server's CLOSE. False when tearing down on Ctrl-C or
                SystemExit.
            """

            # teardown() is called in many code paths to ensure resources are cleaned up and on_close is fired.
            # To ensure the work is only done once, we use this bool and lock.
            with self.has_done_teardown_lock:
                if self.has_done_teardown:
                    return
                self.has_done_teardown = True

            # An app.close() in another thread stores the server's CLOSE under
            # this lock; wait for it so on_close reports the server's code.
            # Bounded (close() waits 3 s for the reply by default), so a close()
            # stuck in a blocked send cannot hold run_forever too. A signal can
            # interrupt the wait (Ctrl-C, or SystemExit from a handler): finish
            # the teardown first, so on_close still runs, then re-raise.
            interrupted: Optional[BaseException] = None
            if close_frame is None and wait:
                try:
                    if self._close_lock.acquire(timeout=4):  # pylint: disable=consider-using-with
                        self._close_lock.release()
                except BaseException as e:  # pylint: disable=broad-exception-caught
                    interrupted = e  # Re-raised after the close callback below.

            self._stop_ping_thread()
            self.keep_running = False

            current_sock = self.sock
            if current_sock:
                # in cases like handleDisconnect, the "on_error" callback is called first. If the WebSocketApp
                # is being used in a multithreaded application, we nee to make sure that "self.sock" is cleared
                # before calling close, otherwise logic built around the sock being set can cause issues -
                # specifically calling "run_forever" again, since is checks if "self.sock" is set.
                self.sock = None
                current_sock.close()

            # Use stored close frame as fallback if none provided (e.g., client-initiated close)
            effective_close_frame = (
                close_frame if close_frame else self.last_close_frame
            )
            close_status_code, close_reason = self._get_close_args(
                effective_close_frame
            )
            # Finally call the callback AFTER all teardown is complete
            self._callback(self.on_close, close_status_code, close_reason)
            if interrupted is not None:
                raise interrupted

        def cancelled() -> bool:
            return not self.keep_running or (
                self.cancel_event is not None and self.cancel_event.is_set()
            )

        def initialize_socket(reconnecting: bool = False) -> None:
            nonlocal used_socket
            if cancelled():
                teardown()
                return
            if reconnecting and self.sock:
                self.sock.shutdown()

            # Reset close frame to avoid stale data from previous connections
            self.last_close_frame = None

            # A local reference: close() in another thread clears self.sock.
            sock = self.sock = WebSocket(
                self.get_mask_key,
                sockopt=sockopt,
                sslopt=sslopt,
                fire_cont_frame=self.on_cont_message is not None,
                skip_utf8_validation=skip_utf8_validation,
                enable_multithread=True,
                dispatcher=dispatcher,
            )

            timeout = getdefaulttimeout()
            # A dial or TLS handshake can still be inside the OS before close()
            # can see a socket. Bound that stage for the cancellable relay clients.
            dial_timeout = timeout
            if self.cancel_event is not None:
                dial_timeout = min(timeout, 30) if timeout is not None else 30
            sock.settimeout(dial_timeout)
            try:
                used_socket = self.prepared_socket
                header = self.header() if callable(self.header) else self.header
                if cancelled():
                    teardown()
                    return

                sock.connect(
                    self.url,
                    header=header,
                    cookie=self.cookie,
                    http_proxy_host=http_proxy_host,
                    http_proxy_port=http_proxy_port,
                    http_no_proxy=http_no_proxy,
                    http_proxy_auth=http_proxy_auth,
                    http_proxy_timeout=http_proxy_timeout,
                    subprotocols=self.subprotocols,
                    host=host,
                    origin=origin,
                    suppress_origin=suppress_origin,
                    suppress_host=suppress_host,
                    proxy_type=proxy_type,
                    socket=self.prepared_socket,
                    redirect_limit=redirect_limit,
                )

                # OctoChange: close() may have run before connect() published a
                # transport. The delayed attempt still owns that transport.
                if cancelled() or self.sock is not sock:
                    sock.close()
                    teardown()
                    return
                if dial_timeout != timeout:
                    sock.settimeout(timeout)
                info("Websocket connected")

                # An infinite interval never pings (its wait() used to crash
                # the ping thread).
                if self.ping_interval and math.isfinite(self.ping_interval):
                    self._start_ping_thread()

                if cancelled():
                    teardown()
                    return
                if reconnecting and self.on_reconnect:
                    self._callback(self.on_reconnect)
                else:
                    self._callback(self.on_open)

                if cancelled():
                    # close() in on_open, or in another thread during the
                    # handshake: the run is over. close() may have found no
                    # socket yet, so close this one; a closed one is a no-op.
                    sock.close()
                    if sock.close_frame is not None:
                        self.last_close_frame = sock.close_frame
                    teardown()
                    return

                assert dispatcher is not None
                dispatcher.read(sock.sock, read, check)
            except (
                WebSocketConnectionClosedException,
                ConnectionRefusedError,
                KeyboardInterrupt,
                SystemExit,
                Exception,
            ) as e:
                if cancelled() and isinstance(e, Exception):
                    teardown()
                    return
                if (isinstance(e, OSError) and getattr(e, "winerror", None) == 10038
                        and sock.sock is None):
                    e = WebSocketConnectionClosedException("socket is already closed.")
                handleDisconnect(e)

        def read() -> bool:
            if cancelled():
                teardown()
                return False

            sock = self.sock
            if sock is None:
                return False

            try:
                op_code, frame = sock.recv_data_frame(True)
            except (
                WebSocketConnectionClosedException,
                KeyboardInterrupt,
                SSLError,
                ConnectionResetError,
                WebSocketTimeoutException,
            ) as e:
                if custom_dispatcher:
                    # The connection is gone: stop reading it. closed() has
                    # already scheduled a reconnect or torn down.
                    closed(e)
                    return False
                else:
                    raise e

            if op_code == ABNF.OPCODE_CLOSE:
                # OctoChange: relay clients handle a peer CLOSE in on_close.
                # Routing it through on_error would also start error recovery.
                if frame.data and isEnabledForTrace():
                    debug(f"Peer CLOSE: {_escape_control_chars(str(self._parse_close_frame(frame)[1]))}")
                teardown(frame)
                return False
            elif cancelled() or self.sock is not sock:
                # A previously started read can complete after close().
                return False
            elif op_code == ABNF.OPCODE_PING:
                self._callback(self.on_ping, frame.data)
            elif op_code == ABNF.OPCODE_PONG:
                self.last_pong_tm = time.time()
                self._cancel_ping_deadline()
                self._callback(self.on_pong, frame.data)
            elif op_code == ABNF.OPCODE_CONT and self.on_cont_message:
                self._callback(self.on_data, frame.data, frame.opcode, frame.fin)
                self._callback(self.on_cont_message, frame.data, frame.fin)
            else:
                data = frame.data
                if op_code == ABNF.OPCODE_TEXT and not skip_utf8_validation:
                    data = data.decode("utf-8")
                self._callback(self.on_data, data, frame.opcode, True)
                if not cancelled():
                    self._callback(self.on_message, data)

            return True

        def check() -> bool:
            deadline = self._ping_deadline
            if deadline is not None:
                if deadline.expired:
                    raise WebSocketTimeoutException("ping/pong timed out")
            elif (self.ping_timeout and self.last_ping_tm > self.last_pong_tm
                  and time.time() - self.last_ping_tm > self.ping_timeout):
                # The transport was already gone when the worker tried to ping.
                raise WebSocketTimeoutException("ping/pong timed out")
            return True

        def closed(
            e: Union[
                WebSocketConnectionClosedException,
                ConnectionRefusedError,
                KeyboardInterrupt,
                SystemExit,
                Exception,
                str,
                "ABNF",  # Now explicitly handle ABNF frame objects
            ] = "closed unexpectedly",
        ) -> bool:
            close_frame: Optional[ABNF] = None
            if isinstance(e, str):
                e = WebSocketConnectionClosedException(e)
            elif isinstance(e, ABNF) and e.opcode == ABNF.OPCODE_CLOSE:
                close_frame = e
                # Convert close frames to a descriptive exception for on_error callback
                close_status_code, close_reason = self._parse_close_frame(e)
                reason_parts: List[str] = []
                if close_status_code is None:
                    message = "Connection closed"
                elif close_status_code == 1000:
                    message = "Connection closed normally (code 1000)"
                else:
                    message = f"Connection closed (code {close_status_code})"
                if close_reason:
                    reason_parts.append(close_reason)
                if reason_parts:
                    message = f"{message}: {'; '.join(reason_parts)}"
                converted = WebSocketConnectionClosedException(message)
                setattr(converted, "status_code", close_status_code)
                setattr(converted, "reason", close_reason)
                e = converted
            return handleDisconnect(e, close_frame=close_frame)  # type: ignore[arg-type]

        def handleDisconnect(
            e: Union[
                WebSocketConnectionClosedException,
                ConnectionRefusedError,
                KeyboardInterrupt,
                SystemExit,
                Exception,
            ],
            close_frame: Optional[ABNF] = None,
        ) -> bool:
            if close_frame is None:
                self.has_errored = True
            deadline = self._ping_deadline
            if deadline is not None and deadline.expired and isinstance(e, Exception):
                e = WebSocketTimeoutException("ping/pong timed out")
            self._stop_ping_thread()
            self._callback(self.on_error, e)

            if isinstance(e, (KeyboardInterrupt, SystemExit)):
                # Exit now: do not wait for a close() in another thread.
                teardown(close_frame, wait=False)
                # Propagate further
                raise

            # A caller-supplied socket cannot be reopened, and dialing the URL
            # instead would leave the caller's tunnel, so a drop is final
            # unless on_error put a new socket into prepared_socket.
            stuck = (
                self.prepared_socket is not None and self.prepared_socket is used_socket
            )
            if reconnect and not stuck:
                info(f"{_escape_control_chars(str(e))} - reconnect")
                if custom_dispatcher:
                    debug(
                        f"Calling custom dispatcher reconnect [{len(inspect.stack())} frames in stack]"
                    )
                    assert dispatcher is not None
                    dispatcher.reconnect(reconnect, initialize_socket)
            else:
                why = (
                    " (a caller-supplied socket cannot be reconnected)"
                    if reconnect
                    else ""
                )
                error(f"{_escape_control_chars(str(e))} - goodbye{why}")
                teardown(close_frame)
            return self.has_errored

        custom_dispatcher = bool(dispatcher)
        try:
            dispatcher = self.create_dispatcher(
                ping_timeout, dispatcher, parse_url(self.url)[3], closed
            )
        except KeyboardInterrupt:
            teardown()
            raise

        try:
            initialize_socket()
            if not custom_dispatcher and reconnect:
                while self.keep_running:
                    debug(
                        f"Calling dispatcher reconnect [{len(inspect.stack())} frames in stack]"
                    )
                    dispatcher.reconnect(reconnect, initialize_socket)
        except (KeyboardInterrupt, Exception) as e:
            info(f"tearing down on exception {e!r}")
            teardown(wait=not isinstance(e, KeyboardInterrupt))
            if isinstance(e, KeyboardInterrupt):
                raise
        finally:
            if not custom_dispatcher:
                # Ensure teardown was called before returning from run_forever
                teardown()

        return self.has_errored

    def create_dispatcher(
        self,
        ping_timeout: Optional[Union[float, int]],
        dispatcher: Optional[DispatcherBase] = None,
        is_ssl: bool = False,
        handleDisconnect: Optional[Callable] = None,
    ) -> Union[Dispatcher, SSLDispatcher, WrappedDispatcher]:
        if dispatcher:  # If custom dispatcher is set, use WrappedDispatcher
            return WrappedDispatcher(self, ping_timeout, dispatcher, handleDisconnect)
        timeout = ping_timeout or 10
        if is_ssl:
            return SSLDispatcher(self, timeout)
        return Dispatcher(self, timeout)

    def _get_close_args(
        self, close_frame: Optional[ABNF]
    ) -> List[Optional[Union[int, str]]]:
        """
        _get_close_args extracts the close code and reason from the close body
        if it exists (RFC6455 says WebSocket Connection Close Code is optional)
        """
        # Need to catch the case where close_frame is None
        # Otherwise the following if statement causes an error
        if not close_frame:
            return [None, None]
        close_status_code, reason = self._parse_close_frame(close_frame)
        if not self.on_close:
            return [None, None]
        return [close_status_code, reason]

    def _parse_close_frame(
        self, close_frame: Optional[ABNF]
    ) -> Tuple[Optional[int], Optional[str]]:
        """
        Parse a close frame into status code and UTF-8 reason text.
        """
        if not close_frame or not getattr(close_frame, "data", None):
            return (None, None)

        data = close_frame.data
        if isinstance(data, bytes):
            data_bytes = data
        elif isinstance(data, str):
            data_bytes = data.encode("utf-8")
        else:
            data_bytes = bytes(data)

        if len(data_bytes) < 2:
            return (None, None)

        close_status_code = 256 * int(data_bytes[0]) + int(data_bytes[1])
        reason_bytes = data_bytes[2:]

        reason: Optional[str]
        if not reason_bytes:
            reason = None
        else:
            try:
                reason = reason_bytes.decode("utf-8")
            except UnicodeDecodeError:
                reason = reason_bytes.decode("utf-8", errors="replace")

        return (close_status_code, reason)

    def _callback(self, callback: Optional[Callable], *args: Any) -> None:
        if callback:
            try:
                callback(self, *args)

            except Exception as e:
                error(f"error from callback {callback}: {e}", exc_info=True)
                # Bug fix: Prevent infinite recursion by not calling on_error
                # when the failing callback IS on_error itself
                if self.on_error and callback is not self.on_error:
                    self.on_error(self, e)
