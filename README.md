# OctoWebSocket Client

[![PyPI](https://img.shields.io/pypi/v/octowebsocket-client.svg)](https://pypi.org/project/octowebsocket-client/)
[![Python versions](https://img.shields.io/pypi/pyversions/octowebsocket-client.svg)](https://pypi.org/project/octowebsocket-client/)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](https://www.apache.org/licenses/LICENSE-2.0)

[OctoEverywhere](https://octoeverywhere.com/) and [Homeway](https://homeway.io/) use this
fork of [websocket-client](https://github.com/websocket-client/websocket-client) for
long-lived service connections and short-lived relays. It supports Python 3.7 and later,
including older printer hosts. The library imports as `octowebsocket` so it can coexist
with the upstream `websocket` module.

## Installation

```sh
python -m pip install octowebsocket-client
python -c "import octowebsocket; print(octowebsocket.__version__)"
```

For optional proxy and UTF-8 acceleration support, install
`python -m pip install "octowebsocket-client[optional]"`.
From a checkout, use `python -m pip install -e ".[test]"` for the local tests
or `python -m pip install -e ".[docs]"` for the documentation.

## What's new in 1.10.0

- Cancel a pending connection by assigning a `threading.Event` to
  `WebSocketApp.cancel_event` before starting the worker. Use `close()` to stop an active connection.
- A stale ping worker cannot send on a new connection. A stalled socket gets a
  30-second shutdown deadline, even when another thread is reading or writing.
- Buffer slices and text frames get stricter validation while binary relays retain
  the fork's zero-copy reads and writes.
- The fork includes upstream 1.10.0 and fixes through
  [8f73b70](https://github.com/websocket-client/websocket-client/commit/8f73b70d829484aa72873e873178e3e0fdfdceb3)
  from the 1.10.1 development branch.

See the [release notes](https://github.com/OctoEverywhere/octowebsocket-client/blob/octo-1.10.0/ChangeLog)
and [maintainer instructions](https://github.com/OctoEverywhere/octowebsocket-client/blob/octo-1.10.0/RELEASING.md).

## Local reliability tests

From the repository root, run `python -m unittest discover -s octowebsocket/tests -t .`.
Leave `TEST_WITH_INTERNET` unset. For additional local echo cases, install
`websockets`, start `python octowebsocket/tests/echo-server.py` in a separate terminal
and set `LOCAL_WS_SERVER_PORT=8765` in the test terminal. The TLS tests use a temporary
loopback certificate and need the `openssl` executable.

Set `OCTOWS_STRESS=1` for the full short stress run. This repeats connection churn,
forced drops and shutdown races, including 25 concurrent clients alongside a
persistent connection. Run the full counts on one Windows interpreter at a time
because each socket pair uses a loopback TCP port. Race tests run in child processes
with deadlines and stack dumps. Run the plugin wrapper tests separately with this
checkout first on `PYTHONPATH` and verify the imported `octowebsocket.__file__`.

## API documentation

The [upstream documentation](https://websocket-client.readthedocs.io/) covers the
common API. Replace `import websocket` with `import octowebsocket as websocket`
when following upstream examples. This library does not implement
[permessage-deflate](https://tools.ietf.org/html/rfc7692).

## Usage Tips

Check out the documentation's FAQ for additional guidelines:
[https://websocket-client.readthedocs.io/en/latest/faq.html](https://websocket-client.readthedocs.io/en/latest/faq.html)

Known issues with this library include lack of WebSocket Compression
support (RFC 7692) and [minimal threading documentation/support](https://websocket-client.readthedocs.io/en/latest/threading.html).

## Performance

The `send` and `validate_utf8` methods can sometimes be bottleneck.
You can disable UTF8 validation in this library (and receive a
performance enhancement) with the `skip_utf8_validation` parameter.
If you want to get better performance, install wsaccel. While
websocket-client does not depend on wsaccel, it will be used if
available. wsaccel doubles the speed of UTF8 validation and
offers a very minor 10% performance boost when masking the
payload data as part of the `send` process. Numpy used to
be a suggested performance enhancement alternative, but
[issue #687](https://github.com/websocket-client/websocket-client/issues/687)
found it didn't help.

## Examples

Many more examples are found in the
[examples documentation](https://websocket-client.readthedocs.io/en/latest/examples.html).

### Long-lived Connection

Most real-world WebSockets situations involve longer-lived connections.
The WebSocketApp `run_forever` loop will automatically try to reconnect when
provided with a non-zero `reconnect` argument (the delay in seconds between
disconnection and attempted reconnection). The built-in dispatcher supports
this directly: `ws.run_forever(reconnect=5)`. This call blocks until the
application stops.

A custom `dispatcher`, such as [rel](https://github.com/bubbleboy14/registeredeventlistener),
is optional. It is useful for running multiple `WebSocketApp` instances in a
shared event loop; see the [multiple connections example](https://websocket-client.readthedocs.io/en/latest/examples.html#dispatching-multiple-websocketapps).

`run_forever` provides event-based connection controls using callbacks like
`on_message` and `on_error`. In upstream websocket-client, a non-zero `reconnect`
also retries after a WebSocket close frame, including a normal close (code
1000). Set `reconnect=0` to disable automatic reconnection, or call `ws.close()`
to stop the application.

In this fork, a peer close frame calls `on_close` and stops the loop.
Homeway and OctoEverywhere handle reconnection themselves.

This example uses the built-in dispatcher and waits five seconds before
reconnecting.

```python
import octowebsocket as websocket

def on_message(ws, message):
    print(message)

def on_error(ws, error):
    print(error)

def on_close(ws, close_status_code, close_msg):
    print("### closed ###")

def on_open(ws):
    print("Opened connection")

if __name__ == "__main__":
    websocket.enableTrace(True)
    ws = websocket.WebSocketApp("wss://api.gemini.com/v1/marketdata/BTCUSD",
                              on_open=on_open,
                              on_message=on_message,
                              on_error=on_error,
                              on_close=on_close)

    ws.run_forever(reconnect=5)
```

### Short-lived Connection

This is if you want to communicate a short message and disconnect
immediately when done. For example, if you want to confirm that a WebSocket
server is running and responds properly to a specific request.

```python
from octowebsocket import create_connection

ws = create_connection("ws://echo.websocket.events/")
print(ws.recv())
print("Sending 'Hello, World'...")
ws.send("Hello, World")
print("Sent")
print("Receiving...")
result =  ws.recv()
print("Received '%s'" % result)
ws.close()
```
