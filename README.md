[![docs](https://readthedocs.org/projects/websocket-client/badge/?style=flat)](https://websocket-client.readthedocs.io/)
[![Build Status](https://github.com/websocket-client/websocket-client/actions/workflows/build.yml/badge.svg)](https://github.com/websocket-client/websocket-client/actions/workflows/build.yml)
[![codecov](https://codecov.io/gh/websocket-client/websocket-client/branch/master/graph/badge.svg?token=pcXhUQwiL3)](https://codecov.io/gh/websocket-client/websocket-client)
[![PyPI Downloads](https://pepy.tech/badge/websocket-client)](https://pepy.tech/project/websocket-client)
[![PyPI version](https://img.shields.io/pypi/v/websocket_client)](https://pypi.org/project/websocket_client/)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![Code style: black](https://img.shields.io/badge/code%20style-black-000000.svg)](https://github.com/psf/black)


# OctoWebsocket-Client

This is a fork of `websocket-client` with a few very minor changes made for [OctoEverywhere.com](https://octoeverywhere.com) and [Homeway.io.](https://homeway.io)

The goal is to keep the changes as small as possible, and to stay up to date as much as possible.

Changes made: (in commit order)
    - Added a flag on send to use a zero-value frame mask without XORing the payload, which gives us a 30% CPU reduction on Pi4
    - Kept support for PY 3.7 and 3.8 because we need it for the Sonic Pad
    - We had to rename the root folder `octowebsocket` to avoid conflicts.
    - We had to remove some syntax not supported in 3.7.
    - Make a small change in send_frame to avoid a slice that's not needed.
    - Enabled PYlint and disabled a few warnings that aren't important to fix
    - Added buffer optimizations to allow for passing buffer fragments to be sent and preventing buffer copies.
    - Added logic to allow zero copy buffer reads
    - Fixed a bug with handling the close packet


## Updating the fork

1. Fetch the upstream release tag and create a new branch from it, for example `git switch -c octo-1.10.0 v1.10.0`.
2. Cherry-pick the fork commits in order from the previous release. For 1.10.0 the range was `v1.9.0..octo`. Keep the old branches intact for reference.
3. Resolve upstream changes, verify the package version and run the tests.
4. Push the new branch for review and check GitHub Actions before publishing with `upload.ps1`.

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

Source Repo: https://github.com/websocket-client/websocket-client

# websocket-client

websocket-client is a WebSocket client for Python. It provides access
to low level APIs for WebSockets. websocket-client implements version
[hybi-13](https://tools.ietf.org/html/draft-ietf-hybi-thewebsocketprotocol-13)
of the WebSocket protocol. This client does not currently support the
permessage-deflate extension from
[RFC 7692](https://tools.ietf.org/html/rfc7692).

## Documentation

This project's documentation can be found at
[https://websocket-client.readthedocs.io/](https://websocket-client.readthedocs.io/)

## Contributing

Please see the [contribution guidelines](https://github.com/websocket-client/websocket-client/blob/master/CONTRIBUTING.md)

## Installation

You can use `pip install websocket-client` to install, or `pip install -e .`
to install from a local copy of the code. This module is tested on Python 3.10+.

There are several optional dependencies that can be installed to enable
specific websocket-client features.
- To install `python-socks` for proxy usage and `wsaccel` for a minor performance boost, use:
 `pip install websocket-client[optional]`
- To install `websockets` to run unit tests using the local echo server, use:
 `pip install websocket-client[test]`
- To install `Sphinx` and `sphinx_rtd_theme` to build project documentation, use:
 `pip install websocket-client[docs]`

While not a strict dependency, [rel](https://github.com/bubbleboy14/registeredeventlistener)
can run multiple `WebSocketApp` instances in one event loop. Install rel with `pip install rel`.
It is not required for automatic reconnection with the built-in dispatcher.

Footnote: Some shells, such as zsh, require you to escape the `[` and `]` characters with a `\`.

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
import websocket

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
from websocket import create_connection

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
