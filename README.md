# synthline_daemons

Messaging daemons in one multicall binary, `synthline-messaging`, which
carries the Signal, Telegram-user and WhatsApp daemons. Clients talk to it
over a Unix-domain socket.

## Crates

| crate | license | what it is |
| --- | --- | --- |
| `messaging_daemons` | AGPL-3.0-or-later | `synthline-messaging` binary, bundles the three daemons |
| `messaging_signal` | AGPL-3.0-or-later | Signal backend on presage |
| `messaging_telegram_user` | MIT OR Apache-2.0 | MTProto user-flavor Telegram backend (grammers) |
| `messaging_whatsapp` | MIT | WhatsApp Web backend (whatsapp-rust) |
| `messaging_protocol` | MIT | wire-protocol types |
| `messaging_python` | MIT | PyO3 extension module `synthline_daemons` |
| `messaging_log` | AGPL-3.0-or-later | shared tracing setup for the daemons |

The repository as a whole is distributed under AGPL-3.0-or-later (see
`LICENSE`), because `messaging_daemons` links `messaging_signal`.
`messaging_protocol` stays MIT so other code can depend on the wire types.

## Build

    cargo build --release -p messaging_daemons

## Python module

`messaging_python` builds a CPython extension module named
`synthline_daemons` (abi3, Python 3.9+), using the same protocol crate as
the Rust clients:

    cargo build --release -p messaging_python
    cp target/release/libsynthline_daemons.so synthline_daemons.abi3.so

Put `synthline_daemons.abi3.so` on `PYTHONPATH` and import it:

```python
import synthline_daemons as sd

with sd.Client("/path/to/daemon.sock", timeout=30.0) as client:
    print(client.ping())
    sent = client.send_text("chat-id", "hello")
    event = client.recv(timeout=5.0)
```

- `Client(socket_path, timeout=30.0)` is a blocking client over the
  daemon's Unix socket. Requests release the GIL while waiting.
- `call(name, args=None, timeout=None)` sends any protocol request by name
  and returns its `result`; `call_raw(...)` returns the whole reply dict
  (`id`, `ok`, `error`, `result`, `chat_push`, `connection_push`). Errors
  from the daemon raise `DaemonError`; malformed requests raise
  `ValueError`.
- Typed methods cover the common requests: `ping`, `send_text`,
  `send_media`, `edit_text`, `delete`, `list_groups`, `create_group`,
  `join_group`, `quit_group`, `send_reaction`, `create_poll`, `vote_poll`,
  `terminate_poll`, `send_receipt`, `set_profile`, `get_profile`,
  `list_users`, `lookup_username`, `signal_link`, `submit_captcha`.
- `recv(timeout=None)` and `poll()` return queued pushes as dicts:
  `{"type": "chat_push" | "connection_push", "kind": "<variant>",
  "data": {...}}`, plus `{"type": "error", "error": "..."}`, and
  `{"type": "disconnected", "error": "..."}` when the socket closes.
- `extract_mentions(text)` converts `<mention user="ID"/>` tags to U+FFFC
  placeholders and returns `(text, spans)` for `send_text(mention_spans=...)`.
- Module constants: `PROTOCOL_VERSION`, `MENTION_PLACEHOLDER`.

## Examples

`crates/messaging_python/examples/` has a sync and an async echo bot. Each
connects to the daemon sockets given on the command line (for example the
Signal and Telegram daemons), pings each backend, and echoes every live
inbound text message back to its chat:

    python3 crates/messaging_python/examples/echo_sync.py /path/to/signal.sock /path/to/telegram.sock
    python3 crates/messaging_python/examples/echo_async.py /path/to/signal.sock /path/to/telegram.sock

`echo_sync.py` uses the blocking `Client` with one thread per backend;
`echo_async.py` uses `AsyncClient` with one asyncio task per backend.

## Signal forks

The Signal stack is built from two forks, both rebased on upstream:

- <https://github.com/s3bk/presage> (branch `avatar-upload`)
- <https://github.com/s3bk/libsignal-service-rs> (branch `avatar-upload`)

The workspace pins them in `Cargo.lock`.
