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
| `messaging_log` | AGPL-3.0-or-later | shared tracing setup for the daemons |

The repository as a whole is distributed under AGPL-3.0-or-later (see
`LICENSE`), because `messaging_daemons` links `messaging_signal`.
`messaging_protocol` stays MIT so other code can depend on the wire types.

## Build

    cargo build --release -p messaging_daemons

## Signal forks

The Signal stack is built from two forks, both rebased on upstream:

- <https://github.com/s3bk/presage> (branch `avatar-upload`)
- <https://github.com/s3bk/libsignal-service-rs> (branch `avatar-upload`)

The workspace pins them in `Cargo.lock`.
