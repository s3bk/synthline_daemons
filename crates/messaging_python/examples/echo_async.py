#!/usr/bin/env python3
"""Echo bot with the asyncio client: one task per backend.

Connects to the daemon sockets named on the command line (for example the
Signal and Telegram daemons) with AsyncClient, prints what each answers to
ping(), then echoes every live inbound text message back to the chat it came
from.

    python3 echo_async.py /path/to/signal.sock /path/to/telegram.sock
"""
import argparse
import asyncio
import sys

import synthline_daemons as sd


def echo_data(event):
    """Return the inbound data if this event is a message worth echoing."""
    if event.get("type") != "chat_push" or event.get("kind") != "inbound":
        return None
    data = event["data"]
    if data.get("from_me"):
        return None  # our own outbound coming back (WhatsApp linked device)
    if data.get("backlog"):
        return None  # caught-up replay from while no client was connected
    if not data.get("text"):
        return None  # attachment-only inbound, nothing to echo
    return data


async def echo_loop(name, client):
    while True:
        try:
            event = await client.recv(timeout=1.0)
        except sd.DaemonError as err:
            print(f"[{name}] recv failed: {err}", file=sys.stderr, flush=True)
            return
        if event is None:
            continue
        kind = event.get("type")
        if kind == "disconnected":
            print(f"[{name}] disconnected: {event.get('error')}", flush=True)
            return
        if kind == "error":
            print(f"[{name}] daemon error: {event.get('error')}", file=sys.stderr, flush=True)
            continue
        data = echo_data(event)
        if data is None:
            continue
        chat = data["chat"]
        try:
            sent = await client.send_text(chat, data["text"], reply_to=data.get("message_id"))
        except sd.DaemonError as err:
            print(f"[{name}] echo to {chat} failed: {err}", file=sys.stderr, flush=True)
            continue
        print(f"[{name}] echoed to {chat}: {sent['message_id']}", flush=True)


async def run(sockets):
    backends = []
    seen = {}
    for path in sockets:
        client = sd.AsyncClient(path)
        info = await client.ping()
        backend = str(info.get("backend") or "daemon")
        seen[backend] = seen.get(backend, 0) + 1
        name = backend if seen[backend] == 1 else f"{backend}#{seen[backend]}"
        backends.append((name, client))
        print(f"[{name}] connected on {path}: {info}", flush=True)
    try:
        await asyncio.gather(*(echo_loop(name, client) for name, client in backends))
    finally:
        for _, client in backends:
            client.close()


def main():
    parser = argparse.ArgumentParser(
        description="Echo bot (AsyncClient, one asyncio task per backend)."
    )
    parser.add_argument("sockets", nargs="+", metavar="SOCKET", help="daemon Unix socket path")
    args = parser.parse_args()

    try:
        asyncio.run(run(args.sockets))
    except KeyboardInterrupt:
        print("stopping", flush=True)


if __name__ == "__main__":
    main()
