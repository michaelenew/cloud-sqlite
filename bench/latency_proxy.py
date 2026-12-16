"""A TCP proxy that adds a fixed delay to every HTTP request.

Usage: python3 latency_proxy.py LISTEN_PORT TARGET_HOST:PORT DELAY_MS

Object storage costs roughly 10-30 ms per request, however small. The local
S3 emulator answers in about a millisecond, so this proxy sits in front of
it and holds each new request for DELAY_MS before passing it on. A request
is "new" when the client sends after the server has answered (or first on a
connection); the rest of a large upload is not delayed again. Both systems
being compared go through the same proxy.
"""

import asyncio
import sys


async def pump(reader, writer, on_chunk=None):
    try:
        while True:
            data = await reader.read(1 << 16)
            if not data:
                break
            if on_chunk:
                await on_chunk()
            writer.write(data)
            await writer.drain()
    except (ConnectionResetError, BrokenPipeError):
        pass
    finally:
        try:
            writer.close()
        except Exception:
            pass


async def handle(client_r, client_w, host, port, delay):
    try:
        server_r, server_w = await asyncio.open_connection(host, port)
    except OSError:
        client_w.close()
        return
    state = {"new_request": True}

    async def before_request_chunk():
        if state["new_request"]:
            state["new_request"] = False
            await asyncio.sleep(delay)

    async def before_response_chunk():
        state["new_request"] = True

    await asyncio.gather(
        pump(client_r, server_w, before_request_chunk),
        pump(server_r, client_w, before_response_chunk),
    )


async def main():
    listen = int(sys.argv[1])
    host, port = sys.argv[2].split(":")
    delay = float(sys.argv[3]) / 1000.0
    srv = await asyncio.start_server(lambda r, w: handle(r, w, host, int(port), delay), "127.0.0.1", listen)
    async with srv:
        await srv.serve_forever()


asyncio.run(main())
