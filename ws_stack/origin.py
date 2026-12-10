"""Minimal permessage-deflate echo origin used by the validation harness."""

from __future__ import annotations

import asyncio
import contextlib

from .connection import WsConnection, accept_server_connection
from .limits import Limits, QueueDrained, WsProtocolError


async def echo_handler(reader, writer, *, limits: Limits | None = None) -> None:
    connection: WsConnection | None = None
    pump_task: asyncio.Task | None = None
    try:
        connection, _ = await accept_server_connection(reader, writer, limits=limits)
        pump_task = asyncio.create_task(connection.pump.run(), name="origin-pump")
        while True:
            message = await connection.inbound.get()
            await connection.send(message)
    except (
        EOFError,
        ConnectionError,
        WsProtocolError,
        QueueDrained,
        asyncio.IncompleteReadError,
    ):
        pass
    finally:
        if pump_task is not None:
            pump_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await pump_task
        if connection is not None:
            with contextlib.suppress(Exception):
                await connection.aclose(1000, "bye")
        with contextlib.suppress(Exception):
            writer.close()
            await writer.wait_closed()


class EchoOrigin:
    def __init__(self, *, limits: Limits | None = None) -> None:
        self._limits = limits or Limits()
        self._server: asyncio.AbstractServer | None = None
        self._handlers: set[asyncio.Task] = set()

    async def start(self, host: str = "127.0.0.1", port: int = 0) -> tuple[str, int]:
        async def _spawn(reader, writer) -> None:
            task = asyncio.create_task(
                echo_handler(reader, writer, limits=self._limits)
            )
            self._handlers.add(task)
            task.add_done_callback(self._handlers.discard)

        self._server = await asyncio.start_server(_spawn, host, port)
        return self._server.sockets[0].getsockname()[:2]

    async def stop(self) -> None:
        for task in list(self._handlers):
            task.cancel()
        for task in list(self._handlers):
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await asyncio.wait_for(asyncio.shield(task), timeout=1.0)
        if self._server is not None:
            self._server.close()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(self._server.wait_closed(), timeout=2.0)
