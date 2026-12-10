"""Shared async helpers: bring up origin + L2 + L1 and drive clients."""

from __future__ import annotations

import asyncio
import contextlib
import functools
import os

from ws_stack.connection import Message, WsConnection, open_client_connection
from ws_stack.limits import Limits
from ws_stack.origin import EchoOrigin
from ws_stack.proxy import WebSocketProxy


def async_test(func):
    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        return asyncio.run(func(*args, **kwargs))

    return wrapper


class Chain:
    """origin <- L2 <- L1 <- clients, each hop with its own PMCE context."""

    def __init__(self, limits: Limits | None = None) -> None:
        self.limits = limits or Limits()
        self.origin = EchoOrigin(limits=self.limits)
        self.l2 = WebSocketProxy.__new__(WebSocketProxy)  # replaced in start
        self.l1 = WebSocketProxy.__new__(WebSocketProxy)
        self.origin_addr: tuple[str, int] | None = None
        self.l2_addr: tuple[str, int] | None = None
        self.l1_addr: tuple[str, int] | None = None

    async def start(self) -> "Chain":
        self.origin_addr = await self.origin.start()
        self.l2 = WebSocketProxy(
            *self.origin_addr, limits=self.limits, name="L2"
        )
        self.l2_addr = await self.l2.start("127.0.0.1", 0)
        self.l1 = WebSocketProxy(*self.l2_addr, limits=self.limits, name="L1")
        self.l1_addr = await self.l1.start("127.0.0.1", 0)
        return self

    async def client(self) -> WsConnection:
        assert self.l1_addr is not None
        return await open_client_connection(
            self.l1_addr[0], self.l1_addr[1], limits=self.limits
        )

    async def stop(self) -> None:
        with contextlib.suppress(Exception):
            await self.l1.stop()
        with contextlib.suppress(Exception):
            await self.l2.stop()
        await self.origin.stop()


async def pump(connection: WsConnection) -> asyncio.Task:
    return asyncio.create_task(connection.pump.run(), name="test-pump")


async def roundtrip(connection: WsConnection, payload: bytes) -> bytes:
    await connection.send(Message(2, payload))
    message = await connection.inbound.get()
    return message.data


def unique_payload(size: int, seed: int = 0) -> bytes:
    # Deterministic but compressible-ish mixed payload.
    return bytes(
        (((idx * 31 + seed) & 0xFF) ^ ((idx >> 3) & 0xFF)) & 0xFF
        for idx in range(size)
    )


def env_int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))
