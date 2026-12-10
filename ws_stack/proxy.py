"""Two-layer WebSocket proxy.

Layer 1 (``L1``) terminates the tenant's WebSocket and opens a *new, separate*
WebSocket to layer 2 (``L2``), which in turn opens another new hop to the
origin.  Each hop negotiates its own permessage-deflate context; proxies never
pass compressed bytes through blindly and never share a dictionary.  The bug
class described in the task (old dictionary entering a new connection, and
frame boundaries computed against stale frames) is impossible because:

1. messages are fully reassembled and integrity-checked per hop;
2. every (re)connect builds fresh zlib objects via :mod:`reconnect`;
3. only whole, bounded messages cross the internal queues, in order.
"""

from __future__ import annotations
import asyncio
import contextlib

from .connection import WsConnection, accept_server_connection
from .limits import Limits, QueueDrained, WsProtocolError
from .reconnect import ReconnectingUpstream


class ProxySession:
    """One tenant connection mapped onto one reconnecting upstream hop."""

    def __init__(
        self,
        downstream: WsConnection,
        upstream: ReconnectingUpstream,
        limits: Limits,
        *,
        label: str,
    ) -> None:
        self._downstream = downstream
        self._upstream = upstream
        self._limits = limits
        self._label = label
        self._tasks: list[asyncio.Task] = []
        self._done = asyncio.Event()

    async def run(self) -> None:
        await self._upstream.start()
        self._tasks = [
            asyncio.create_task(
                self._downstream.pump.run(), name=f"{self._label}-read"
            ),
            asyncio.create_task(self._pump_down_to_up(), name=f"{self._label}-d2u"),
            asyncio.create_task(self._pump_up_to_down(), name=f"{self._label}-u2d"),
        ]
        try:
            await asyncio.gather(*self._tasks)
        except (QueueDrained, EOFError, ConnectionError, WsProtocolError):
            pass
        finally:
            await self._teardown()

    async def _pump_down_to_up(self) -> None:
        try:
            while True:
                message = await self._downstream.inbound.get()
                # Whole message only.  Healthy hop: inline send (no extra queue
                # hand-off); down hop: bounded durable queue preserves it.
                await self._upstream.send_direct(message)
        except (QueueDrained, EOFError, ConnectionError, WsProtocolError):
            self._done.set()

    async def _pump_up_to_down(self) -> None:
        try:
            while not self._done.is_set():
                message = await self._upstream.get_message()
                await self._downstream.send(message)
        except (QueueDrained, EOFError, ConnectionError, WsProtocolError):
            self._done.set()

    async def _teardown(self) -> None:
        self._done.set()
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await asyncio.wait_for(asyncio.shield(task), timeout=1.0)
        with contextlib.suppress(Exception):
            await asyncio.wait_for(self._upstream.stop(), timeout=2.0)
        with contextlib.suppress(Exception):
            await asyncio.wait_for(
                self._downstream.aclose(1001, "session ended"), timeout=1.0
            )


class WebSocketProxy:
    """A proxy instance.  Two of these form the L1/L2 chain."""

    def __init__(
        self,
        upstream_host: str,
        upstream_port: int,
        *,
        upstream_path: str = "/",
        limits: Limits | None = None,
        name: str = "proxy",
    ) -> None:
        self._upstream_host = upstream_host
        self._upstream_port = upstream_port
        self._upstream_path = upstream_path
        self._limits = limits or Limits()
        self._name = name
        self._server: asyncio.AbstractServer | None = None
        self._sessions: set[ProxySession] = set()
        self._stopping = asyncio.Event()

    async def start(self, host: str, port: int = 0) -> tuple[str, int]:
        self._server = await asyncio.start_server(
            self._handle_client, host, port
        )
        sock = self._server.sockets[0]
        return sock.getsockname()[:2]

    @property
    def sessions(self) -> set[ProxySession]:
        return self._sessions

    async def reroute_upstream(self, host: str, port: int, path: str = "/") -> None:
        """Point every live session at a new upstream instance and reconnect.

        Used during a rolling restart: each session updates its dial target,
        marks the current hop dropped, and lets the supervisor build a fresh
        connection (and fresh compression dictionaries) to the new endpoint.
        """
        for session in list(self._sessions):
            upstream = session._upstream
            upstream.update_endpoint(host, port, path)
            await upstream.simulate_drop()

    async def _handle_client(self, reader, writer) -> None:
        peer = writer.get_extra_info("peername")
        label = f"{self._name}-{peer}"
        try:
            downstream, _params = await accept_server_connection(
                reader, writer, limits=self._limits
            )
        except (WsProtocolError, EOFError):
            writer.close()
            return

        upstream = ReconnectingUpstream(
            self._upstream_host,
            self._upstream_port,
            path=self._upstream_path,
            limits=self._limits,
        )
        session = ProxySession(downstream, upstream, self._limits, label=label)
        self._sessions.add(session)
        try:
            await session.run()
        finally:
            self._sessions.discard(session)

    async def stop(self) -> None:
        """Rolling-restart hook: stop accepting; in-flight sessions wind down."""
        self._stopping.set()
        # Tear down in-flight sessions first; wait_closed() otherwise blocks
        # until the very client connections those sessions own are closed.
        for session in list(self._sessions):
            with contextlib.suppress(Exception):
                await asyncio.wait_for(session._teardown(), timeout=3.0)
        if self._server is not None:
            self._server.close()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(self._server.wait_closed(), timeout=2.0)
__all__ = ["ProxySession", "WebSocketProxy"]
