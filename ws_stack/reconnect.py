"""Reconnecting upstream hop with a bounded, durable message queue.

A reconnect is treated as a brand new WebSocket: :func:`open_client_connection`
runs a fresh handshake and constructs new :class:`Deflater`/:class:`Inflater`
objects.  No zlib object, fragment buffer or dictionary from the previous
connection ever crosses the boundary.  Whole messages that were accepted but
not yet acknowledged live in a capped queue and are replayed in FIFO order.
"""

from __future__ import annotations

import asyncio
import contextlib

from .connection import Message, WsConnection, open_client_connection
from .limits import Limits, QueueDrained, WsProtocolError


class BoundedMessageQueue:
    """Whole-message FIFO bounded by entry count *and* total bytes."""

    def __init__(self, max_entries: int, max_bytes: int) -> None:
        self._max_entries = max_entries
        self._max_bytes = max_bytes
        self._items: asyncio.Queue[Message] = asyncio.Queue()
        self._bytes = 0
        self._condition = asyncio.Condition()
        self._closed = False

    async def put(self, message: Message) -> None:
        # Fast path: no lock/condition round-trips while there is headroom.
        if (
            not self._closed
            and self._items.qsize() < self._max_entries
            and self._bytes + len(message.data) <= self._max_bytes
        ):
            self._items.put_nowait(message)
            self._bytes += len(message.data)
            return
        async with self._condition:
            while (
                not self._closed
                and (
                    self._items.qsize() >= self._max_entries
                    or self._bytes + len(message.data) > self._max_bytes
                )
            ):
                await self._condition.wait()
            if self._closed:
                raise QueueDrained("reconnect queue closed")
            await self._items.put(message)
            self._bytes += len(message.data)
            self._condition.notify_all()

    async def get(self) -> Message:
        if not self._items.empty():
            message = self._items.get_nowait()
            self._items.task_done()
            self._bytes -= len(message.data)
            return message
        message = await self._items.get()
        async with self._condition:
            self._bytes -= len(message.data)
            self._items.task_done()
            self._condition.notify_all()
        return message

    def drain_for_replay(self) -> list[Message]:
        """Atomically take everything queued (still bounded by the caps)."""
        items: list[Message] = []
        while not self._items.empty():
            message = self._items.get_nowait()
            self._items.task_done()
            self._bytes -= len(message.data)
            items.append(message)
        return items

    def close(self) -> None:
        self._closed = True

    async def aclose(self) -> None:
        async with self._condition:
            self._closed = True
            self.drain_for_replay()
            self._condition.notify_all()

    @property
    def buffered_bytes(self) -> int:
        return self._bytes

    @property
    def qsize(self) -> int:
        return self._items.qsize()


class ReconnectingUpstream:
    """Maintains one upstream hop, recreating it (and its codecs) on failure."""

    def __init__(
        self,
        host: str,
        port: int,
        *,
        path: str = "/",
        limits: Limits | None = None,
        max_reconnect_attempts: int = 5,
        backoff_start: float = 0.05,
        backoff_max: float = 0.5,
        connect_timeout: float = 2.0,
        clock=asyncio.sleep,
    ) -> None:
        self._host = host
        self._port = port
        self._path = path
        self._limits = limits or Limits()
        self._max_attempts = max_reconnect_attempts
        self._backoff_start = backoff_start
        self._backoff_max = backoff_max
        self._connect_timeout = connect_timeout
        self._sleep = clock
        self.queue = BoundedMessageQueue(
            self._limits.reconnect_entries, self._limits.reconnect_bytes
        )
        self._conn: WsConnection | None = None
        self._read_task: asyncio.Task | None = None
        self._generation = 0
        self._stop = asyncio.Event()
        self._connected = asyncio.Event()
        self._dropped = asyncio.Event()
        self._send_task: asyncio.Task | None = None
        self._supervise_task: asyncio.Task | None = None

    @property
    def generation(self) -> int:
        """Number of distinct upstream connections ever established."""
        return self._generation

    def update_endpoint(self, host: str, port: int, path: str = "/") -> None:
        """Service-discovery hook used during a rolling restart.

        The next (re)connect dials the new endpoint and still builds a brand
        new compression context; no state is migrated from the old hop.
        """
        self._host = host
        self._port = port
        self._path = path

    @property
    def connection(self) -> WsConnection | None:
        return self._conn

    async def wait_connected(self) -> None:
        while not self._connected.is_set() and not self._stop.is_set():
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._connected.wait(), timeout=0.1)

    def codec_generations(self) -> list[int]:
        """Deflater/Inflater generation ids of the live hop (fresh per conn)."""
        conn = self._conn
        if conn is None:
            return []
        writer_codec = conn.ws_writer.deflater
        reader_codec = conn.pump.inflater
        return [
            writer_codec.generation if writer_codec else -1,
            reader_codec.generation if reader_codec else -1,
        ]

    def codec_identities(self) -> tuple[int, int] | None:
        """Object ids of the live hop's codecs; change on every reconnect."""
        conn = self._conn
        if conn is None:
            return None
        writer_codec = conn.ws_writer.deflater
        reader_codec = conn.pump.inflater
        return (
            id(writer_codec) if writer_codec is not None else 0,
            id(reader_codec) if reader_codec is not None else 0,
        )

    async def start(self) -> None:
        await self._establish_initial()
        self._supervise_task = asyncio.create_task(
            self._supervise(), name="upstream-supervise"
        )
        self._send_task = asyncio.create_task(self._send_loop(), name="upstream-send")

    async def _establish_initial(self) -> None:
        try:
            await asyncio.wait_for(self._connect(), timeout=self._connect_timeout)
        except asyncio.TimeoutError as exc:
            raise ConnectionError("upstream unavailable within connect timeout") from exc

    async def _connect(self) -> None:
        conn = await open_client_connection(
            self._host, self._port, path=self._path, limits=self._limits
        )
        self._conn = conn
        self._generation += 1
        self._dropped.clear()
        # Each physical hop owns its own read pump; it dies with the hop and a
        # reconnect builds a brand new pump bound to brand new codec objects.
        self._read_task = asyncio.create_task(
            self._read_until_drop(conn), name=f"upstream-read-gen{self._generation}"
        )
        self._connected.set()

    async def _read_until_drop(self, conn: WsConnection) -> None:
        try:
            await conn.pump.run()
        except (
            EOFError,
            ConnectionError,
            WsProtocolError,
            QueueDrained,
            asyncio.CancelledError,
        ):
            # Expected on drop/cancel; handling here consumes the exception so
            # asyncio never reports an un-retrieved task failure.
            pass
        finally:
            if self._conn is conn and not self._stop.is_set():
                self._dropped.set()
                self._connected.clear()

    async def _supervise(self) -> None:
        """Re-establish the hop independently of whether data is flowing."""
        backoff = self._backoff_start
        while not self._stop.is_set():
            if not self._dropped.is_set():
                await asyncio.sleep(0.02)
                continue
            await self._fail_connection(ConnectionError("supervisor detected drop"))
            recovered = False
            for _attempt in range(self._max_attempts):
                if self._stop.is_set():
                    return
                await self._sleep(backoff)
                try:
                    await asyncio.wait_for(
                        self._connect(), timeout=self._connect_timeout
                    )
                    recovered = True
                    backoff = self._backoff_start
                    break
                except (OSError, asyncio.TimeoutError):
                    backoff = min(backoff * 2, self._backoff_max)
            if not recovered:
                self.queue.close()
                return

    async def _send_loop(self) -> None:
        while not self._stop.is_set():
            try:
                message = await self.queue.get()
            except QueueDrained:
                return
            # Park until the supervisor provides a live hop; never send on a
            # stale connection or reuse its compression dictionary.
            await self.wait_connected()
            if self._stop.is_set() or self._conn is None:
                await self.queue.put(message)
                return
            try:
                await self._conn.send(message)
            except (ConnectionError, RuntimeError, EOFError):
                # Re-queue first so an accepted message is never silently lost,
                # then flag the drop for the supervisor to rebuild fresh state.
                self._dropped.set()
                self._connected.clear()
                await self.queue.put(message)

    async def _fail_connection(self, exc: BaseException) -> None:
        self._connected.clear()
        self._dropped.clear()
        conn = self._conn
        self._conn = None
        read_task = self._read_task
        self._read_task = None
        if read_task is not None:
            read_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await read_task
        if conn is not None:
            conn.mark_closed()
            with contextlib.suppress(Exception):
                await conn.aclose(1011, "reconnecting")

    async def submit(self, message: Message) -> None:
        """Accept a whole message; blocks under backpressure, never half ones."""
        await self.queue.put(message)

    async def send_direct(self, message: Message) -> None:
        """Fast path for a healthy hop: send without a queue hand-off.

        If the hop is down (rolling restart / reconnect), fall back to the
        bounded durable queue so an accepted whole message is never lost and
        backpressure still propagates.  Only fully assembled messages reach
        here, so no half message is ever buffered.
        """
        if self._dropped.is_set() or self._conn is None:
            await self.queue.put(message)
            return
        try:
            assert self._conn is not None
            await self._conn.send(message)
        except (ConnectionError, RuntimeError, EOFError):
            self._dropped.set()
            self._connected.clear()
            await self.queue.put(message)

    async def get_message(self) -> Message:
        """Event-driven read of the *current* live hop's inbound queue.

        No polling: when the hop drops, the supervisor cancels any waiter via
        the connection's closed sink and re-establishes a fresh hop, after
        which this resumes against the new connection's queue.
        """
        while not self._stop.is_set():
            await self.wait_connected()
            conn = self._conn
            if conn is None:
                continue
            try:
                return await conn.inbound.get()
            except QueueDrained:
                # That hop went away; loop and pick up the replacement.
                if self._stop.is_set():
                    raise
                await asyncio.sleep(0)

    async def stop(self) -> None:
        self._stop.set()
        self._connected.set()
        await self.queue.aclose()
        if self._send_task is not None:
            self._send_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._send_task
        if self._supervise_task is not None:
            self._supervise_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._supervise_task
        if self._read_task is not None:
            self._read_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._read_task
        if self._conn is not None:
            with contextlib.suppress(Exception):
                await self._conn.aclose(1001, "shutting down")

    # Exposed for tests that need to simulate an abrupt drop.
    async def simulate_drop(self) -> None:
        # Mark the hop dead; the supervisor tears it down and rebuilds fresh.
        self._connected.clear()
        self._dropped.set()
        # Actually sever the transport so the peer observes EOF and releases
        # its half of the session (otherwise the old hop lingers server-side).
        conn = self._conn
        if conn is not None:
            transport = conn._writer.transport
            if transport is not None:
                transport.abort()
