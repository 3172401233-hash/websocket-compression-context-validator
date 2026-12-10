"""Bounded WebSocket connection: reassembly, compression, backpressure.

Three independent buffers, each with a real cap:

* the *reassembly* buffer holds at most ``max_message_bytes`` of one message;
* the *outbound* queue holds at most ``out_queue_entries`` / ``out_queue_bytes``;
* the reconnect queue (see :mod:`reconnect`) bounds queued whole messages.

A half message is never enqueued: frame reading pauses (TCP backpressure) while
the outbound queue is full, and a fragmented message is only pushed once its
FIN frame has arrived and it has been integrity-checked.
"""

from __future__ import annotations

import asyncio
import contextlib
from dataclasses import dataclass

from . import frames as frame_mod
from .frames import BINARY, CLOSE, CONT, PING, PONG, TEXT, Frame
from .handshake import client_handshake, server_handshake
from .limits import Limits, QueueDrained, WsProtocolError
from .permessage_deflate import Deflater, Inflater, PmceParams


@dataclass(frozen=True)
class Message:
    opcode: int
    data: bytes


class BoundedSink:
    """Bounded byte queue.  ``put`` awaits instead of growing past the caps.

    Items may be raw ``bytes`` or :class:`Message`; byte accounting always
    measures the application payload, never the wrapper object.
    """

    @staticmethod
    def _size(item) -> int:
        return len(item.data) if isinstance(item, Message) else len(item)

    def __init__(self, max_entries: int, max_bytes: int) -> None:
        self._max_entries = max_entries
        self._max_bytes = max_bytes
        self._queue: asyncio.Queue = asyncio.Queue()
        self._bytes = 0
        self._closed = False
        # Separate, lock-free events: producers wait for headroom, consumers
        # wait for data.  Neither side ever blocks while holding a lock, so a
        # full queue can always be drained and an empty one always be filled.
        self._has_data = asyncio.Event()
        self._has_space = asyncio.Event()
        self._has_space.set()

    async def put(self, item) -> None:
        size = self._size(item)
        while not self._closed:
            if (
                self._queue.qsize() < self._max_entries
                and self._bytes + size <= self._max_bytes
            ):
                self._queue.put_nowait(item)
                self._bytes += size
                self._has_data.set()
                if (
                    self._queue.qsize() >= self._max_entries
                    or self._bytes + size > self._max_bytes
                ):
                    self._has_space.clear()
                return
            self._has_space.clear()
            await self._has_space.wait()
        raise QueueDrained("sink closed")

    async def get(self):
        while self._queue.empty() and not self._closed:
            self._has_data.clear()
            await self._has_data.wait()
        if self._closed and self._queue.empty():
            raise QueueDrained("sink closed while waiting for a message")
        item = self._queue.get_nowait()
        self._queue.task_done()
        self._bytes -= self._size(item)
        self._has_space.set()
        if not self._queue.empty():
            self._has_data.set()
        return item

    def close(self) -> None:
        # Synchronous best-effort for non-async teardown; prefer aclose().
        self._closed = True
        self._has_data.set()
        self._has_space.set()

    def close_nowait(self) -> None:
        """Synchronously mark closed and release blocked producers/consumers."""
        self._closed = True
        self._has_data.set()
        self._has_space.set()

    async def aclose(self) -> None:
        self._closed = True
        self._has_data.set()
        self._has_space.set()
        while not self._queue.empty():
            item = self._queue.get_nowait()
            self._queue.task_done()
            self._bytes -= self._size(item)

    @property
    def buffered_bytes(self) -> int:
        return self._bytes

    @property
    def qsize(self) -> int:
        return self._queue.qsize()

    @property
    def closed(self) -> bool:
        return self._closed


class MessagePump:
    """Reads frames, validates fragmentation, emits whole :class:`Message`s.

    Only fully assembled, decompressed messages reach ``sink``.  When the sink
    is full we stop reading, so TCP backpressure propagates all the way back
    rather than buffering half messages in this layer.
    """

    def __init__(
        self,
        reader: asyncio.StreamReader,
        sink: BoundedSink,
        params: PmceParams,
        limits: Limits,
        *,
        on_control,
        peer_label: str = "peer",
    ) -> None:
        self._reader = reader
        self._sink = sink
        self._params = params
        self._limits = limits
        self._on_control = on_control
        self._peer_label = peer_label
        self._inflater = (
            Inflater(params.window_bits, params.server_no_context_takeover)
            if params.enabled
            else None
        )
        self._fragments: list[bytes] = []
        self._fragment_opcode: int | None = None
        self._fragment_size = 0
        self._fragment_compressed = False

    @property
    def inflater(self) -> Inflater | None:
        return self._inflater

    async def run(self) -> None:
        while True:
            frame = await frame_mod.read_frame(self._reader, self._limits)
            if frame.rsv2 or frame.rsv3 or (
                frame.rsv1 and not (self._params.enabled and not frame.is_control)
            ):
                raise WsProtocolError("illegal RSV bits")
            if frame.is_control:
                await self._handle_control(frame)
                if frame.opcode == CLOSE:
                    return
                continue
            await self._handle_data(frame)

    async def _handle_control(self, frame: Frame) -> None:
        if frame.opcode == PING:
            await self._on_control(Frame(True, PONG, frame.payload))
        elif frame.opcode == PONG:
            await self._on_control(frame)
        elif frame.opcode == CLOSE:
            await self._on_control(frame)

    async def _handle_data(self, frame: Frame) -> None:
        if self._fragment_opcode is None:
            if frame.opcode == CONT:
                raise WsProtocolError("continuation without start frame")
            self._fragment_opcode = frame.opcode
            # RSV1 belongs to the whole message and rides only the first frame.
            self._fragment_compressed = frame.rsv1
        elif frame.opcode != CONT:
            raise WsProtocolError("new data frame before FIN of previous message")

        if frame.rsv1 and self._fragments:
            raise WsProtocolError("RSV1 only allowed on the first fragment")

        self._fragment_size += len(frame.payload)
        if self._fragment_size > self._limits.max_message_bytes:
            raise WsProtocolError(
                f"message exceeds {self._limits.max_message_bytes} bytes"
            )
        self._fragments.append(frame.payload)

        if not frame.fin:
            return

        opcode = self._fragment_opcode
        compressed = b"".join(self._fragments)
        self._fragments = []
        self._fragment_opcode = None
        self._fragment_size = 0
        compressed_flag = self._fragment_compressed
        self._fragment_compressed = False

        if compressed_flag and self._inflater is not None:
            data = self._inflater.decompress_message(
                compressed, self._limits.max_message_bytes
            )
        else:
            data = compressed
        # The whole, boundary-checked message crosses the queue in one put.
        await self._sink.put(Message(opcode, data))


class WsWriter:
    """Serialises whole messages, owns the outbound deflater and fragments."""

    def __init__(
        self,
        writer: asyncio.StreamWriter,
        params: PmceParams,
        limits: Limits,
        *,
        mask: bool,
    ) -> None:
        self._writer = writer
        self._params = params
        self._limits = limits
        self._mask = mask
        self._deflater = (
            Deflater(
                params.window_bits,
                params.client_no_context_takeover,
                level=limits.deflate_level,
            )
            if params.enabled
            else None
        )

    @property
    def deflater(self) -> Deflater | None:
        return self._deflater

    async def send_control(self, frame: Frame) -> None:
        await frame_mod.write_frame(self._writer, frame, mask=self._mask)

    async def send_message(self, message: Message) -> None:
        if message.opcode not in (TEXT, BINARY):
            raise WsProtocolError("only data messages go through send_message")
        payload = message.data
        compressed = False
        if self._deflater is not None:
            payload = self._deflater.compress_message(payload)
            compressed = True

        cap = self._limits.max_frame_bytes
        if len(payload) <= cap:
            await frame_mod.write_frame(
                self._writer,
                Frame(True, message.opcode, payload, rsv1=compressed),
                mask=self._mask,
            )
            return

        # Fragment at the (compressed) byte level; RSV1 only on the first frame.
        first = True
        view = memoryview(payload)
        while view:
            chunk = bytes(view[:cap])
            view = view[cap:]
            opcode = message.opcode if first else CONT
            await frame_mod.write_frame(
                self._writer,
                Frame(
                    fin=not view,
                    opcode=opcode,
                    payload=chunk,
                    rsv1=compressed and first,
                ),
                mask=self._mask,
            )
            first = False

    async def close(self, code: int = 1000, reason: str = "") -> None:
        with contextlib.suppress(ConnectionError, RuntimeError):
            await frame_mod.write_frame(
                self._writer,
                Frame(True, CLOSE, frame_mod.encode_close(code, reason)),
                mask=self._mask,
            )


class WsConnection:
    """One hop.  Codecs are created here and die here; nothing is shared."""

    def __init__(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        params: PmceParams,
        limits: Limits,
        *,
        mask: bool,
        on_control,
    ) -> None:
        self.reader = reader
        self._writer = writer
        self._limits = limits
        self._mask = mask
        self.inbound = BoundedSink(limits.out_queue_entries, limits.out_queue_bytes)
        self.ws_writer = WsWriter(writer, params, limits, mask=mask)
        self.pump = MessagePump(
            reader,
            self.inbound,
            params,
            limits,
            on_control=on_control,
        )
        self._closed = asyncio.Event()

    @property
    def closed(self) -> bool:
        return self._closed.is_set()

    async def send(self, message: Message) -> None:
        await self.ws_writer.send_message(message)

    def mark_closed(self) -> None:
        self._closed.set()
        # Wake any producer blocked on backpressure without awaiting here.
        self.inbound.close_nowait()

    async def aclose(self, code: int = 1000, reason: str = "") -> None:
        self.mark_closed()
        await self.ws_writer.close(code, reason)
        with contextlib.suppress(ConnectionError, RuntimeError):
            self._writer.close()
            await asyncio.wait_for(self._writer.wait_closed(), timeout=1.0)


async def open_client_connection(
    host: str, port: int, *, path: str = "/", limits: Limits | None = None
) -> WsConnection:
    limits = limits or Limits()
    reader, writer = await asyncio.open_connection(host, port)
    params = await client_handshake(reader, writer, path=path, host=host)
    # Control frames arriving on a pure client hop are answered in place.

    async def _answer(frame: Frame) -> None:
        await connection.ws_writer.send_control(frame)

    connection = WsConnection(
        reader, writer, params, limits, mask=True, on_control=_answer
    )
    return connection


async def accept_server_connection(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    *,
    limits: Limits | None = None,
) -> tuple[WsConnection, PmceParams]:
    limits = limits or Limits()
    params = await server_handshake(reader, writer)

    async def _answer(frame: Frame) -> None:
        await connection.ws_writer.send_control(frame)

    connection = WsConnection(
        reader, writer, params, limits, mask=False, on_control=_answer
    )
    return connection, params
