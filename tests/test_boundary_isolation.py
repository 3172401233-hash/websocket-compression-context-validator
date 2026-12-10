"""Adversarial tests for the exact bug class in the task brief.

Layer 2 recompresses messages while layer 1 must never compute boundaries from
stale frames, and one tenant's bytes must never be concatenated onto another
tenant's message.  These tests drive fragmented, compressed frames through the
real reassembly path and assert strict per-message, per-tenant boundaries.
"""

from __future__ import annotations

import asyncio
import contextlib

import pytest

from ws_stack.connection import BoundedSink, Message, MessagePump
from ws_stack.frames import BINARY, CONT, TEXT, Frame, encode_frame
from ws_stack.limits import Limits, WsProtocolError
from ws_stack.permessage_deflate import Deflater, Inflater, PmceParams

from .harness import async_test, unique_payload


def _compressed_fragments(
    deflater: Deflater, payload: bytes, fragment_size: int
) -> list[Frame]:
    compressed = deflater.compress_message(payload)
    frames: list[Frame] = []
    view = memoryview(compressed)
    first = True
    while view:
        chunk = bytes(view[:fragment_size])
        view = view[fragment_size:]
        frames.append(
            Frame(
                fin=not view,
                opcode=BINARY if first else CONT,
                payload=chunk,
                rsv1=first,
            )
        )
        first = False
    return frames


@async_test
async def test_compressed_fragments_reassemble_to_exact_message():
    sink = BoundedSink(16, 1 << 20)
    reader = asyncio.StreamReader()
    inflater = Inflater()
    pump = MessagePump(
        reader,
        sink,
        PmceParams(enabled=True),
        Limits(max_message_bytes=1 << 20, max_frame_bytes=256),
        on_control=lambda _frame: asyncio.sleep(0),
    )
    # Reuse the pump's own inflater so the dictionary takeover matches.
    pump._inflater = inflater
    task = asyncio.create_task(pump.run())

    deflater = Deflater()
    payload = unique_payload(5_000, seed=3)
    for frame in _compressed_fragments(deflater, payload, fragment_size=137):
        reader.feed_data(encode_frame(frame, mask=False))

    message = await asyncio.wait_for(sink.get(), timeout=2)
    assert isinstance(message, Message)
    assert message.opcode == BINARY
    assert message.data == payload

    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task


@async_test
async def test_two_tenants_messages_never_splice_under_interleaving():
    # Two independent pumps (two tenants) on independent codecs.  Even though
    # their frames are interleaved on the wire schedule, each sink only ever
    # yields that tenant's complete, correctly-typed messages.
    tenants = []
    for tenant_id in range(2):
        sink = BoundedSink(32, 1 << 20)
        reader = asyncio.StreamReader()
        pump = MessagePump(
            reader,
            sink,
            PmceParams(enabled=True),
            Limits(),
            on_control=lambda _frame: asyncio.sleep(0),
        )
        task = asyncio.create_task(pump.run())
        tenants.append((reader, sink, Deflater(), pump._inflater, task))

    payloads = [
        unique_payload(3_000, seed=100),
        unique_payload(3_000, seed=200),
    ]
    fragment_sets = [
        _compressed_fragments(tenants[0][2], payloads[0], 200),
        _compressed_fragments(tenants[1][2], payloads[1], 250),
    ]

    # Interleave fragment delivery round-robin, one frame at a time.
    max_len = max(len(fragment_sets[0]), len(fragment_sets[1]))
    for index in range(max_len):
        for tenant_id in (0, 1):
            if index < len(fragment_sets[tenant_id]):
                reader = tenants[tenant_id][0]
                reader.feed_data(
                    encode_frame(fragment_sets[tenant_id][index], mask=False)
                )
        await asyncio.sleep(0)

    for tenant_id in range(2):
        _reader, sink, _deflater, _inflater, task = tenants[tenant_id]
        message = await asyncio.wait_for(sink.get(), timeout=2)
        assert message.data == payloads[tenant_id]
        assert len(message.data) == len(payloads[tenant_id])
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


@async_test
async def test_rsv1_on_continuation_frame_is_rejected():
    # If a recompressing middlebox mis-set RSV1 on a continuation frame, the
    # boundary/extension state is corrupt and must be refused, not spliced.
    reader = asyncio.StreamReader()
    pump = MessagePump(
        reader,
        BoundedSink(8, 4096),
        PmceParams(enabled=True),
        Limits(),
        on_control=lambda _frame: asyncio.sleep(0),
    )
    reader.feed_data(encode_frame(Frame(False, TEXT, b"ab"), mask=False))
    reader.feed_data(
        encode_frame(Frame(True, CONT, b"cd", rsv1=True), mask=False)
    )
    with pytest.raises(WsProtocolError):
        await pump.run()
