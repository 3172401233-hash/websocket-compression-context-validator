import asyncio

import pytest

from ws_stack import frames as fm
from ws_stack.connection import BoundedSink, MessagePump, Message
from ws_stack.frames import BINARY, CONT, PING, TEXT, Frame, encode_frame
from ws_stack.limits import Limits, QueueDrained, WsProtocolError
from ws_stack.permessage_deflate import PmceParams

from .harness import async_test


@async_test
async def test_frame_roundtrip_masked_and_unmasked():
    for mask in (True, False):
        wire = encode_frame(Frame(True, TEXT, b"hello"), mask=mask)
        assert wire[0] & 0x80
        reader = asyncio.StreamReader()
        reader.feed_data(wire)
        reader.feed_eof()
        frame = await fm.read_frame(reader, Limits())
        assert frame.opcode == TEXT and frame.payload == b"hello"


@async_test
async def test_large_length_extension_roundtrip():
    payload = bytes(range(256)) * 300  # 76,800 bytes -> 16-bit length
    wire = encode_frame(Frame(True, BINARY, payload), mask=True)
    reader = asyncio.StreamReader()
    reader.feed_data(wire)
    reader.feed_eof()
    frame = await fm.read_frame(reader, Limits())
    assert frame.payload == payload


@async_test
async def test_frame_size_cap_is_enforced_before_read():
    limits = Limits(max_frame_bytes=64)
    wire = encode_frame(Frame(True, BINARY, b"x" * 128), mask=False)
    reader = asyncio.StreamReader()
    reader.feed_data(wire)
    with pytest.raises(WsProtocolError):
        await fm.read_frame(reader, limits)


@async_test
async def test_illegal_rsv_bits_rejected():
    limits = Limits()
    wire = encode_frame(
        Frame(True, TEXT, b"x", rsv2=True), mask=False
    )
    reader = asyncio.StreamReader()
    reader.feed_data(wire)
    pump = MessagePump(
        reader,
        BoundedSink(8, 4096),
        PmceParams(enabled=False),
        limits,
        on_control=lambda _frame: asyncio.sleep(0),
    )
    with pytest.raises(WsProtocolError):
        await pump.run()


@async_test
async def test_fragmented_message_delivered_only_on_fin():
    sink = BoundedSink(8, 4096)
    reader = asyncio.StreamReader()
    pump = MessagePump(
        reader,
        sink,
        PmceParams(enabled=False),
        Limits(),
        on_control=lambda _frame: asyncio.sleep(0),
    )
    task = asyncio.create_task(pump.run())
    for chunk, opcode, fin in [
        (b"foo", TEXT, False),
        (b"-bar", CONT, False),
        (b"-baz", CONT, True),
    ]:
        reader.feed_data(encode_frame(Frame(fin, opcode, chunk), mask=False))
        await asyncio.sleep(0)
        # Nothing is exposed until the FIN frame completes the message.
        if not fin:
            assert sink.qsize == 0

    message = await asyncio.wait_for(sink.get(), timeout=1)
    assert message == Message(TEXT, b"foo-bar-baz")

    reader.feed_eof()
    with pytest.raises(EOFError):
        await task


@async_test
async def test_continuation_without_start_is_rejected():
    reader = asyncio.StreamReader()
    pump = MessagePump(
        reader,
        BoundedSink(8, 4096),
        PmceParams(enabled=False),
        Limits(),
        on_control=lambda _frame: asyncio.sleep(0),
    )
    reader.feed_data(encode_frame(Frame(False, CONT, b"x"), mask=False))
    with pytest.raises(WsProtocolError):
        await pump.run()


@async_test
async def test_control_frame_cannot_be_fragmented():
    reader = asyncio.StreamReader()
    # FIN=0 on a PING is invalid regardless of payload.
    wire = bytes([0x09, 0x02]) + b"hi"
    reader.feed_data(wire)
    with pytest.raises(WsProtocolError):
        await fm.read_frame(reader, Limits())


@async_test
async def test_bounded_sink_blocks_on_byte_and_entry_caps():
    sink = BoundedSink(max_entries=16, max_bytes=10)
    await sink.put(b"abc")  # 3 bytes
    await sink.put(b"defg")  # 4 bytes -> 7 used

    # 7 + 5 > 10 (byte cap) -> put must park until space is freed.
    blocked = asyncio.create_task(sink.put(b"vwxyz"))
    await asyncio.sleep(0.01)
    assert not blocked.done()

    assert await sink.get() == b"abc"  # free 3 -> 4 used, room for 5
    await asyncio.wait_for(blocked, timeout=1)
    assert sink.buffered_bytes == 9  # defg(4) + vwxyz(5)
    assert sink.qsize == 2


@async_test
async def test_bounded_sink_close_drains_and_rejects_new_puts():
    sink = BoundedSink(4, 4096)
    await sink.put(b"abc")
    await sink.aclose()
    assert sink.qsize == 0 and sink.buffered_bytes == 0
    with pytest.raises(QueueDrained):
        await sink.put(b"nope")


@async_test
async def test_ping_is_answered_with_pong():
    reader = asyncio.StreamReader()
    seen: list[Frame] = []

    async def on_control(frame: Frame) -> None:
        seen.append(frame)

    pump = MessagePump(
        reader,
        BoundedSink(8, 4096),
        PmceParams(enabled=False),
        Limits(),
        on_control=on_control,
    )
    task = asyncio.create_task(pump.run())
    reader.feed_data(encode_frame(Frame(True, PING, b"ck"), mask=False))
    await asyncio.sleep(0)
    assert seen and seen[0].opcode == fm.PONG and seen[0].payload == b"ck"
    task.cancel()
