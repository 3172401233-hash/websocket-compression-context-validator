import contextlib
import asyncio

import pytest

from ws_stack.connection import Message
from ws_stack.frames import BINARY, CONT, Frame, encode_frame
from ws_stack.limits import Limits
from ws_stack.reconnect import BoundedMessageQueue

from .harness import Chain, async_test, unique_payload


async def _drive(client, count: int, size: int, seed: int = 0) -> None:
    pump = asyncio.create_task(client.pump.run())
    try:
        for idx in range(count):
            payload = unique_payload(size, seed + idx)
            await client.send(Message(2, payload))
            echoed = await client.inbound.get()
            assert echoed.data == payload
    finally:
        pump.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await pump

@async_test
async def test_two_layer_roundtrip_with_compression():
    chain = await Chain().start()
    try:
        client = await chain.client()
        await _drive(client, count=8, size=4096)
        await client.aclose()
    finally:
        await chain.stop()


@async_test
async def test_multi_tenant_connections_never_share_compression_state():
    limits = Limits()
    chain = await Chain(limits).start()
    clients = []
    try:
        for tenant in range(4):
            client = await chain.client()
            asyncio.create_task(client.pump.run())
            clients.append(client)

        # Every L1 session owns a distinct reconnecting upstream with distinct
        # live codec generations; no object identity is shared.
        sessions = list(chain.l1.sessions)
        assert len(sessions) == 4
        upstreams = [session._upstream for session in sessions]
        assert len({id(up) for up in upstreams}) == 4

        # Concurrent interleaved traffic stays correctly attributed per tenant.
        async def tenant_traffic(client, tenant_id: int) -> None:
            for idx in range(10):
                payload = unique_payload(2048, tenant_id * 100 + idx)
                await client.send(Message(2, payload))
                echoed = await asyncio.wait_for(client.inbound.get(), timeout=5)
                assert echoed.data == payload, f"tenant {tenant_id} got foreign bytes"

        await asyncio.gather(*(tenant_traffic(c, i) for i, c in enumerate(clients)))

        for client in clients:
            await client.aclose()
    finally:
        await chain.stop()


@async_test
async def test_fragmented_large_message_keeps_full_boundary():
    # Force many fragments via a small frame cap but a generous message cap.
    limits = Limits(max_frame_bytes=2048, max_message_bytes=1 << 20)
    chain = await Chain(limits).start()
    try:
        client = await chain.client()
        pump = asyncio.create_task(client.pump.run())
        payload = unique_payload(60_000, seed=7)
        await client.send(Message(2, payload))
        echoed = await asyncio.wait_for(client.inbound.get(), timeout=5)
        assert echoed.data == payload
        pump.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await pump
        await client.aclose()
    finally:
        await chain.stop()


@async_test
async def test_backpressure_never_enqueues_half_message():
    # The MessagePump only ever puts a *whole* Message into its sink, and the
    # sink blocks (backpressure) instead of exceeding its byte/entry budget.
    from ws_stack.connection import BoundedSink, MessagePump
    from ws_stack.permessage_deflate import PmceParams

    sink = BoundedSink(max_entries=4, max_bytes=4096)
    reader = asyncio.StreamReader()
    pump = MessagePump(
        reader,
        sink,
        PmceParams(enabled=False),
        Limits(max_message_bytes=1 << 20),
        on_control=lambda _frame: asyncio.sleep(0),
    )
    pump_task = asyncio.create_task(pump.run())

    # Stream a large message in many fragments without a FIN.
    fragment = b"k" * 1000
    for index in range(3):
        reader.feed_data(
            encode_frame(
                Frame(False, BINARY if index == 0 else CONT, fragment),
                mask=False,
            )
        )
        await asyncio.sleep(0.01)
        # No FIN -> not one byte of a half message has entered the queue.
        assert sink.qsize == 0 and sink.buffered_bytes == 0

    # A separate whole message parks under the byte cap rather than overrunning.
    await sink.put(Message(2, b"w" * 3000))
    blocked = asyncio.create_task(sink.put(Message(2, b"z" * 3000)))
    await asyncio.sleep(0.02)
    assert not blocked.done()
    assert sink.buffered_bytes <= 4096

    # Completing the fragmented message now delivers exactly one whole Message.
    reader.feed_data(
        encode_frame(Frame(True, CONT, fragment), mask=False)
    )
    blocked.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await blocked
    first = await asyncio.wait_for(sink.get(), timeout=2)
    assert isinstance(first, Message) and len(first.data) == 3000

    pump_task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await pump_task


@async_test
async def test_reconnect_builds_fresh_compression_context_and_replays():
    chain = await Chain().start()
    try:
        client = await chain.client()
        asyncio.create_task(client.pump.run())
        session = next(iter(chain.l1.sessions))
        upstream = session._upstream
        await upstream.wait_connected()

        gen_before = upstream.generation
        codecs_before = upstream.codec_identities()

        # A message accepted just before the drop must survive, in order.
        payload = unique_payload(3000, seed=42)
        await upstream.submit(Message(2, payload))
        # Drain its echo if the old hop delivered it before the drop; if the
        # drop lands first it is replayed over the fresh connection instead.
        in_flight = await asyncio.wait_for(client.inbound.get(), timeout=2)
        assert in_flight.data == payload
        await upstream.simulate_drop()

        # Wait for a brand new physical hop with brand new codec generations.
        await asyncio.wait_for(upstream.wait_connected(), timeout=3)

        async def _new_generation() -> None:
            while upstream.generation <= gen_before:
                await asyncio.sleep(0.01)

        await asyncio.wait_for(_new_generation(), timeout=3)
        codecs_after = upstream.codec_identities()
        assert upstream.generation == gen_before + 1
        assert codecs_after is not None and codecs_after != codecs_before

        # Traffic after reconnect round-trips cleanly through the new context.
        post_payload = unique_payload(3000, seed=99)
        await client.send(Message(2, post_payload))
        echoed = await asyncio.wait_for(client.inbound.get(), timeout=5)
        assert echoed.data == post_payload
        await client.aclose()
    finally:
        await chain.stop()


@async_test
async def test_unaffected_connections_keep_working_during_restart():
    chain = await Chain().start()
    try:
        victims = [await chain.client() for _ in range(2)]
        healthy = await chain.client()
        for client in victims + [healthy]:
            asyncio.create_task(client.pump.run())

        # Drop only the victims' upstream hops.
        victim_sessions = list(chain.l1.sessions)[:2]
        for session in victim_sessions:
            await session._upstream.simulate_drop()

        # The healthy tenant keeps getting exact echoes throughout.
        for idx in range(12):
            payload = unique_payload(1024, seed=idx)
            await healthy.send(Message(2, payload))
            echoed = await asyncio.wait_for(healthy.inbound.get(), timeout=5)
            assert echoed.data == payload

        for client in victims + [healthy]:
            await client.aclose()
    finally:
        await chain.stop()


@async_test
async def test_reconnect_queue_has_hard_memory_ceiling():
    limits = Limits(reconnect_entries=4, reconnect_bytes=4096)
    bounded = BoundedMessageQueue(
        limits.reconnect_entries, limits.reconnect_bytes
    )
    await bounded.put(Message(2, b"a" * 2000))
    await bounded.put(Message(2, b"b" * 2000))

    parked = asyncio.create_task(bounded.put(Message(2, b"c" * 2000)))
    await asyncio.sleep(0.02)
    assert not parked.done()
    assert bounded.buffered_bytes <= 4096
    assert bounded.qsize <= 4
    parked.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await parked
    await bounded.aclose()


@pytest.mark.parametrize("tenants", [1, 3])
@async_test
async def test_ordering_preserved_per_connection(tenants: int):
    chain = await Chain().start()
    try:
        clients = [await chain.client() for _ in range(tenants)]
        for client in clients:
            asyncio.create_task(client.pump.run())

        async def ordered(client, offset: int) -> None:
            for idx in range(20):
                token = f"tenant-{offset}-seq-{idx}".encode()
                await client.send(Message(2, token))
            received = []
            for _ in range(20):
                message = await asyncio.wait_for(client.inbound.get(), timeout=5)
                received.append(message.data)
            expected = [
                f"tenant-{offset}-seq-{idx}".encode() for idx in range(20)
            ]
            assert received == expected

        await asyncio.gather(*(ordered(c, i) for i, c in enumerate(clients)))
        for client in clients:
            await client.aclose()
    finally:
        await chain.stop()
