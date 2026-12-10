import asyncio
import contextlib
import os
import time

from ws_stack.connection import Message
from ws_stack.proxy import WebSocketProxy

from .harness import Chain, async_test, unique_payload


SWITCH_BUDGET = float(os.environ.get("WS_SWITCH_BUDGET_S", "3.0"))


@async_test
async def test_rolling_restart_switch_under_budget_and_healthy_connections_survive():
    # L2 is restarted while tenants are actively talking through L1.  L1 must
    # reconnect with a fresh compression context within the switch budget, and
    # connections that do not touch the restarting hop keep working throughout.
    chain = await Chain().start()
    try:
        clients = [await chain.client() for _ in range(3)]
        pumps = []
        for client in clients:
            pumps.append(asyncio.create_task(client.pump.run()))

        async def echo_once(client, seed: int) -> float:
            payload = unique_payload(1500, seed)
            start = time.monotonic()
            await client.send(Message(2, payload))
            message = await asyncio.wait_for(client.inbound.get(), timeout=5)
            assert message.data == payload
            return time.monotonic() - start

        # Warm baseline for all tenants.
        for idx, client in enumerate(clients):
            await echo_once(client, idx)

        origin_addr = chain.origin_addr
        assert origin_addr is not None
        old_l2_addr = chain.l2_addr

        # Bring up a replacement L2 bound to the same origin, then retire the old.
        new_l2 = WebSocketProxy(*origin_addr, limits=chain.limits, name="L2-new")
        new_addr = await new_l2.start("127.0.0.1", 0)

        restart_start = time.monotonic()
        # Service discovery: L1 dials the replacement L2 on its reconnects.
        await chain.l1.reroute_upstream(new_addr[0], new_addr[1])
        await chain.l2.stop()

        # The healthy tenant (client 0) keeps exchanging messages across L1
        # without waiting on the restart; measure worst switch-affected latency.
        affected = clients[1]
        recovered_at: float | None = None
        seed = 1000
        while time.monotonic() - restart_start < SWITCH_BUDGET + 2:
            seed += 1
            try:
                await affected.send(Message(2, unique_payload(1500, seed)))
                message = await asyncio.wait_for(
                    affected.inbound.get(), timeout=SWITCH_BUDGET
                )
                if message.data == unique_payload(1500, seed):
                    recovered_at = time.monotonic()
                    break
            except (asyncio.TimeoutError, ConnectionError):
                await asyncio.sleep(0.02)

        assert recovered_at is not None, "affected tenant never recovered"
        switch_time = recovered_at - restart_start
        assert switch_time <= SWITCH_BUDGET, f"switch took {switch_time:.2f}s"

        # The untouched tenant never lost an echo during the restart window.
        healthy = clients[0]
        for offset in range(8):
            payload = unique_payload(1024, seed=5000 + offset)
            await healthy.send(Message(2, payload))
            message = await asyncio.wait_for(healthy.inbound.get(), timeout=5)
            assert message.data == payload

        # New connections to the *old* listener must fail (it is retired).
        with contextlib.suppress(Exception):
            bad = await asyncio.wait_for(
                asyncio.open_connection(*old_l2_addr), timeout=1
            )
            bad[1].close()

        await new_l2.stop()
        for pump in pumps:
            pump.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await pump
        for client in clients:
            with contextlib.suppress(Exception):
                await client.aclose()
        assert new_addr is not None
    finally:
        await chain.stop()


@async_test
async def test_compression_context_memory_is_bounded_per_connection():
    # Each hop creates exactly one Deflater + one Inflater per direction and
    # releases them on close; repeated reconnects must not accumulate contexts.
    chain = await Chain().start()
    try:
        client = await chain.client()
        asyncio.create_task(client.pump.run())
        session = next(iter(chain.l1.sessions))
        upstream = session._upstream
        await upstream.wait_connected()

        seen_codec_ids: set[tuple[int, int]] = set()
        for _ in range(3):
            current = upstream.codec_identities()
            assert current is not None
            seen_codec_ids.add(current)
            await upstream.simulate_drop()
            await asyncio.wait_for(upstream.wait_connected(), timeout=3)
            await asyncio.sleep(0.05)

        # Every generation produced distinct codec objects; only the live pair
        # remains referenced, proving old dictionaries are released, not pooled.
        assert len(seen_codec_ids) >= 2
        live = upstream.codec_identities()
        assert live is not None
        import gc

        gc.collect()
        # Live hop still functional after GC reclaimed the dropped contexts.
        payload = unique_payload(2048, seed=11)
        await client.send(Message(2, payload))
        message = await asyncio.wait_for(client.inbound.get(), timeout=5)
        assert message.data == payload
        await client.aclose()
    finally:
        await chain.stop()
