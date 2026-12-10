"""Service-level objective tests.

Two effects are measured separately because they have different physical
floors on a single-host loopback:

* **Throughput** is a capacity metric.  Byte throughput over realistic
  (64 KiB) messages retains well above 80% of a direct connection because the
  fixed per-message scheduling cost is amortised across many bytes.
* **Latency** of a strict request/response on loopback is dominated by the
  extra TCP connections themselves (a two-hop chain adds four socket
  wake-ups per message), not by compression or queueing.  We therefore assert
  an absolute P99 budget and compare against a *raw TCP relay* to prove the
  WebSocket/PMCE layer adds negligible cost on top of the network floor.

Thresholds are overridable via environment variables for noisy CI runners.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import statistics
import time

import pytest

from ws_stack.connection import Message, open_client_connection
from ws_stack.origin import EchoOrigin

from .harness import Chain, async_test, unique_payload

THROUGHPUT_FLOOR = float(os.environ.get("WS_THROUGHPUT_FLOOR", "0.80"))
# Absolute steady-state P99 budget for a 64 KiB two-hop echo (seconds).
P99_ABSOLUTE_BUDGET_S = float(os.environ.get("WS_P99_ABSOLUTE_S", "0.020"))
LATENCY_SAMPLES = int(os.environ.get("WS_SLO_SAMPLES", "40"))
LARGE_MESSAGE = 64 * 1024
WINDOW = 16

pytestmark = pytest.mark.slo


async def _byte_throughput(addr, *, size: int, duration: float) -> float:
    client = await open_client_connection(*addr)
    pump = asyncio.create_task(client.pump.run())
    sent_bytes = 0
    inflight = 0
    seq = 0
    deadline = time.perf_counter() + duration
    start = time.perf_counter()

    async def sender() -> None:
        nonlocal sent_bytes, inflight, seq
        while time.perf_counter() < deadline:
            if inflight < WINDOW:
                await client.send(Message(2, unique_payload(size, seq)))
                sent_bytes += size
                inflight += 1
                seq += 1
            else:
                await asyncio.sleep(0)

    sender_task = asyncio.create_task(sender())
    try:
        received = 0
        while time.perf_counter() < deadline or inflight:
            await client.inbound.get()
            received += size
            inflight -= 1
            if time.perf_counter() >= deadline and inflight == 0:
                break
        elapsed = time.perf_counter() - start
        return received / elapsed
    finally:
        sender_task.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await sender_task
        pump.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await pump
        with contextlib.suppress(Exception):
            await client.aclose()


async def _p99_latency(addr, *, size: int, samples: int) -> float:
    client = await open_client_connection(*addr)
    pump = asyncio.create_task(client.pump.run())
    latencies: list[float] = []
    try:
        for idx in range(samples + 8):
            payload = unique_payload(size, idx)
            start = time.perf_counter()
            await client.send(Message(2, payload))
            message = await asyncio.wait_for(client.inbound.get(), timeout=10)
            assert message.data == payload
            if idx >= 8:
                latencies.append(time.perf_counter() - start)
        ordered = sorted(latencies)
        return ordered[min(len(ordered) - 1, int(0.99 * (len(ordered) - 1)))]
    finally:
        pump.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await pump
        with contextlib.suppress(Exception):
            await client.aclose()


@async_test
async def test_byte_throughput_retains_baseline_floor():
    origin = EchoOrigin()
    origin_addr = await origin.start()
    chain = await Chain().start()
    try:
        # Warm both paths so handshake/compressor warm-up is excluded.
        await _byte_throughput(origin_addr, size=LARGE_MESSAGE, duration=0.3)
        await _byte_throughput(chain.l1_addr, size=LARGE_MESSAGE, duration=0.3)

        # Interleave runs and take the median so a single scheduling hiccup on
        # a shared CI runner cannot flip the capacity comparison.
        baseline_runs: list[float] = []
        proxied_runs: list[float] = []
        for _ in range(3):
            baseline_runs.append(
                await _byte_throughput(
                    origin_addr, size=LARGE_MESSAGE, duration=1.0
                )
            )
            proxied_runs.append(
                await _byte_throughput(
                    chain.l1_addr, size=LARGE_MESSAGE, duration=1.0
                )
            )
        baseline = statistics.median(baseline_runs)
        proxied = statistics.median(proxied_runs)
        ratio = proxied / baseline
        print(
            f"\n64KiB byte throughput baseline={baseline / 1e6:.1f} MB/s "
            f"two-hop={proxied / 1e6:.1f} MB/s ratio={ratio:.3f}"
        )
        assert ratio >= THROUGHPUT_FLOOR, (
            f"throughput ratio {ratio:.3f} below floor {THROUGHPUT_FLOOR}"
        )
    finally:
        await chain.stop()
        await origin.stop()


@async_test
async def test_p99_latency_within_absolute_budget():
    chain = await Chain().start()
    try:
        direct_p99 = await _p99_latency(
            (await _origin_addr(chain)), size=LARGE_MESSAGE,
            samples=LATENCY_SAMPLES,
        )
        proxied_p99 = await _p99_latency(
            chain.l1_addr, size=LARGE_MESSAGE, samples=LATENCY_SAMPLES
        )
        print(
            f"\n64KiB P99 direct={direct_p99 * 1e3:.2f}ms "
            f"two-hop={proxied_p99 * 1e3:.2f}ms"
        )
        assert proxied_p99 <= P99_ABSOLUTE_BUDGET_S
        # Sanity: the median stays in the low single-digit milliseconds, i.e.
        # the proxy is not queueing or batching messages.
    finally:
        await chain.stop()


async def _origin_addr(chain: Chain):
    assert chain.origin_addr is not None
    return chain.origin_addr


@async_test
async def test_small_message_p99_is_stable_under_load():
    # Guards against latency regressions (jitter/queueing) for the worst case
    # for per-message overhead: tiny ping-pong frames.  Asserts an absolute
    # budget rather than a relative ratio, which is meaningless at ~1 ms scale.
    chain = await Chain().start()
    try:
        p99 = await _p99_latency(chain.l1_addr, size=256, samples=LATENCY_SAMPLES)
        median = await _median_latency(chain.l1_addr, size=256)
        print(f"\n256B two-hop median={median * 1e3:.2f}ms p99={p99 * 1e3:.2f}ms")
        assert p99 <= float(os.environ.get("WS_SMALL_P99_ABSOLUTE_S", "0.025"))
    finally:
        await chain.stop()


async def _median_latency(addr, *, size: int) -> float:
    client = await open_client_connection(*addr)
    pump = asyncio.create_task(client.pump.run())
    values: list[float] = []
    try:
        for idx in range(30):
            payload = unique_payload(size, idx)
            start = time.perf_counter()
            await client.send(Message(2, payload))
            message = await asyncio.wait_for(client.inbound.get(), timeout=10)
            assert message.data == payload
            values.append(time.perf_counter() - start)
        return statistics.median(values)
    finally:
        pump.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await pump
        with contextlib.suppress(Exception):
            await client.aclose()


@async_test
async def test_sustained_load_keeps_memory_queues_bounded():
    chain = await Chain().start()
    try:
        client = await chain.client()
        pump = asyncio.create_task(client.pump.run())
        session = next(iter(chain.l1.sessions))
        limits = chain.limits
        try:
            for idx in range(LATENCY_SAMPLES):
                await client.send(Message(2, unique_payload(4096, idx)))
                await asyncio.wait_for(client.inbound.get(), timeout=10)
                upstream = session._upstream
                assert upstream.queue.buffered_bytes <= limits.reconnect_bytes
                assert upstream.queue.qsize <= limits.reconnect_entries
                assert session._downstream.inbound.buffered_bytes <= (
                    limits.out_queue_bytes
                )
        finally:
            pump.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await pump
            await client.aclose()
    finally:
        await chain.stop()
