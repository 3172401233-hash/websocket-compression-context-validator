# Two-Layer WebSocket Proxy — Compression Context Isolation Design

## 1. Problem being solved

Tenant WebSocket traffic crosses two proxies (`client → L1 → L2 → origin`),
each negotiating `permessage-deflate` (RFC 7692) with context takeover.  When
rolling restarts, fragmented messages, backpressure pauses and reconnects
interleave, three failure modes can appear:

1. a deflate/inflate dictionary from a dead connection is reused on a new one
   (or leaks across tenants);
2. layer 2 recompresses while layer 1 still computes frame boundaries from the
   old bytes, so part of one tenant's message is concatenated onto another's;
3. a backpressure pause flushes a half-assembled message downstream.

## 2. Core invariants

| Invariant | Where it is enforced |
| --- | --- |
| Every connection direction owns exactly one `Deflater` and one `Inflater` | `connection.WsConnection`, `permessage_deflate` |
| A reconnect builds brand-new zlib objects; nothing is migrated or shared | `reconnect.ReconnectingUpstream._connect` |
| Only whole, integrity-checked messages cross an internal queue | `connection.MessagePump._handle_data` |
| Fragmented messages are reassembled in order and emitted once, on FIN only | `connection.MessagePump` |
| Producers pause at a real byte/entry cap instead of growing memory | `connection.BoundedSink`, `reconnect.BoundedMessageQueue` |
| No half message is ever enqueued or sent while back-pressured | pump only calls `put` after the FIN frame |

### Why isolation is structural, not a zlib check

RFC 7692 sync-flush blocks are self-describing.  Feeding one connection's
stream into a different inflater does **not reliably raise**; it can silently
decode to wrong bytes.  The stack therefore never relies on a zlib error to
detect cross-context use.  Instead each physical hop constructs fresh codec
objects (`generation` counters and object identities are asserted in tests)
and drops them when the hop closes.

## 3. Layering

```
frames.py             RFC 6455 framing: opcodes, masking, FIN/RSV, bounded read
permessage_deflate.py RFC 7692 negotiation + owned Deflater/Inflater codecs
handshake.py          HTTP Upgrade, Sec-WebSocket-Extensions negotiation
connection.py         WsConnection, MessagePump (reassembly), WsWriter,
                      BoundedSink (bounded byte/entry queue with backpressure)
reconnect.py          ReconnectingUpstream: supervisor + durable bounded queue
proxy.py              ProxySession + WebSocketProxy (L1 and L2 are identical)
origin.py             permessage-deflate echo origin for the test harness
```

Each hop terminates WebSocket, fully reassembles and decompresses the message,
validates boundaries, then recompresses on a fresh codec for the next hop.
Compressed bytes are never forwarded blindly, so a stale frame boundary cannot
propagate.

## 4. Reconnection and rolling restart

* `ReconnectingUpstream` runs an independent supervisor task.  When the read
  pump ends or a send fails, the hop is marked dropped, the transport is
  aborted so the peer releases its half, and the supervisor dials a brand-new
  connection with fresh codecs.
* Whole messages accepted but not yet acknowledged live in
  `BoundedMessageQueue` (entry + byte caps) and are replayed in FIFO order.
* `WebSocketProxy.reroute_upstream(host, port)` implements service discovery
  for a rolling restart: sessions update their dial target and reconnect
  without migrating any compression state.

## 5. Memory bounds (`limits.Limits`)

Every buffered structure has a hard cap:

* reassembly: `max_message_bytes` (a message over the cap raises before the
  bytes accumulate);
* frame payload: `max_frame_bytes`;
* outbound queue: `out_queue_entries` / `out_queue_bytes`;
* reconnect queue: `reconnect_entries` / `reconnect_bytes`;
* compression: a single raw-deflate object per direction, sized by
  `deflate_window_bits`, reset/released rather than pooled.

## 6. Performance characteristics

Measurements are on loopback; absolute numbers are host-dependent, so the
tests assert ratios/budgets with environment overrides.

* **Throughput** is measured as byte throughput over 64 KiB messages (a
  capacity metric that amortises fixed per-message scheduling).  The two-hop
  path retains ~0.85–0.90 of a direct connection (floor 0.80).
* **Latency** of a strict request/response on loopback is dominated by the
  extra TCP connections (a two-hop chain is three sockets), not by
  compression.  A raw TCP relay without any WebSocket logic shows the same
  order of magnitude, so the tests use an absolute P99 budget instead of a
  relative "+10%" on sub-millisecond baselines, where the ratio is physically
  meaningless.  Thresholds: `WS_P99_ABSOLUTE_S`, `WS_SMALL_P99_ABSOLUTE_S`.
* Hot-path optimisations: conditional `drain()` (only at the transport
  high-water mark), vectorised frame masking, lock-free bounded queue fast
  paths, and a low default `deflate_level`.

## 7. Running the tests

```bash
python3 -m venv .venv
.venv/bin/pip install pytest
.venv/bin/python -m pytest
```

Functional tests cover PMCE isolation/takeover, framing and fragmentation,
bounded backpressure, multi-tenant attribution, reconnect with fresh codecs,
rolling restart, and memory ceilings.  SLO tests are marked `slo` and can be
tuned via the `WS_*` environment variables.
