# websocket-compression-context-validator

Standard-library-only, two-layer WebSocket proxy with strict
`permessage-deflate` context isolation, plus a validation suite.

It guarantees that:

- every connection uses only its own compression context; proxy restarts and
  reconnects never inherit another connection's or tenant's dictionary;
- fragmented messages keep order and full boundaries;
- backpressure never submits a half message;
- compression contexts, fragments, outbound frames and reconnect queues all
  have real memory caps;
- unaffected connections keep communicating during a rolling restart.

## Layout

- `ws_stack/` — framing (`frames.py`), RFC 7692 codecs
  (`permessage_deflate.py`), handshake, bounded connection, reconnecting
  upstream, two-layer proxy and an echo origin.
- `tests/` — functional tests plus `slo`-marked throughput/latency/memory
  tests.
- `DESIGN.md` — invariants, reconnect/rolling-restart design and SLO rationale.

## Run

```bash
python3 -m venv .venv
.venv/bin/pip install pytest
.venv/bin/python -m pytest
```

SLO thresholds are overridable through `WS_THROUGHPUT_FLOOR`,
`WS_P99_ABSOLUTE_S`, `WS_SMALL_P99_ABSOLUTE_S` and `WS_SWITCH_BUDGET_S`.
