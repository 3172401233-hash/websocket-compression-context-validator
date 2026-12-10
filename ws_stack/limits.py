"""Hard, real memory limits applied per connection.

Every buffered structure in the stack is bounded by both an entry count and a
byte budget.  Producers pause (TCP-level backpressure) before the bounds are
exceeded and raise :class:`QueueDrained` / :class:`MessageTooLarge` when a
single message cannot fit, instead of growing without limit.
"""

from __future__ import annotations

from dataclasses import dataclass


class WsProtocolError(Exception):
    """RFC 6455/7692 violation; the connection must be closed (status 1002)."""


class MessageTooLarge(Exception):
    """A single message exceeds ``max_message_bytes`` (close status 1009)."""


class QueueDrained(Exception):
    """A bounded sink was closed before the queued message could be sent."""


@dataclass(frozen=True)
class Limits:
    # Largest reassembled *application* message we are willing to buffer.
    max_message_bytes: int = 1 << 20  # 1 MiB
    # Largest single on-wire frame payload (before/after compression alike).
    max_frame_bytes: int = 1 << 20  # 1 MiB
    # Bounded outbound frame queue (per direction): entries and total bytes.
    out_queue_entries: int = 256
    out_queue_bytes: int = 4 << 20  # 4 MiB
    # Bounded reconnect queue (per connection): entries and total bytes.
    reconnect_entries: int = 1024
    reconnect_bytes: int = 8 << 20  # 8 MiB
    # Permessage-deflate LZ77 window; the deflate object itself stays small
    # (~window size) and is reset, never shared.
    deflate_window_bits: int = 15
    # Low compression level keeps per-message CPU (and event-loop blocking)
    # small while retaining most of the bandwidth benefit on real traffic.
    deflate_level: int = 1

    def __post_init__(self) -> None:
        if self.max_frame_bytes < 1 or self.max_message_bytes < 1:
            raise ValueError("frame/message limits must be positive")
        if self.out_queue_entries < 1 or self.reconnect_entries < 1:
            raise ValueError("queue entry limits must be positive")
        if not 9 <= self.deflate_window_bits <= 15:
            raise ValueError("deflate_window_bits must be 9..15")
