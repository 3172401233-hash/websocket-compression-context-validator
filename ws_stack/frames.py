"""RFC 6455 framing primitives.

Only the framing layer lives here: opcodes, masking, the FIN/RSV bits and a
streaming :func:`read_frame` / :func:`write_frame` pair.  RSV1 is owned by the
permessage-deflate layer; this module never interprets it.
"""

from __future__ import annotations

import asyncio
import os
import struct
from dataclasses import dataclass

from .limits import Limits, WsProtocolError

# Opcode values, RFC 6455 section 11.8.
CONT = 0x0
TEXT = 0x1
BINARY = 0x2
CLOSE = 0x8
PING = 0x9
PONG = 0xA

CONTROL_OPCODES = frozenset((CLOSE, PING, PONG))
DATA_OPCODES = frozenset((CONT, TEXT, BINARY))


@dataclass
class Frame:
    fin: bool
    opcode: int
    payload: bytes
    rsv1: bool = False
    rsv2: bool = False
    rsv3: bool = False

    @property
    def is_control(self) -> bool:
        return self.opcode in CONTROL_OPCODES


def _apply_mask(data: bytearray, mask: bytes) -> None:
    # Vectorised XOR against a mask tiled to the payload length.  The mask
    # pattern repeats every 4 bytes, so integer XOR handles whole 4-byte words
    # in C and only the tail uses the byte-wise path.
    length = len(data)
    words, tail = divmod(length, 4)
    if words:
        tiled = (mask * words) + mask[:tail]
        masked = int.from_bytes(bytes(data), "big") ^ int.from_bytes(tiled, "big")
        data[:] = masked.to_bytes(length, "big")
        return
    for idx in range(tail):
        data[idx] ^= mask[idx]


async def _read_exact(reader: asyncio.StreamReader, length: int) -> bytes:
    data = await reader.readexactly(length)
    if len(data) != length:  # readexactly normally raises; defensive only.
        raise EOFError("truncated frame header")
    return data


async def read_frame(reader: asyncio.StreamReader, limits: Limits) -> Frame:
    """Read exactly one frame with a hard cap on payload size."""
    try:
        header = await _read_exact(reader, 2)
    except asyncio.IncompleteReadError as exc:
        if not exc.partial:
            raise EOFError("peer closed the WebSocket connection") from exc
        raise WsProtocolError("truncated frame header") from exc

    first, second = header[0], header[1]
    fin = bool(first & 0x80)
    rsv1 = bool(first & 0x40)
    rsv2 = bool(first & 0x20)
    rsv3 = bool(first & 0x10)
    opcode = first & 0x0F
    masked = bool(second & 0x80)
    length = second & 0x7F

    if opcode not in DATA_OPCODES and opcode not in CONTROL_OPCODES:
        raise WsProtocolError(f"reserved opcode 0x{opcode:x}")

    if length == 126:
        length = struct.unpack("!H", await _read_exact(reader, 2))[0]
    elif length == 127:
        length = struct.unpack("!Q", await _read_exact(reader, 8))[0]

    if length > limits.max_frame_bytes:
        # 1009 message too big; stop before allocating the payload.
        raise WsProtocolError(f"frame of {length} bytes exceeds {limits.max_frame_bytes}")

    mask = await _read_exact(reader, 4) if masked else b""
    payload = bytearray(await _read_exact(reader, length)) if length else bytearray()
    if masked:
        _apply_mask(payload, mask)

    frame = Frame(fin, opcode, bytes(payload), rsv1, rsv2, rsv3)
    if frame.is_control:
        if not fin:
            raise WsProtocolError("control frames must not be fragmented")
        if len(payload) > 125:
            raise WsProtocolError("control frame payload exceeds 125 bytes")
    return frame


def _encode_length(length: int, masked: bool) -> bytes:
    mask_bit = 0x80 if masked else 0x00
    if length <= 125:
        return bytes((length | mask_bit,))
    if length <= 0xFFFF:
        return bytes((0x7E | mask_bit,)) + struct.pack("!H", length)
    return bytes((0x7F | mask_bit,)) + struct.pack("!Q", length)


def encode_frame(frame: Frame, *, mask: bool) -> bytes:
    """Serialise one frame.  Client-side frames MUST be masked (mask=True)."""
    if len(frame.payload) > 0xFFFFFFFFFFFFFFFF:
        raise WsProtocolError("frame payload too large")
    first = (0x80 if frame.fin else 0) | (0x40 if frame.rsv1 else 0)
    first |= (0x20 if frame.rsv2 else 0) | (0x10 if frame.rsv3 else 0)
    first |= frame.opcode & 0x0F

    header = bytes((first,)) + _encode_length(len(frame.payload), mask)
    payload = frame.payload
    if mask:
        key = os.urandom(4)
        masked_payload = bytearray(payload)
        _apply_mask(masked_payload, key)
        return header + key + bytes(masked_payload)
    return header + payload


async def write_frame(
    writer: asyncio.StreamWriter, frame: Frame, *, mask: bool
) -> None:
    writer.write(encode_frame(frame, mask=mask))
    # Only yield to the event loop when the transport buffer is actually
    # pressurised.  An unconditional drain() here forces a loop round-trip per
    # frame and dominates loopback latency; backpressure is still enforced
    # exactly when the high-water mark is crossed.
    transport = writer.transport
    if transport is not None and transport.get_write_buffer_size() >= (
        transport.get_write_buffer_limits()[1]
    ):
        await writer.drain()


def encode_close(code: int, reason: str = "") -> bytes:
    if code and not (1000 <= code <= 4999):
        raise WsProtocolError("invalid close code")
    body = struct.pack("!H", code) if code else b""
    return body + reason.encode("utf-8")


def decode_close(payload: bytes) -> tuple[int, str]:
    if not payload:
        return 1005, ""
    if len(payload) < 2:
        raise WsProtocolError("close frame must carry a 2-byte code")
    code = struct.unpack("!H", payload[:2])[0]
    return code, payload[2:].decode("utf-8", errors="replace")
