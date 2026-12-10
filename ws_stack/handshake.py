"""RFC 6455 opening handshake (HTTP/1.1 Upgrade) with PMCE negotiation."""

from __future__ import annotations

import base64
import hashlib
import hmac
import os
from dataclasses import dataclass

from .limits import WsProtocolError
from .permessage_deflate import (
    PmceParams,
    build_offer,
    negotiate_server,
    parse_response,
)

_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
_MAX_HEADER_BYTES = 16 * 1024


def accept_key(key: str) -> str:
    digest = hashlib.sha1((key + _GUID).encode("ascii")).digest()
    return base64.b64encode(digest).decode("ascii")


@dataclass
class Request:
    method: str
    target: str
    headers: dict[str, str]


async def _read_headers(reader) -> dict[str, str]:
    lines: list[bytes] = []
    total = 0
    while True:
        line = await reader.readline()
        if line == b"\r\n" or line == b"":
            break
        total += len(line)
        if total > _MAX_HEADER_BYTES:
            raise WsProtocolError("handshake headers too large")
        lines.append(line)
    if not lines:
        raise EOFError("no HTTP request")
    request_line = lines[0].decode("latin-1").strip().split(" ")
    if len(request_line) < 3 or request_line[0] != "GET":
        raise WsProtocolError("invalid WebSocket request line")
    headers: dict[str, str] = {}
    for raw in lines[1:]:
        name, _, value = raw.decode("latin-1").partition(":")
        headers[name.strip().lower()] = value.strip()
    return Request(request_line[0], request_line[1], headers)


async def server_handshake(reader, writer, *, window_bits: int = 15):
    """Accept an inbound connection; returns (subprotocol headers, params)."""
    request = await _read_headers(reader)
    headers = request.headers
    if headers.get("upgrade", "").lower() != "websocket":
        raise WsProtocolError("missing Upgrade: websocket")
    if "upgrade" not in headers.get("connection", "").lower():
        raise WsProtocolError("missing Connection: upgrade")
    key = headers.get("sec-websocket-key", "")
    if not key:
        raise WsProtocolError("missing Sec-WebSocket-Key")
    if headers.get("sec-websocket-version") != "13":
        raise WsProtocolError("unsupported WebSocket version")

    ext_response, params = negotiate_server(
        headers.get("sec-websocket-extensions"), window_bits=window_bits
    )
    response_lines = [
        "HTTP/1.1 101 Switching Protocols",
        "Upgrade: websocket",
        "Connection: Upgrade",
        f"Sec-WebSocket-Accept: {accept_key(key)}",
    ]
    if ext_response:
        response_lines.append(f"Sec-WebSocket-Extensions: {ext_response}")
    writer.write(("\r\n".join(response_lines) + "\r\n\r\n").encode("ascii"))
    await writer.drain()
    return params


async def client_handshake(
    reader,
    writer,
    *,
    path: str = "/",
    host: str = "localhost",
    window_bits: int = 15,
    no_context_takeover: bool = False,
) -> PmceParams:
    key = base64.b64encode(os.urandom(16)).decode("ascii")
    offer = build_offer(
        window_bits=window_bits, no_context_takeover=no_context_takeover
    )
    request = (
        f"GET {path} HTTP/1.1\r\n"
        f"Host: {host}\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Key: {key}\r\n"
        "Sec-WebSocket-Version: 13\r\n"
        f"Sec-WebSocket-Extensions: {offer}\r\n\r\n"
    )
    writer.write(request.encode("ascii"))
    await writer.drain()

    response_headers: dict[str, str] = {}
    status_line = ""
    while True:
        line = await reader.readline()
        if line in (b"\r\n", b""):
            break
        if not status_line:
            status_line = line.decode("latin-1").strip()
            continue
        name, _, value = line.decode("latin-1").partition(":")
        response_headers[name.strip().lower()] = value.strip()
    if "101" not in status_line:
        raise WsProtocolError(f"handshake rejected: {status_line!r}")
    expected = accept_key(key)
    if not hmac.compare_digest(
        response_headers.get("sec-websocket-accept", ""), expected
    ):
        raise WsProtocolError("bad Sec-WebSocket-Accept")
    return parse_response(response_headers.get("sec-websocket-extensions"))
