"""RFC 7692 ``permessage-deflate`` negotiation and codecs.

Invariant enforced by this module: a :class:`Deflater` / :class:`Inflater`
pair belongs to exactly one direction of exactly one WebSocket hop.  The only
supported state transition is :meth:`reset`, which *discards* the zlib object
and builds a fresh one (new dictionary, new generation id).  Nothing here is
ever shared between connections, hops or tenants, and nothing is pickled or
reused across a reconnect.
"""

from __future__ import annotations

import zlib
from dataclasses import dataclass

from .limits import MessageTooLarge, WsProtocolError

EXTENSION = "permessage-deflate"
# RFC 7692 section 7.2.1: the 0x00 0x00 0xff 0xff tail is stripped on
# compression and re-attached before decompression.
_TRAILER = b"\x00\x00\xff\xff"
_KNOWN_PARAMS = frozenset(
    (
        "client_max_window_bits",
        "server_max_window_bits",
        "client_no_context_takeover",
        "server_no_context_takeover",
    )
)


@dataclass(frozen=True)
class PmceParams:
    """Negotiated parameters for one hop (both directions share window)."""

    enabled: bool = True
    window_bits: int = 15
    client_no_context_takeover: bool = False
    server_no_context_takeover: bool = False


def _parse_params(header_value: str) -> list[dict[str, str | bool]]:
    offers: list[dict[str, str | bool]] = []
    for extension in _split_extensions(header_value):
        tokens = [token.strip() for token in extension.split(";") if token.strip()]
        if not tokens:
            continue
        params: dict[str, str | bool] = {"name": tokens[0].lower()}
        for token in tokens[1:]:
            if "=" in token:
                key, value = token.split("=", 1)
                params[key.strip().lower()] = value.strip().strip('"')
            else:
                params[token.strip().lower()] = True
        offers.append(params)
    return offers


def _split_extensions(header_value: str) -> list[str]:
    # Extension offers are comma separated; parameters are semicolon separated.
    return [part.strip() for part in header_value.split(",") if part.strip()]


def _check_known(params: dict[str, str | bool]) -> None:
    unknown = set(params) - _KNOWN_PARAMS - {"name"}
    if unknown:
        raise WsProtocolError(f"unknown permessage-deflate parameter: {sorted(unknown)}")


def build_offer(*, window_bits: int = 15, no_context_takeover: bool = False) -> str:
    parts = [
        EXTENSION,
        f"client_max_window_bits={window_bits}",
        f"server_max_window_bits={window_bits}",
    ]
    if no_context_takeover:
        parts.append("client_no_context_takeover")
        parts.append("server_no_context_takeover")
    return "; ".join(parts)


def negotiate_server(
    header_value: str | None, *, window_bits: int = 15
) -> tuple[str | None, PmceParams]:
    """Select an offer on a server hop and return the Sec-WebSocket-Extensions
    value to echo back, plus the negotiated parameters."""
    if not header_value:
        return None, PmceParams(enabled=False)
    for params in _parse_params(header_value):
        if params["name"] != EXTENSION:
            continue
        _check_known(params)
        client_no_ct = "client_no_context_takeover" in params
        server_no_ct = "server_no_context_takeover" in params
        window = window_bits
        if "server_max_window_bits" in params:
            offered = int(params["server_max_window_bits"])
            if not 8 <= offered <= 15:
                raise WsProtocolError("server_max_window_bits out of range")
            window = min(window, offered)
        response = [EXTENSION, f"server_max_window_bits={window}"]
        if client_no_ct:
            response.append("client_no_context_takeover")
        if server_no_ct:
            response.append("server_no_context_takeover")
        return "; ".join(response), PmceParams(True, window, client_no_ct, server_no_ct)
    return None, PmceParams(enabled=False)


def parse_response(header_value: str | None) -> PmceParams:
    """Validate the server's extension response from the client's perspective."""
    if not header_value:
        return PmceParams(enabled=False)
    for params in _parse_params(header_value):
        if params["name"] != EXTENSION:
            continue
        _check_known(params)
        window = 15
        if "server_max_window_bits" in params:
            window = int(params["server_max_window_bits"])
        if not 8 <= window <= 15:
            raise WsProtocolError("server_max_window_bits out of range")
        return PmceParams(
            True,
            window,
            "client_no_context_takeover" in params,
            "server_no_context_takeover" in params,
        )
    return PmceParams(enabled=False)


# Kept as a thin alias so callers can negotiate without caring which side they
# are on; tests use both entry points explicitly.
def negotiate(header_value: str | None, *, window_bits: int = 15) -> PmceParams:
    _, params = negotiate_server(header_value, window_bits=window_bits)
    return params


class Deflater:
    """Compresses *whole* messages with an owned, resettable zlib stream."""

    def __init__(
        self,
        window_bits: int = 15,
        no_context_takeover: bool = False,
        level: int = 1,
    ) -> None:
        self._window_bits = window_bits
        self._level = level
        self._no_context_takeover = no_context_takeover
        self._generation = 0
        self._comp: zlib._Compress | None = None
        self.reset()

    @property
    def generation(self) -> int:
        """Monotonic id; increments on every dictionary replacement."""
        return self._generation

    def reset(self) -> None:
        # Negative wbits selects the raw deflate stream required by RFC 7692.
        self._comp = zlib.compressobj(
            self._level, zlib.DEFLATED, -self._window_bits
        )
        self._generation += 1

    def compress_message(self, data: bytes) -> bytes:
        if self._comp is None:
            raise WsProtocolError("deflater used after release")
        compressed = self._comp.compress(data)
        compressed += self._comp.flush(zlib.Z_SYNC_FLUSH)
        if self._no_context_takeover:
            # Fresh dictionary for the next message even within one hop.
            self.reset()
        if compressed.endswith(_TRAILER):
            compressed = compressed[: -len(_TRAILER)]
        return compressed

    def release(self) -> None:
        self._comp = None


class Inflater:
    """Decompresses messages against this hop/direction's own dictionary."""

    def __init__(self, window_bits: int = 15, no_context_takeover: bool = False) -> None:
        self._window_bits = window_bits
        self._no_context_takeover = no_context_takeover
        self._generation = 0
        self._dec: zlib._Decompress | None = None
        self.reset()

    @property
    def generation(self) -> int:
        return self._generation

    def reset(self) -> None:
        self._dec = zlib.decompressobj(-self._window_bits)
        self._generation += 1

    def decompress_message(self, compressed: bytes, max_output: int) -> bytes:
        if self._dec is None:
            raise WsProtocolError("inflater used after release")
        decoder = self._dec
        data = compressed + _TRAILER
        out = decoder.decompress(data, max_output)
        if decoder.unconsumed_tail:
            # Output cap reached while input remains -> decompression bomb.
            raise MessageTooLarge(f"decompressed message exceeds {max_output} bytes")
        if len(decoder.unused_data) > len(_TRAILER):
            # More than the re-attached sync trailer remains: the frame boundary
            # was lost and a second stream got concatenated.
            raise WsProtocolError("unexpected trailing deflate data in message")
        if self._no_context_takeover:
            self.reset()
        return out

    def release(self) -> None:
        self._dec = None
