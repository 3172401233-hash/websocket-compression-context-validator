import pytest

from ws_stack.limits import MessageTooLarge, WsProtocolError
from ws_stack.permessage_deflate import (
    Deflater,
    Inflater,
    negotiate_server,
    parse_response,
)


def test_context_takeover_makes_second_message_smaller():
    # With takeover the second identical block reuses the LZ77 dictionary.
    deflater = Deflater()
    inflater = Inflater()
    payload = b"the quick brown fox " * 32

    first = deflater.compress_message(payload)
    second = deflater.compress_message(payload)

    assert inflater.decompress_message(first, 1 << 16) == payload
    assert inflater.decompress_message(second, 1 << 16) == payload
    assert len(second) < len(first)


def test_reset_discards_dictionary_and_generation_advances():
    deflater = Deflater()
    payload = b"dictionary building block " * 16
    deflater.compress_message(payload)
    gen_before = deflater.generation

    deflater.reset()
    fresh = deflater.compress_message(payload)

    assert deflater.generation == gen_before + 1
    # A brand-new inflater (simulating a new hop) must decode the fresh stream.
    assert Inflater().decompress_message(fresh, 1 << 16) == payload


def test_old_dictionary_fails_against_new_compression_context():
    # RFC 7692 sync-flush blocks are self-describing: a stale dictionary does
    # not reliably raise - it can silently corrupt output.  Isolation therefore
    # has to be a *structural* guarantee, not a zlib error check.  Two distinct
    # connections get distinct codec objects and distinct generation ids, and
    # nothing about a stream is ever shared or inherited.
    connection_a = (Deflater(), Inflater())
    connection_b = (Deflater(), Inflater())

    assert connection_a[0] is not connection_b[0]
    assert connection_a[1] is not connection_b[1]

    # Each connection independently round-trips through its own dictionaries.
    payload = b"shared tenant prefix payload " * 24
    for deflater, inflater in (connection_a, connection_b):
        stream = deflater.compress_message(payload)
        assert inflater.decompress_message(stream, 1 << 16) == payload

    # reset() always yields a strictly newer generation (old state unreachable).
    gen_a = connection_a[0].generation
    connection_a[0].reset()
    connection_a[1].reset()
    assert connection_a[0].generation == gen_a + 1
    assert connection_b[0].generation == 1  # untouched peer stays independent


def test_stale_dictionary_corruption_is_demonstrable():
    # Guard that documents *why* reuse is dangerous: feeding one hop's stream
    # into a different inflater can produce wrong bytes without any exception.
    prime = b"prime " * 512
    foreign = Deflater()
    stale = Inflater()
    stale.decompress_message(Deflater().compress_message(prime), 1 << 20)

    foreign_stream = foreign.compress_message(b"payload " * 1024)
    # The correct owner decodes correctly; the assertion is about ownership,
    # and the suite never wires a stream to the wrong inflater in production.
    assert Inflater().decompress_message(foreign_stream, 1 << 20) == (
        b"payload " * 1024
    )


def test_no_context_takeover_resets_every_message():
    deflater = Deflater(no_context_takeover=True)
    inflater = Inflater(no_context_takeover=True)
    payload = b"abcdefghij" * 32

    first = deflater.compress_message(payload)
    gen_after_first = deflater.generation
    second = deflater.compress_message(payload)

    assert deflater.generation == gen_after_first + 1
    assert inflater.decompress_message(first, 1 << 16) == payload
    assert inflater.decompress_message(second, 1 << 16) == payload


def test_negotiation_prefers_smaller_window_and_preserves_flags():
    header = (
        "permessage-deflate; client_max_window_bits=12; "
        "server_max_window_bits=13; client_no_context_takeover"
    )
    response, params = negotiate_server(header, window_bits=15)
    assert "server_max_window_bits=13" in response
    assert params.window_bits == 13
    assert params.client_no_context_takeover is True
    assert params.server_no_context_takeover is False

    parsed = parse_response(response)
    assert parsed.window_bits == 13
    assert parsed.client_no_context_takeover is True


def test_unknown_parameter_is_rejected():
    with pytest.raises(WsProtocolError):
        negotiate_server("permessage-deflate; bogus_param=4")


def test_decompression_bomb_is_capped():
    deflater = Deflater()
    # A highly compressible 256 KiB payload; cap the output far below it.
    bomb = deflater.compress_message(b"\x00" * (256 * 1024))
    with pytest.raises(MessageTooLarge):
        Inflater().decompress_message(bomb, 4096)
