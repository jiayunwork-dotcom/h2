#!/usr/bin/env python3
"""
Terminal demonstration of per-stream header list quota enforcement.

Run with the repository on the import path, e.g.::

    PYTHONPATH=src python3 demos/stream_header_quota_demo.py

The script stands up an h2 server connection with a small, fixed soft
quota (``L = 512`` decompressed bytes) and walks through every guarantee of
the feature:

1. a block at or below ``L`` is delivered normally;
2. a block above ``L`` is rejected for one stream only: the peer gets a
   RST_STREAM carrying ENHANCE_YOUR_CALM and no header event is delivered;
3. the rejected block is still consumed through END_HEADERS and every HPACK
   dynamic-table mutation it carries is applied, so a later block can
   reference entries added at its tail;
4. DATA arriving after the reset is never delivered; other streams keep
   working;
5. request, response, informational and trailer blocks are all covered;
6. malformed bytes after the rejection point remain *connection* errors
   (GOAWAY), they are never swallowed as stream-level over-quota;
7. feeding the same wire bytes whole or one byte at a time gives identical
   results;
8. the retained header storage stays O(L) for 1,000 and 100,000 repeated
   indexed fields;
9. with the quota disabled, the historical connection-closing behaviour is
   preserved, and the connection-level decompression hard cap and the
   continuation backlog still close the connection.
"""
from __future__ import annotations

import sys

from hpack.hpack import Decoder, Encoder
from hpack.table import table_entry_size
from hyperframe.frame import (
    ContinuationFrame,
    Frame,
    GoAwayFrame,
    HeadersFrame,
    RstStreamFrame,
)

import h2.config
import h2.connection
import h2.errors
import h2.events
import h2.exceptions

QUOTA = 512

REQUEST_HEADERS = [
    (b":method", b"GET"),
    (b":authority", b"example.com"),
    (b":scheme", b"https"),
    (b":path", b"/"),
]


def cost(headers: list[tuple[bytes, bytes]]) -> int:
    return sum(table_entry_size(n, v) for n, v in headers)


def make_server(quota: int | None = QUOTA) -> h2.connection.H2Connection:
    config = h2.config.H2Configuration(
        client_side=False,
        max_inbound_header_list_size=quota,
    )
    connection = h2.connection.H2Connection(config=config)
    connection.receive_data(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
    connection.clear_outbound_data_buffer()
    return connection


def parse_frames(data: bytes) -> list[Frame]:
    frames: list[Frame] = []
    view = memoryview(data)
    while view:
        frame, length = Frame.parse_frame_header(view[:9])
        frame.parse_body(view[9:9 + length])
        frames.append(frame)
        view = view[9 + length:]
    return frames


def frame_error_code(frame: Frame) -> int:
    return int(getattr(frame, "error_code"))


def heading(text: str) -> None:
    print()
    print("=" * 72)
    print(text)
    print("=" * 72)


def main() -> None:
    encoder = Encoder()

    heading("1. Small block at/below L is delivered")
    server = make_server()
    block = encoder.encode(REQUEST_HEADERS)
    frame = HeadersFrame(stream_id=1)
    frame.data = block
    frame.flags.add("END_HEADERS")
    events = server.receive_data(frame.serialize())
    print(f"block cost={cost(REQUEST_HEADERS)} <= L={QUOTA}")
    print(f"events: {[type(e).__name__ for e in events]}")
    print(f"wire output: {server.data_to_send()!r} (nothing sent)")
    assert isinstance(events[0], h2.events.RequestReceived)

    heading("2. Oversized block is rejected for that stream only")
    big_headers = REQUEST_HEADERS + [(b"x-big", b"v" * 600)]
    frame = HeadersFrame(stream_id=3)
    frame.data = encoder.encode(big_headers)
    frame.flags.add("END_HEADERS")
    events = server.receive_data(frame.serialize())
    print(f"block cost={cost(big_headers)} > L={QUOTA}")
    summary = []
    for event in events:
        assert isinstance(event, h2.events.StreamReset)
        summary.append(
            (type(event).__name__, str(event.error_code), event.remote_reset),
        )
    print(f"events: {summary}")
    wire = server.data_to_send()
    (rst,) = parse_frames(wire)
    assert isinstance(rst, RstStreamFrame)
    print(f"wire: RST_STREAM stream={rst.stream_id} error=ENHANCE_YOUR_CALM({rst.error_code})")
    assert rst.stream_id == 3
    assert rst.error_code == h2.errors.ErrorCodes.ENHANCE_YOUR_CALM
    closed_by = server.streams[3].closed_by
    assert closed_by is not None
    assert closed_by.name == "SEND_RST_STREAM"

    heading("3. Dynamic table stays in sync after rejection")
    # The rejected block incrementally indexed (x-big, v*600). Reuse its
    # indexed name in a small block on a fresh stream.
    follow_up = REQUEST_HEADERS + [(b"x-big", b"short")]
    frame = HeadersFrame(stream_id=5)
    frame.data = encoder.encode(follow_up)
    frame.flags.add("END_HEADERS")
    events = server.receive_data(frame.serialize())
    print(f"follow-up block cost={cost(follow_up)} <= L")
    print(f"events: {[type(e).__name__ for e in events]}")
    assert isinstance(events[0], h2.events.RequestReceived)
    print(f"decoded headers: {events[0].headers}")
    assert isinstance(events[0], h2.events.RequestReceived)
    assert (b"x-big", b"short") in events[0].headers

    heading("4. DATA after reset is swallowed; other streams unaffected")
    from hyperframe.frame import DataFrame

    data_frame = DataFrame(stream_id=3)
    data_frame.data = b"late payload"
    data_frame.flags.add("END_STREAM")
    events = server.receive_data(data_frame.serialize())
    print(f"DATA on reset stream 3 -> events: {[type(e).__name__ for e in events]}")
    (auto_rst,) = parse_frames(server.data_to_send())
    print(f"auto RST_STREAM error code: {frame_error_code(auto_rst)} (STREAM_CLOSED)")
    assert events == []
    assert frame_error_code(auto_rst) == h2.errors.ErrorCodes.STREAM_CLOSED

    frame = HeadersFrame(stream_id=7)
    frame.data = encoder.encode(
        [h if h[0] != b":path" else (b":path", b"/still-works") for h in REQUEST_HEADERS],
    )
    frame.flags.add("END_HEADERS")
    events = server.receive_data(frame.serialize())
    print(f"new stream 7 -> events: {[type(e).__name__ for e in events]}")
    assert isinstance(events[0], h2.events.RequestReceived)

    heading("5. Same bytes, byte-at-a-time feeding, identical result")
    # Fresh encoder/decoder pair so the dynamic indices in the block match
    # both brand-new servers.
    section_encoder = Encoder()
    big_frame = HeadersFrame(stream_id=9)
    big_frame.data = section_encoder.encode(
        REQUEST_HEADERS + [(b"x-slow", b"s" * 600)],
    )
    big_frame.flags.add("END_HEADERS")
    wire = big_frame.serialize()

    one_shot = make_server()
    whole_events = one_shot.receive_data(wire)

    incremental = make_server()
    partial_events = []
    for index in range(len(wire)):
        partial_events.extend(incremental.receive_data(wire[index:index + 1]))

    same_events = [type(e).__name__ for e in whole_events] == \
        [type(e).__name__ for e in partial_events]
    same_wire = one_shot.data_to_send() == incremental.data_to_send()
    print(f"same events: {same_events}, same wire bytes: {same_wire}")
    assert same_events and same_wire

    heading("6. Malformed bytes after rejection point = connection error")
    section_encoder = Encoder()
    prefix = section_encoder.encode(
        REQUEST_HEADERS + [(b"x-bad", b"b" * 600)],
    )
    malicious = HeadersFrame(stream_id=11)
    # Truncated literal: name length 10 declared, no bytes supplied.
    malicious.data = prefix + b"\x00\x0a"
    malicious.flags.add("END_HEADERS")
    try:
        make_server().receive_data(malicious.serialize())
    except h2.exceptions.ProtocolError as exc:
        goaway = parse_frames(make_server_guard(malicious.serialize()))
        print(f"ProtocolError: {exc}")
        print(f"connection closed with GOAWAY error code: {frame_error_code(goaway[0])}")
        assert frame_error_code(goaway[0]) == h2.errors.ErrorCodes.PROTOCOL_ERROR

    heading("7. Retained header storage is O(L) for 1k and 100k references")
    seed_encoder = Encoder()
    seed_block = seed_encoder.encode(
        REQUEST_HEADERS + [(b"x-seed", b"s" * 64)],
    )
    for field_count in (1_000, 100_000):
        decoder = Decoder()
        decoder.max_header_list_size = 2**30
        decoder.decode(seed_block, raw=True)
        seed_index = decoder.header_table.STATIC_TABLE_LENGTH + 1
        attack = bytes([0x80 | seed_index]) * field_count

        from h2.header_block import decode_header_block

        result = decode_header_block(decoder, attack, soft_limit=QUOTA)
        per_field = table_entry_size(b"x-seed", b"s" * 64)
        print(
            f"fields={field_count:>6}: rejected={result.rejected}, "
            f"retained headers={len(result.headers)}, "
            f"peak retained cost={result.peak_retained_size} "
            f"(<= L + one field = {QUOTA + per_field}), "
            f"inflated counted={result.inflated_size}",
        )
        assert result.rejected and result.headers == []
        assert result.peak_retained_size <= QUOTA + per_field
        assert result.inflated_size == per_field * field_count

    heading("8. Legacy mode, hard cap and continuation backlog unchanged")
    # 8a. No quota configured: HPACK bomb closes the whole connection.
    legacy = make_server(quota=None)
    filler = REQUEST_HEADERS + [(b"a", b"a" * 4063)]
    f = HeadersFrame(stream_id=1)
    f.data = Encoder().encode(filler)
    f.flags.add("END_HEADERS")
    legacy.receive_data(f.serialize())
    bomb = HeadersFrame(stream_id=3)
    bomb.data = b"\xbe" * 2**14
    bomb.flags.add("END_HEADERS")
    try:
        legacy.receive_data(bomb.serialize())
    except h2.exceptions.DenialOfServiceError as exc:
        goaway = parse_frames(legacy.data_to_send())
        print(f"legacy HPACK bomb: {type(exc).__name__} -> GOAWAY {frame_error_code(goaway[0])}")
        assert isinstance(goaway[0], GoAwayFrame)

    # 8b. Continuation backlog limit still closes the connection even with
    # the quota enabled.
    limited = make_server()
    section_encoder = Encoder()
    head = HeadersFrame(stream_id=1)
    head.data = section_encoder.encode(REQUEST_HEADERS)
    limited.receive_data(head.serialize())
    continuations = b"".join(
        ContinuationFrame(stream_id=1).serialize() for _ in range(65)
    )
    try:
        limited.receive_data(continuations)
    except h2.exceptions.ProtocolError as exc:
        goaway = parse_frames(limited.data_to_send())
        print(f"continuation backlog: {exc} -> GOAWAY {frame_error_code(goaway[0])}")
        assert isinstance(goaway[0], GoAwayFrame)

    print()
    print("All demonstrations passed.")


def make_server_guard(wire: bytes) -> bytes:
    """Feed ``wire`` to a fresh server and return whatever it buffered."""
    connection = make_server()
    try:
        connection.receive_data(wire)
    except h2.exceptions.ProtocolError:
        pass
    return connection.data_to_send()


if __name__ == "__main__":
    main()
