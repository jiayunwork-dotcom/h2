#!/usr/bin/env python3

"""
queued_data_scheduler.py
~~~~~~~~~~~~~~~~~~~~~~~~

A self-contained terminal demonstration of h2's queued, weighted-fair DATA
scheduler. It runs two interacting ``H2Connection`` objects (a client and a
server) and shows, on the wire, how:

* several streams with different weights share a payload-byte budget,
* a flow-control-blocked stream does not stall the others,
* END_STREAM is only attached to the final segment of a stream, and
* resetting a stream discards anything still queued for it.

It needs no network access.

Run it with::

    python3 examples/plain_sockets/queued_data_scheduler.py
"""

from __future__ import annotations

from hyperframe.frame import DataFrame, Frame

import h2.config
import h2.connection
import h2.errors
import h2.events

REQUEST_HEADERS = [
    (b":authority", b"example.com"),
    (b":path", b"/"),
    (b":scheme", b"https"),
    (b":method", b"POST"),
]


def parse_frames(data: bytes) -> list[Frame]:
    frames: list[Frame] = []
    view = memoryview(data)
    while view:
        frame, length = Frame.parse_frame_header(view[:9])
        frame.parse_body(view[9:9 + length])
        frames.append(frame)
        view = view[9 + length:]
    return frames


def show_frames(label: str, data: bytes) -> None:
    frames = parse_frames(data)
    if not frames:
        print(f"  {label}: (no frames)")
        return
    for frame in frames:
        if isinstance(frame, DataFrame):
            flags = ", ".join(sorted(frame.flags)) or "-"
            print(
                f"  {label}: DATA  stream={frame.stream_id} "
                f"len={len(frame.data):<4} flags=[{flags}]",
            )
        else:
            print(f"  {label}: {type(frame).__name__} stream={frame.stream_id}")


def section(title: str) -> None:
    print()
    print(title)
    print("-" * len(title))


def weighted_sharing() -> None:
    section("1. Weighted sharing across three streams")
    client = h2.connection.H2Connection()
    client.initiate_connection()
    for stream_id in (1, 3, 5):
        client.send_headers(stream_id, REQUEST_HEADERS)
    client.clear_outbound_data_buffer()

    weights = {1: 1, 3: 2, 5: 5}
    for stream_id, weight in weights.items():
        client.set_data_weight(stream_id, weight)
        client.queue_data(stream_id, b"x" * 10000, end_stream=True)

    sent = dict.fromkeys(weights, 0)
    for step in range(1, 61):
        client.advance_data(7)
        for frame in parse_frames(client.data_to_send()):
            if isinstance(frame, DataFrame):
                sent[frame.stream_id] += len(frame.data)
        if step % 20 == 0:
            print(f"  after {step:>2} x advance_data(7): bytes per stream = {sent}")

    print(f"  weighted service (bytes/weight) = "
          f"{ {s: round(sent[s] / w, 2) for s, w in weights.items()} }")
    print("  -> the three values stay within one frame of each other: that is "
          "the fairness bound.")


def blocked_stream() -> None:
    section("2. A blocked stream does not stall the others")
    client = h2.connection.H2Connection()
    client.initiate_connection()
    client.send_headers(1, REQUEST_HEADERS)
    client.send_headers(3, REQUEST_HEADERS)
    client.clear_outbound_data_buffer()

    client.queue_data(1, b"A" * 30)
    client.queue_data(3, b"B" * 30)
    # The peer never opens stream 1's window.
    client.streams[1].outbound_flow_control_window = 0
    print("  stream 1 window forced to 0, both streams mapped with 30 bytes")

    emitted = client.advance_data(30)
    print(f"  advance_data(30) emitted {emitted} bytes:")
    show_frames("emit", client.data_to_send())
    print("  -> only stream 3 moved; stream 1 used zero bytes but was skipped.")

    # A WINDOW_UPDATE unblocks stream 1 later.
    client.streams[1].outbound_flow_control_window = 30
    client._wake_data_scheduler()
    emitted = client.advance_data(30)
    print(f"  after the window opens, advance_data(30) emitted {emitted}:")
    show_frames("emit", client.data_to_send())


def end_stream_ordering() -> None:
    section("3. END_STREAM only on the final segment")
    client = h2.connection.H2Connection()
    client.initiate_connection()
    client.send_headers(1, REQUEST_HEADERS)
    client.clear_outbound_data_buffer()

    client.queue_data(1, b"hello world", end_stream=True)
    client.advance_data(5)
    show_frames("advance(5) ", client.data_to_send())
    client.advance_data(100)
    show_frames("advance(100)", client.data_to_send())
    print("  -> END_STREAM appears only once the last bytes were emitted.")

    # Legacy entry point joins the same queue rather than overtaking it.
    client2 = h2.connection.H2Connection()
    client2.initiate_connection()
    client2.send_headers(1, REQUEST_HEADERS)
    client2.clear_outbound_data_buffer()
    client2.queue_data(1, b"AAAA")
    client2.send_data(1, b"BB")  # queued behind AAAA
    print("  send_data while queued produced:", client2.data_to_send() or "(nothing)")
    client2.advance_data(100)
    show_frames("advance(100)", client2.data_to_send())


def reset_discards() -> None:
    section("4. Reset discards queued data")
    client = h2.connection.H2Connection()
    client.initiate_connection()
    client.send_headers(1, REQUEST_HEADERS)
    client.clear_outbound_data_buffer()

    client.queue_data(1, b"never sent", end_stream=True)
    client.reset_stream(1)
    show_frames("after reset", client.data_to_send())
    print(f"  advance_data(100) afterwards returned {client.advance_data(100)} bytes")
    print("  -> the queued payload and END_STREAM are gone for good.")


def round_trip() -> None:
    section("5. End-to-end: server reassembles every stream")
    client = h2.connection.H2Connection()
    client.initiate_connection()
    client.send_headers(1, REQUEST_HEADERS)
    client.send_headers(3, REQUEST_HEADERS)
    client.queue_data(1, b"a" * 40, end_stream=True)
    client.queue_data(3, b"b" * 40, end_stream=True)

    server = h2.connection.H2Connection(
        config=h2.config.H2Configuration(client_side=False),
    )
    server.receive_data(client.data_to_send())
    client.receive_data(server.data_to_send())
    server.clear_outbound_data_buffer()

    received: dict[int, bytearray] = {1: bytearray(), 3: bytearray()}
    ended: list[int] = []
    while client.streams[1].has_queued_data or client.streams[3].has_queued_data:
        client.advance_data(9)
        for event in server.receive_data(client.data_to_send()):
            if isinstance(event, h2.events.DataReceived):
                received[event.stream_id] += event.data
            elif isinstance(event, h2.events.StreamEnded):
                ended.append(event.stream_id)

    for stream_id in (1, 3):
        body = bytes(received[stream_id])
        expected = (b"a" if stream_id == 1 else b"b") * 40
        print(f"  stream {stream_id}: {len(body)} bytes, "
              f"all matching={body == expected}")
    print(f"  streams ended cleanly: {sorted(ended)}")


def main() -> None:
    print("h2 queued, weighted DATA scheduler demo")
    weighted_sharing()
    blocked_stream()
    end_stream_ordering()
    reset_discards()
    round_trip()
    print()
    print("done.")


if __name__ == "__main__":
    main()
