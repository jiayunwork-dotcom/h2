"""
Tests for the per-stream inbound header list quota
(``H2Configuration.max_inbound_header_list_size``).

When the quota is enabled, a header block whose decompressed cost (name
bytes + value bytes + 32 per field) exceeds it is rejected for that stream
only: the whole block is still consumed, every HPACK dynamic-table mutation
is applied, no header events are delivered and the stream is reset with
ENHANCE_YOUR_CALM. Connection-level limits (continuation backlog, the hpack
decompression hard cap) and compression errors keep their old semantics.
"""
from __future__ import annotations

import hyperframe.frame
import pytest
from hpack.exceptions import HPACKDecodingError, InvalidTableSizeError, OversizedHeaderListError
from hpack.hpack import Decoder
from hpack.table import table_entry_size

import h2.config
import h2.connection
import h2.errors
import h2.events
import h2.exceptions
from h2.header_block import DecodedHeaderBlock, decode_header_block

from . import helpers

# A small fixed quota so ordinary test blocks clearly cross it.
QUOTA = 256

request_headers = [
    (b":method", b"GET"),
    (b":authority", b"example.com"),
    (b":scheme", b"https"),
    (b":path", b"/"),
]

response_headers = [
    (b":status", b"200"),
    (b"content-length", b"0"),
]

informational_headers = [
    (b":status", b"103"),
]

trailer_headers = [
    (b"trailer-a", b"one"),
]


def block_cost(headers) -> int:
    return sum(table_entry_size(n, v) for n, v in headers)


def server_connection(quota: int | None = QUOTA) -> h2.connection.H2Connection:
    config = h2.config.H2Configuration(
        client_side=False,
        max_inbound_header_list_size=quota,
    )
    c = h2.connection.H2Connection(config=config)
    c.receive_data(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
    c.clear_outbound_data_buffer()
    return c


def parse_single_frame(data: bytes) -> hyperframe.frame.Frame:
    frame, length = hyperframe.frame.Frame.parse_frame_header(
        memoryview(data[:9]),
    )
    frame.parse_body(memoryview(data[9:9 + length]))
    return frame


def raise_hard_cap(c: h2.connection.H2Connection, frame_factory: helpers.FrameFactory,
                   new_cap: int = 2**30) -> None:
    """
    Drive a SETTINGS ACK so that the connection's hpack decompression hard
    cap (SETTINGS_MAX_HEADER_LIST_SIZE) is replaced by ``new_cap``. This lets
    tests exercise blocks whose inflated size dwarfs the quota but must not
    trip the connection-level hard cap.
    """
    c.update_settings({h2.settings.SettingCodes.MAX_HEADER_LIST_SIZE: new_cap})
    ack = frame_factory.build_settings_frame({}, ack=True)
    c.receive_data(ack.serialize())
    c.clear_outbound_data_buffer()


def split_into_header_frames(stream_id: int, block: bytes,
                             max_payload: int = 16384) -> bytes:
    """
    Serialize a header block as a HEADERS frame plus CONTINUATION frames,
    each carrying at most ``max_payload`` bytes, with END_HEADERS on the
    final one.
    """
    pieces = [
        block[i:i + max_payload]
        for i in range(0, len(block), max_payload)
    ]
    first = hyperframe.frame.HeadersFrame(stream_id)
    first.data = pieces[0]
    if len(pieces) == 1:
        first.flags.add("END_HEADERS")
        return first.serialize()

    wire = first.serialize()
    for piece in pieces[1:-1]:
        cf = hyperframe.frame.ContinuationFrame(stream_id)
        cf.data = piece
        wire += cf.serialize()
    last = hyperframe.frame.ContinuationFrame(stream_id)
    last.data = pieces[-1]
    last.flags.add("END_HEADERS")
    return wire + last.serialize()


class TestQuotaBoundaries:
    """
    Point 1: quota accounting and the at/over boundary.
    """

    def test_block_at_exactly_the_quota_is_accepted(self, frame_factory) -> None:
        c = server_connection()
        # One field's cost is 32 + name + value: size its value so that the
        # complete block lands exactly on the quota.
        extra_cost = QUOTA - block_cost(request_headers)
        headers = request_headers + [
            (b"x-pad", b"p" * (extra_cost - 32 - len(b"x-pad"))),
        ]
        assert block_cost(headers) == QUOTA

        f = frame_factory.build_headers_frame(stream_id=1, headers=headers)
        events = c.receive_data(f.serialize())

        assert len(events) == 1
        assert isinstance(events[0], h2.events.RequestReceived)
        assert c.data_to_send() == b""

    def test_block_one_byte_over_the_quota_is_rejected(self, frame_factory) -> None:
        c = server_connection()
        extra_cost = QUOTA - block_cost(request_headers)
        headers = request_headers + [
            (b"x-pad", b"p" * (extra_cost - 32 - len(b"x-pad") + 1)),
        ]
        assert block_cost(headers) == QUOTA + 1

        f = frame_factory.build_headers_frame(stream_id=1, headers=headers)
        events = c.receive_data(f.serialize())

        assert len(events) == 1
        event = events[0]
        assert isinstance(event, h2.events.StreamReset)
        assert event.error_code == h2.errors.ErrorCodes.ENHANCE_YOUR_CALM
        assert event.remote_reset is False

        wire = c.data_to_send()
        rst = parse_single_frame(wire)
        assert isinstance(rst, hyperframe.frame.RstStreamFrame)
        assert rst.stream_id == 1
        assert rst.error_code == h2.errors.ErrorCodes.ENHANCE_YOUR_CALM

    def test_small_block_still_delivered(self, frame_factory) -> None:
        c = server_connection()
        f = frame_factory.build_headers_frame(stream_id=1, headers=request_headers)
        events = c.receive_data(f.serialize())

        assert len(events) == 1
        assert isinstance(events[0], h2.events.RequestReceived)
        assert events[0].headers == request_headers

    def test_quota_counts_overhead_and_both_field_parts(self) -> None:
        decoder = Decoder()
        decoder.max_header_list_size = 2**30
        # Single minimal field: 32 overhead + name + value.
        block = frame_factory_block([(b"n", b"v")])
        result = decode_header_block(decoder, block, soft_limit=34)
        assert not result.rejected
        assert result.inflated_size == 34

        result = decode_header_block(decoder, frame_factory_block([(b"n", b"vv")]), soft_limit=34)
        assert result.rejected
        assert result.inflated_size == 35


def frame_factory_block(headers) -> bytes:
    return helpers.FrameFactory().encoder.encode(headers)


class TestRejectedStreamState:
    """
    Point 3: after rejection the stream is reset and receives no further
    delivered events, while other streams are untouched.
    """

    def test_no_header_event_and_stream_closed(self, frame_factory) -> None:
        c = server_connection()
        big = request_headers + [(b"x-big", b"v" * 400)]
        f = frame_factory.build_headers_frame(stream_id=1, headers=big)
        events = c.receive_data(f.serialize())

        assert all(not isinstance(e, (
            h2.events.RequestReceived,
            h2.events.ResponseReceived,
            h2.events.TrailersReceived,
            h2.events.InformationalResponseReceived,
        )) for e in events)
        assert c.streams[1].closed
        assert c.streams[1].closed_by.name == "SEND_RST_STREAM"

    def test_data_after_rejection_is_not_delivered(self, frame_factory) -> None:
        c = server_connection()
        big = request_headers + [(b"x-big", b"v" * 400)]
        c.receive_data(frame_factory.build_headers_frame(stream_id=1, headers=big).serialize())
        c.clear_outbound_data_buffer()

        data_frame = frame_factory.build_data_frame(
            data=b"payload", flags=["END_STREAM"], stream_id=1,
        )
        events = c.receive_data(data_frame.serialize())

        assert events == []
        # The closed stream auto-emits a STREAM_CLOSED RST_STREAM.
        rst = parse_single_frame(c.data_to_send())
        assert isinstance(rst, hyperframe.frame.RstStreamFrame)
        assert rst.stream_id == 1
        assert rst.error_code == h2.errors.ErrorCodes.STREAM_CLOSED

    def test_other_streams_continue_normally(self, frame_factory) -> None:
        c = server_connection()

        # A good stream first.
        good = frame_factory.build_headers_frame(stream_id=1, headers=request_headers)
        events = c.receive_data(good.serialize())
        assert isinstance(events[0], h2.events.RequestReceived)

        # A rejected stream.
        big = request_headers + [(b"x-big", b"v" * 400)]
        bad = frame_factory.build_headers_frame(stream_id=3, headers=big)
        events = c.receive_data(bad.serialize())
        assert isinstance(events[0], h2.events.StreamReset)

        # Another good stream still delivers normally.
        good2 = frame_factory.build_headers_frame(
            stream_id=5,
            headers=[(n, v if n != b":path" else b"/two") for n, v in request_headers],
        )
        events = c.receive_data(good2.serialize())
        assert len(events) == 1
        assert isinstance(events[0], h2.events.RequestReceived)
        assert events[0].stream_id == 5

    def test_rejection_with_end_stream_does_not_deliver_stream_ended(
        self, frame_factory,
    ) -> None:
        c = server_connection()
        big = request_headers + [(b"x-big", b"v" * 400)]
        f = frame_factory.build_headers_frame(
            stream_id=1, headers=big, flags=["END_STREAM"],
        )
        events = c.receive_data(f.serialize())

        assert not any(isinstance(e, h2.events.StreamEnded) for e in events)
        assert isinstance(events[0], h2.events.StreamReset)
        assert c.streams[1].closed

    def test_rejection_still_processes_priority_flag(self, frame_factory) -> None:
        """
        PRIORITY on a rejected HEADERS frame is stream metadata, not a header
        event: the PriorityUpdated event is still delivered and the RST_STREAM
        is still emitted.
        """
        c = server_connection()
        big = request_headers + [(b"x-big", b"v" * 400)]
        f = frame_factory.build_headers_frame(
            stream_id=1,
            headers=big,
            flags=["PRIORITY"],
            stream_weight=15,
            depends_on=0,
            exclusive=False,
        )
        events = c.receive_data(f.serialize())

        assert isinstance(events[0], h2.events.StreamReset)
        assert isinstance(events[1], h2.events.PriorityUpdated)
        assert events[1].stream_id == 1
        assert events[1].weight == 16
        rst = parse_single_frame(c.data_to_send())
        assert rst.error_code == h2.errors.ErrorCodes.ENHANCE_YOUR_CALM

    def test_rejection_rejects_self_dependency_priority(self, frame_factory) -> None:
        c = server_connection()
        big = request_headers + [(b"x-big", b"v" * 400)]
        f = frame_factory.build_headers_frame(
            stream_id=1,
            headers=big,
            flags=["PRIORITY"],
            stream_weight=15,
            depends_on=1,
            exclusive=False,
        )
        with pytest.raises(h2.exceptions.ProtocolError):
            c.receive_data(f.serialize())
        goaway = parse_single_frame(c.data_to_send())
        assert isinstance(goaway, hyperframe.frame.GoAwayFrame)


class TestDynamicTableSynchronization:
    """
    Point 2: rejected blocks are consumed through END_HEADERS and all of
    their dynamic-table mutations take effect, so later blocks referencing
    entries added at the tail of a rejected block decode correctly.
    """

    def test_entries_added_by_rejected_block_are_referenceable(
        self, frame_factory,
    ) -> None:
        c = server_connection()
        # The rejected block incrementally indexes (b"x-tail", b"t" * 200).
        big = request_headers + [(b"x-tail", b"t" * 200)]
        assert block_cost(big) > QUOTA
        rejected = frame_factory.build_headers_frame(stream_id=1, headers=big)
        events = c.receive_data(rejected.serialize())
        assert isinstance(events[0], h2.events.StreamReset)

        # A later, *small* block reuses the indexed name from the rejected
        # block's tail entry (literal with incremental/non-incremental
        # indexed name). If the table had been reset, the index would be
        # invalid and this would raise a connection ProtocolError.
        follow_up = request_headers + [(b"x-tail", b"u")]
        assert block_cost(follow_up) <= QUOTA
        f = frame_factory.build_headers_frame(stream_id=3, headers=follow_up)
        events = c.receive_data(f.serialize())

        assert len(events) == 1
        assert isinstance(events[0], h2.events.RequestReceived)
        assert (b"x-tail", b"u") in events[0].headers

    def test_table_size_update_inside_rejected_block_is_applied(
        self, frame_factory,
    ) -> None:
        c = server_connection()
        frame_factory.change_table_size(128)
        big = request_headers + [(b"x-big", b"v" * 400)]
        f = frame_factory.build_headers_frame(stream_id=1, headers=big)
        c.receive_data(f.serialize())

        # The table-size update at the head of the rejected block must have
        # been honoured, matching the stock decoder.
        assert c.decoder.header_table_size == 128

        # The encoder and decoder stay in sync: a follow-up block decodes.
        frame_factory.encoder.header_table_size = 128
        follow_up = frame_factory.build_headers_frame(
            stream_id=3, headers=request_headers,
        )
        events = c.receive_data(follow_up.serialize())
        assert isinstance(events[0], h2.events.RequestReceived)

    def test_unit_walker_mutations_match_stock_decoder(self) -> None:
        """
        The bounded walker and the stock hpack decoder leave the dynamic
        table in an identical state after processing the same block.
        """
        headers = request_headers + [(b"x-sync", b"s" * 64), (b"x-other", b"o")]
        encoded = helpers.FrameFactory().encoder.encode(headers)

        stock = Decoder()
        stock.decode(encoded, raw=True)
        bounded = Decoder()
        decode_header_block(bounded, encoded, soft_limit=1)  # always rejected

        assert list(bounded.header_table.dynamic_entries) == \
            list(stock.header_table.dynamic_entries)
        assert bounded.header_table_size == stock.header_table_size


class TestAllHeaderBlockKinds:
    """
    Point 3: requests, responses, informational responses and trailers all
    obey the quota.
    """

    def _client_with_open_stream(self, frame_factory) -> h2.connection.H2Connection:
        config = h2.config.H2Configuration(
            client_side=True,
            max_inbound_header_list_size=QUOTA,
        )
        c = h2.connection.H2Connection(config=config)
        c.initiate_connection()
        c.send_headers(stream_id=1, headers=request_headers)
        c.receive_data(frame_factory.build_settings_frame({}, ack=True).serialize())
        c.clear_outbound_data_buffer()
        return c

    def test_oversized_response_is_rejected(self, frame_factory) -> None:
        c = self._client_with_open_stream(frame_factory)
        big = response_headers + [(b"x-big", b"v" * 400)]
        f = frame_factory.build_headers_frame(stream_id=1, headers=big)
        events = c.receive_data(f.serialize())

        assert isinstance(events[0], h2.events.StreamReset)
        assert not any(isinstance(e, h2.events.ResponseReceived) for e in events)
        rst = parse_single_frame(c.data_to_send())
        assert rst.error_code == h2.errors.ErrorCodes.ENHANCE_YOUR_CALM

    def test_oversized_informational_response_is_rejected(self, frame_factory) -> None:
        c = self._client_with_open_stream(frame_factory)
        big = informational_headers + [(b"x-big", b"v" * 400)]
        f = frame_factory.build_headers_frame(stream_id=1, headers=big)
        events = c.receive_data(f.serialize())

        assert isinstance(events[0], h2.events.StreamReset)
        assert not any(
            isinstance(e, h2.events.InformationalResponseReceived) for e in events
        )
        assert c.streams[1].closed

    def test_oversized_trailers_are_rejected(self, frame_factory) -> None:
        c = self._client_with_open_stream(frame_factory)
        # Final response first.
        ok = frame_factory.build_headers_frame(
            stream_id=1, headers=response_headers,
        )
        events = c.receive_data(ok.serialize())
        assert isinstance(events[0], h2.events.ResponseReceived)

        big = trailer_headers + [(b"x-big", b"v" * 400)]
        f = frame_factory.build_headers_frame(
            stream_id=1, headers=big, flags=["END_STREAM"],
        )
        events = c.receive_data(f.serialize())

        assert isinstance(events[0], h2.events.StreamReset)
        assert not any(isinstance(e, h2.events.TrailersReceived) for e in events)
        assert not any(isinstance(e, h2.events.StreamEnded) for e in events)
        assert c.streams[1].closed

    def test_good_informational_response_still_delivered(self, frame_factory) -> None:
        c = self._client_with_open_stream(frame_factory)
        f = frame_factory.build_headers_frame(
            stream_id=1, headers=informational_headers,
        )
        events = c.receive_data(f.serialize())
        assert isinstance(events[0], h2.events.InformationalResponseReceived)
        assert not c.streams[1].closed

    def test_rejection_on_an_already_open_server_stream(self, frame_factory) -> None:
        """
        A second (trailer) block on an existing open stream is reset through
        the same machinery without disturbing the earlier delivered events.
        """
        c = server_connection()
        first = frame_factory.build_headers_frame(stream_id=1, headers=request_headers)
        earlier = c.receive_data(first.serialize())
        assert isinstance(earlier[0], h2.events.RequestReceived)

        big = trailer_headers + [(b"x-big", b"v" * 400)]
        f = frame_factory.build_headers_frame(
            stream_id=1, headers=big, flags=["END_STREAM"],
        )
        events = c.receive_data(f.serialize())

        assert isinstance(events[0], h2.events.StreamReset)
        assert not any(isinstance(e, h2.events.TrailersReceived) for e in events)
        assert c.streams[1].closed
        assert c.streams[1].closed_by.name == "SEND_RST_STREAM"
        rst = parse_single_frame(c.data_to_send())
        assert rst.error_code == h2.errors.ErrorCodes.ENHANCE_YOUR_CALM


class TestPushPromise:
    """
    PUSH_PROMISE blocks share the decoder and get the same stream-level
    treatment; the promised stream is reset rather than announced.
    """

    def _client(self, frame_factory) -> h2.connection.H2Connection:
        config = h2.config.H2Configuration(
            client_side=True,
            max_inbound_header_list_size=QUOTA,
        )
        c = h2.connection.H2Connection(config=config)
        c.initiate_connection()
        c.send_headers(stream_id=1, headers=request_headers, end_stream=True)
        c.clear_outbound_data_buffer()
        return c

    def test_oversized_push_promise_resets_promised_stream(self, frame_factory) -> None:
        c = self._client(frame_factory)
        big = request_headers + [(b"x-big", b"v" * 400)]
        f = frame_factory.build_push_promise_frame(
            stream_id=1,
            promised_stream_id=2,
            headers=big,
        )
        events = c.receive_data(f.serialize())

        assert not any(isinstance(e, h2.events.PushedStreamReceived) for e in events)
        assert 2 not in c.streams
        rst = parse_single_frame(c.data_to_send())
        assert isinstance(rst, hyperframe.frame.RstStreamFrame)
        assert rst.stream_id == 2
        assert rst.error_code == h2.errors.ErrorCodes.ENHANCE_YOUR_CALM

    def test_good_push_promise_still_announced(self, frame_factory) -> None:
        c = self._client(frame_factory)
        f = frame_factory.build_push_promise_frame(
            stream_id=1,
            promised_stream_id=2,
            headers=request_headers,
        )
        events = c.receive_data(f.serialize())
        assert isinstance(events[0], h2.events.PushedStreamReceived)


class TestContinuationAndFeeding:
    """
    Point 4: the FrameBuffer continuation assembly, connection-level decoder
    and stream handling agree on a single rejection decision, regardless of
    whether the byte stream is fed whole or one byte at a time.
    """

    def test_rejected_block_split_over_continuations(self, frame_factory) -> None:
        c = server_connection()
        big = request_headers + [(b"x-big", b"v" * 400)]
        encoded = frame_factory.encoder.encode(big)
        cut = len(encoded) // 2

        first = hyperframe.frame.HeadersFrame(stream_id=1)
        first.data = encoded[:cut]
        second = frame_factory.build_continuation_frame(
            header_block=encoded[cut:], flags=["END_HEADERS"], stream_id=1,
        )

        events = c.receive_data(first.serialize() + second.serialize())
        assert isinstance(events[0], h2.events.StreamReset)
        rst = parse_single_frame(c.data_to_send())
        assert rst.error_code == h2.errors.ErrorCodes.ENHANCE_YOUR_CALM

    def test_byte_at_a_time_matches_one_shot(self, frame_factory) -> None:
        big = request_headers + [(b"x-big", b"v" * 400)]
        encoded = frame_factory.encoder.encode(big)
        cut = len(encoded) // 2
        first = hyperframe.frame.HeadersFrame(stream_id=1)
        first.data = encoded[:cut]
        second = frame_factory.build_continuation_frame(
            header_block=encoded[cut:], flags=["END_HEADERS"], stream_id=1,
        )
        wire = first.serialize() + second.serialize()

        events_whole = server_connection().receive_data(wire)

        c = server_connection()
        incremental_events = []
        for index in range(len(wire)):
            incremental_events.extend(c.receive_data(wire[index:index + 1]))

        def summarize(events):
            return [
                (type(e).__name__, getattr(e, "stream_id", None),
                 getattr(e, "error_code", None))
                for e in events
            ]

        assert summarize(incremental_events) == summarize(events_whole)
        # Compare wire output explicitly with a second one-shot connection.
        one_shot = server_connection()
        one_shot.receive_data(wire)
        assert c.data_to_send() == one_shot.data_to_send()

    def test_continuation_backlog_limit_still_closes_connection(
        self, frame_factory,
    ) -> None:
        """
        Point 8: the continuation-frame DoS limit is unchanged with the
        quota enabled.
        """
        c = server_connection()
        first = frame_factory.build_headers_frame(
            stream_id=1, headers=request_headers,
        )
        first.flags.discard("END_HEADERS")
        data = first.serialize()

        continuations = []
        for _ in range(64):
            cf = frame_factory.build_continuation_frame(
                header_block=b"", stream_id=1,
            )
            continuations.append(cf.serialize())

        c.receive_data(data)
        with pytest.raises(h2.exceptions.ProtocolError):
            c.receive_data(b"".join(continuations))

        goaway = parse_single_frame(c.data_to_send())
        assert isinstance(goaway, hyperframe.frame.GoAwayFrame)


class TestBoundedRetention:
    """
    Point 5: rejected blocks never accumulate their fields; retained header
    storage stays O(L), even for 1,000 and 100,000 repeated indexed fields.
    """

    @pytest.mark.parametrize("field_count", [1_000, 100_000])
    def test_repeated_indexed_fields_have_bounded_retention(self, field_count) -> None:
        # Seed the dynamic table with one entry, then emit a block that refers
        # to it repeatedly with the indexed representation (each reference is
        # a single 0xbe-style byte: high bit set + index).
        seed_encoder = helpers.FrameFactory().encoder
        seed_block = seed_encoder.encode(
            request_headers + [(b"x-seed", b"s" * 64)],
        )

        decoder = Decoder()
        decoder.max_header_list_size = 2**30
        decoder.decode(seed_block, raw=True)
        seed_index = decoder.header_table.STATIC_TABLE_LENGTH + 1

        attack = bytes([0x80 | seed_index]) * field_count

        result = decode_header_block(decoder, attack, soft_limit=QUOTA)

        assert result.rejected
        # Nothing from the rejected block is retained...
        assert result.headers == []
        # ...but every reference was counted and the block was fully walked.
        per_field = table_entry_size(b"x-seed", b"s" * 64)
        assert result.inflated_size == per_field * field_count
        # Peak retention can never exceed the quota plus one in-flight field.
        assert result.peak_retained_size <= QUOTA + per_field
        # The dynamic table itself only holds what was actually indexed: the
        # seed entries, and nothing for the pure references.
        assert len(decoder.header_table.dynamic_entries) == \
            len(Decoder().header_table.dynamic_entries) + 2

    @pytest.mark.parametrize("field_count", [1_000, 100_000])
    def test_connection_level_repeated_fields_bounded(self, frame_factory, field_count) -> None:
        c = server_connection()
        raise_hard_cap(c, frame_factory)

        # Seed an indexed entry on a good stream.
        c.receive_data(frame_factory.build_headers_frame(
            stream_id=1,
            headers=request_headers + [(b"x-seed", b"s" * 64)],
        ).serialize())
        seed_index = c.decoder.header_table.STATIC_TABLE_LENGTH + 1

        attack = bytes([0x80 | seed_index]) * field_count
        # Split over HEADERS/CONTINUATION so no frame exceeds the inbound
        # frame-size limit.
        wire = split_into_header_frames(stream_id=3, block=attack)

        events = c.receive_data(wire)
        assert isinstance(events[0], h2.events.StreamReset)
        # Only the RST_STREAM is buffered; no giant header list exists.
        rst = parse_single_frame(c.data_to_send())
        assert rst.error_code == h2.errors.ErrorCodes.ENHANCE_YOUR_CALM
        assert len(c.decoder.header_table.dynamic_entries) <= \
            c.local_settings.header_table_size


class TestCompressionErrorsRemainConnectionErrors:
    """
    Point 6: malformed bytes in the remainder of a rejected block are still
    connection-level compression errors -- they must never be swallowed as
    stream-level over-quota.
    """

    def _rejected_prefix(self, frame_factory) -> tuple[h2.connection.H2Connection, bytes]:
        """
        Build an encoded prefix whose fields already cross the quota, leaving
        room to append malformed trailing bytes inside the same header block.
        """
        c = server_connection()
        big = request_headers + [(b"x-big", b"v" * 400)]
        encoded = frame_factory.encoder.encode(big)
        assert block_cost(big) > QUOTA
        return c, encoded

    def test_invalid_index_after_rejection_point(self, frame_factory) -> None:
        c, prefix = self._rejected_prefix(frame_factory)
        # Indexed representation referencing an impossible index (varint that
        # runs far past the table).
        malicious = prefix + b"\xff" * 6

        f = hyperframe.frame.HeadersFrame(stream_id=1)
        f.data = malicious
        f.flags.add("END_HEADERS")

        with pytest.raises(h2.exceptions.ProtocolError):
            c.receive_data(f.serialize())

        goaway = parse_single_frame(c.data_to_send())
        assert isinstance(goaway, hyperframe.frame.GoAwayFrame)
        assert goaway.error_code == h2.errors.ErrorCodes.PROTOCOL_ERROR

    def test_truncated_literal_after_rejection_point(self, frame_factory) -> None:
        c, prefix = self._rejected_prefix(frame_factory)
        # Literal without indexing, name length 10 but no bytes follow.
        malicious = prefix + b"\x00\x0a"

        f = hyperframe.frame.HeadersFrame(stream_id=1)
        f.data = malicious
        f.flags.add("END_HEADERS")

        with pytest.raises(h2.exceptions.ProtocolError):
            c.receive_data(f.serialize())
        goaway = parse_single_frame(c.data_to_send())
        assert goaway.error_code == h2.errors.ErrorCodes.PROTOCOL_ERROR

    def test_illegal_table_size_update_after_rejection_point(
        self, frame_factory,
    ) -> None:
        c, prefix = self._rejected_prefix(frame_factory)
        # Table size update larger than the negotiated maximum (4096):
        # 4097 encoded in the 5-bit prefix form is 3f e2 1f.
        malicious = prefix + b"\x3f\xe2\x1f"

        f = hyperframe.frame.HeadersFrame(stream_id=1)
        f.data = malicious
        f.flags.add("END_HEADERS")

        with pytest.raises(h2.exceptions.ProtocolError):
            c.receive_data(f.serialize())
        goaway = parse_single_frame(c.data_to_send())
        assert goaway.error_code == h2.errors.ErrorCodes.PROTOCOL_ERROR

    def test_table_size_update_after_any_field_is_rejected(self) -> None:
        """
        Mirrors hpack's own rule: a size update after a field is a decoding
        error, including while draining.
        """
        decoder = Decoder()
        decoder.max_header_list_size = 2**30
        encoded = helpers.FrameFactory().encoder.encode(request_headers)
        malicious = encoded + b"\x20"  # size update to 0 after real fields

        with pytest.raises(HPACKDecodingError):
            decode_header_block(decoder, malicious, soft_limit=1)

    def test_unit_level_hpack_error_surface(self) -> None:
        decoder = Decoder()
        decoder.max_header_list_size = 2**30
        with pytest.raises(OversizedHeaderListError):
            # Hard cap tiny: even a small block trips the connection-level
            # cap, regardless of the (larger) soft quota.
            decoder.max_header_list_size = 10
            decode_header_block(
                decoder,
                helpers.FrameFactory().encoder.encode(request_headers),
                soft_limit=2**20,
            )

        decoder = Decoder()
        with pytest.raises(InvalidTableSizeError):
            # 4097 in the 5-bit prefix form exceeds the default maximum of
            # 4096.
            decode_header_block(decoder, b"\x3f\xe2\x1f", soft_limit=2**20)


class TestHardCapAndLegacyBehaviour:
    """
    Point 8: without a quota the old behaviour is preserved; with one, the
    hpack decompression hard cap still closes the connection.
    """

    def test_hard_cap_still_closes_connection_with_quota(self, frame_factory) -> None:
        c = server_connection()
        # The default hard cap is 64kB. Build an HPACK bomb: fill the table
        # then reference one entry far more than 64kB worth of inflated size,
        # while the per-stream quota rejects almost immediately.
        filler = request_headers + [(b"a", b"a" * 4063)]
        c.receive_data(frame_factory.build_headers_frame(
            stream_id=1, headers=filler,
        ).serialize())
        c.clear_outbound_data_buffer()

        attack_frame = hyperframe.frame.HeadersFrame(stream_id=3)
        attack_frame.data = b"\xbe" * 2**14
        attack_frame.flags.add("END_HEADERS")

        with pytest.raises(h2.exceptions.DenialOfServiceError):
            c.receive_data(attack_frame.serialize())

        goaway = parse_single_frame(c.data_to_send())
        assert isinstance(goaway, hyperframe.frame.GoAwayFrame)
        assert goaway.error_code == h2.errors.ErrorCodes.ENHANCE_YOUR_CALM

    def test_disabled_quota_preserves_legacy_oversized_handling(
        self, frame_factory,
    ) -> None:
        config = h2.config.H2Configuration(client_side=False)
        assert config.max_inbound_header_list_size is None
        c = h2.connection.H2Connection(config=config)
        c.receive_data(frame_factory.preamble())
        c.clear_outbound_data_buffer()

        filler = request_headers + [(b"a", b"a" * 4063)]
        c.receive_data(frame_factory.build_headers_frame(
            stream_id=1, headers=filler,
        ).serialize())

        attack_frame = hyperframe.frame.HeadersFrame(stream_id=3)
        attack_frame.data = b"\xbe" * 2**14
        attack_frame.flags.add("END_HEADERS")

        with pytest.raises(h2.exceptions.DenialOfServiceError):
            c.receive_data(attack_frame.serialize())
        goaway = parse_single_frame(c.data_to_send())
        assert goaway.error_code == h2.errors.ErrorCodes.ENHANCE_YOUR_CALM


class TestTwoStackParity:
    """
    Point 8: using the repository's dual-end connection style, non-oversized
    blocks produce exactly the same events with and without the quota.
    """

    @pytest.mark.parametrize("quota", [None, QUOTA, 2**20])
    def test_request_response_event_parity(self, frame_factory, quota) -> None:
        server_config = h2.config.H2Configuration(
            client_side=False, max_inbound_header_list_size=quota,
        )
        client_config = h2.config.H2Configuration(
            client_side=True, max_inbound_header_list_size=quota,
        )

        def run() -> list[h2.events.Event]:
            client = h2.connection.H2Connection(config=client_config)
            server = h2.connection.H2Connection(config=server_config)
            client.initiate_connection()
            server.receive_data(client.data_to_send())
            client.receive_data(server.data_to_send())

            client.send_headers(stream_id=1, headers=request_headers)
            server_events = server.receive_data(client.data_to_send())

            server.send_headers(stream_id=1, headers=response_headers)
            server.send_data(stream_id=1, data=b"", end_stream=True)
            client_events = client.receive_data(server.data_to_send())

            return server_events + client_events

        quota_events = run()
        # Reference run with the historical default configuration.
        old_server = h2.config.H2Configuration(client_side=False)
        old_client = h2.config.H2Configuration(client_side=True)
        client = h2.connection.H2Connection(config=old_client)
        server = h2.connection.H2Connection(config=old_server)
        client.initiate_connection()
        server.receive_data(client.data_to_send())
        client.receive_data(server.data_to_send())
        client.send_headers(stream_id=1, headers=request_headers)
        reference = server.receive_data(client.data_to_send())
        server.send_headers(stream_id=1, headers=response_headers)
        server.send_data(stream_id=1, data=b"", end_stream=True)
        reference += client.receive_data(server.data_to_send())

        assert [type(e).__name__ for e in quota_events] == \
            [type(e).__name__ for e in reference]
        for got, want in zip(quota_events, reference):
            assert getattr(got, "headers", None) == getattr(want, "headers", None)
            assert getattr(got, "stream_id", None) == getattr(want, "stream_id", None)


class TestUnitWalker:
    """
    Direct tests of the single-pass walker, including legacy passthrough.
    """

    def test_none_limit_uses_stock_behaviour(self) -> None:
        encoder = helpers.FrameFactory().encoder
        encoded = encoder.encode(request_headers)
        reference = Decoder().decode(encoded, raw=True)

        decoder = Decoder()
        result = decode_header_block(decoder, encoded, soft_limit=None)
        assert isinstance(result, DecodedHeaderBlock)
        assert not result.rejected
        assert result.headers == reference
        assert result.inflated_size == block_cost(request_headers)
        assert result.peak_retained_size == result.inflated_size

    def test_huffman_and_literal_name_roundtrip(self) -> None:
        from hpack.hpack import Encoder

        encoder = Encoder()
        encoded = encoder.encode([(b"custom-name", b"custom-value")])
        decoder = Decoder()
        result = decode_header_block(decoder, encoded, soft_limit=2**20)
        assert not result.rejected
        assert (b"custom-name", b"custom-value") in result.headers

    def test_empty_block(self) -> None:
        decoder = Decoder()
        result = decode_header_block(decoder, b"", soft_limit=10)
        assert result.headers == []
        assert result.inflated_size == 0
        assert not result.rejected

    def test_plain_literal_name_is_handled(self) -> None:
        # Literal without indexing, plain (non-Huffman) literal name/value.
        encoded = b"\x00\x02ab\x02cd"
        decoder = Decoder()
        result = decode_header_block(decoder, encoded, soft_limit=2**20)
        assert (b"ab", b"cd") in result.headers

    def test_never_indexed_literal_is_preserved(self) -> None:
        from hpack.struct import NeverIndexedHeaderTuple

        encoded = helpers.FrameFactory().encoder.encode(
            [NeverIndexedHeaderTuple(b"secret", b"value")],
        )
        decoder = Decoder()
        result = decode_header_block(decoder, encoded, soft_limit=2**20)
        assert isinstance(result.headers[0], NeverIndexedHeaderTuple)

    def test_final_table_size_assertion_still_runs(self) -> None:
        # Mirrors the stock decoder: once the negotiated maximum has been
        # lowered, the next complete block re-asserts the table size even
        # when the block itself carries no further update.
        decoder = Decoder()
        decode_header_block(decoder, b"\x3a", soft_limit=2**20)  # resize to 26
        assert decoder.header_table_size == 26
        decoder.max_allowed_table_size = 10
        with pytest.raises(InvalidTableSizeError):
            decode_header_block(decoder, b"", soft_limit=2**20)

    def test_incremental_indexing_inside_rejected_block_mutates_table(
        self,
    ) -> None:
        encoder = helpers.FrameFactory().encoder
        big = request_headers + [(b"x-idx", b"i" * 200)]
        encoded = encoder.encode(big)
        decoder = Decoder()
        decoder.max_header_list_size = 2**30
        result = decode_header_block(decoder, encoded, soft_limit=10)
        assert result.rejected
        names = [n for n, _ in decoder.header_table.dynamic_entries]
        assert b"x-idx" in names


class TestRejectionOnTerminalStreams:
    """
    The state-machine fallback in ``reject_received_headers`` for streams
    whose current state does not accept another RECV_HEADERS transition.
    """

    def test_rejection_on_half_closed_remote_stream_emits_rst_only(
        self, frame_factory,
    ) -> None:
        from h2.stream import StreamInputs, StreamState

        c = server_connection()
        # A request ending the remote half of the stream leaves it
        # half-closed (remote); another header block is an invalid transition
        # there.
        f = frame_factory.build_headers_frame(
            stream_id=1, headers=request_headers, flags=["END_STREAM"],
        )
        c.receive_data(f.serialize())
        c.clear_outbound_data_buffer()
        stream = c.streams[1]
        assert stream.state_machine.state == StreamState.HALF_CLOSED_REMOTE

        frames, events = stream.reject_received_headers(
            h2.errors.ErrorCodes.ENHANCE_YOUR_CALM,
        )

        # No user-facing reset event (the state machine refuses a new
        # transition), but the RST_STREAM frame is still produced.
        assert events == []
        assert len(frames) == 1
        assert frames[0].error_code == h2.errors.ErrorCodes.ENHANCE_YOUR_CALM
        # process_input itself drives an invalid transition to CLOSED.
        assert stream.state_machine.state == StreamState.CLOSED
        # The state machine refuses the same input directly as well.
        with pytest.raises(h2.exceptions.ProtocolError):
            stream.state_machine.process_input(StreamInputs.RECV_HEADERS)
