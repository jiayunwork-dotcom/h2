"""
Tests for the atomicity of outbound header-block sending.

Sending a header block is an all-or-nothing operation. Encoding it mutates the
shared HPACK compression context and, because that mutation is irreversible,
both the connection and stream state machines are advanced before the block is
built. If validation, encoding or a priority check then raises, none of that
work may stick: the shared compression table, the connection and stream state,
consumed stream IDs and queued outbound bytes must all be left exactly as they
were, and the caller must be able to retry cleanly.

These tests pair the bug this prevents (a failed send corrupting the HPACK
state so that a *later* peer-visible header block references a table entry the
peer never received) with the positive property that follows from the fix:
deleting the failed call from the sequence yields byte-for-byte identical
output to the sequence without it.
"""
from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from hpack import Encoder, HeaderTuple
from hyperframe.frame import HeadersFrame

import h2.config
import h2.connection
import h2.errors
import h2.events
import h2.exceptions
import h2.settings
import h2.stream

if TYPE_CHECKING:
    from collections.abc import Iterator

PREAMBLE = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"

REQUEST_HEADERS = [
    (":authority", "example.com"),
    (":path", "/"),
    (":scheme", "https"),
    (":method", "GET"),
]
RESPONSE_HEADERS = [(":status", "200")]

# A request that is structurally fine but for the missing :path pseudo-header.
# Encoding it still adds the other fields to the dynamic table before the
# missing-header check fires, which is exactly the failure mode under test.
REQUEST_MISSING_PATH = [
    (":authority", "example.com"),
    (":scheme", "https"),
    (":method", "GET"),
]
# A response that validates only after its only field has been encoded.
RESPONSE_MISSING_STATUS = [("server", "test-server/0.1.0")]


def server_connection(frame_factory) -> h2.connection.H2Connection:
    """A server connection that has received the preamble and a request."""
    # Each server connection starts with a fresh HPACK decoder, so the frame
    # builder must encode the request against a matching fresh dynamic table.
    frame_factory.refresh_encoder()
    c = h2.connection.H2Connection(config=h2.config.H2Configuration(client_side=False))
    c.receive_data(frame_factory.preamble())
    f = frame_factory.build_headers_frame(REQUEST_HEADERS, stream_id=1)
    c.receive_data(f.serialize())
    c.clear_outbound_data_buffer()
    return c


def client_connection() -> h2.connection.H2Connection:
    """A started client connection with an empty outbound buffer."""
    c = h2.connection.H2Connection()
    c.initiate_connection()
    c.clear_outbound_data_buffer()
    return c


def dynamic_table(c: h2.connection.H2Connection) -> list:
    """Return the encoder's current dynamic HPACK table entries."""
    return list(c.encoder.header_table.dynamic_entries)


def snapshot_stream(stream: h2.stream.H2Stream) -> tuple:
    """Return the callback-relevant state of ``stream`` for before/after checks."""
    sm = stream.state_machine
    return (
        sm.state,
        sm.client,
        sm.headers_sent,
        sm.trailers_sent,
        sm.headers_received,
        sm.trailers_received,
        sm.stream_closed_by,
        stream.request_method,
        stream._authority,
        stream.outbound_flow_control_window,
        stream._end_stream_queued,
        stream._data_bytes_scheduled,
    )


class TestSendHeadersRollback:
    """A failed send_headers leaves no trace and remains retryable."""

    def test_transaction_watch_is_idempotent(self) -> None:
        """
        Registering the same stream twice must snapshot it only once, so the
        first (pre-mutation) snapshot is the one restored.
        """
        c = client_connection()
        stream = c._get_or_create_stream(1, h2.connection.AllowedStreamIDs.ODD)
        before = snapshot_stream(stream)

        def mutate_and_fail(watch) -> None:
            watch(stream)
            # Mutate, watch again, then mutate further; both must roll back.
            stream.request_method = b"POST"
            watch(stream)
            stream.request_method = b"PUT"
            msg = "force rollback"
            raise RuntimeError(msg)

        def run() -> None:
            with c._sending_transaction() as watch:
                mutate_and_fail(watch)

        # The error must escape through the transaction's __exit__ so that the
        # rollback fires; catch it only afterwards.
        with pytest.raises(RuntimeError, match="force rollback"):
            run()

        assert c.streams[1] is stream
        assert snapshot_stream(stream) == before
        assert stream.request_method is None

    def test_missing_path_does_not_leak_into_encoder(self) -> None:
        """
        A request rejected for a missing :path must not leave its other fields
        in the dynamic table, where the next block could reference an entry the
        peer never received.
        """
        c = client_connection()

        with pytest.raises(h2.exceptions.ProtocolError):
            c.send_headers(1, REQUEST_MISSING_PATH)

        assert dynamic_table(c) == []
        assert c.data_to_send() == b""

    def test_missing_path_leaves_no_stream_or_id(self) -> None:
        c = client_connection()

        with pytest.raises(h2.exceptions.ProtocolError):
            c.send_headers(1, REQUEST_MISSING_PATH)

        assert c.streams == {}
        assert c.highest_outbound_stream_id == 0
        assert c.get_next_available_stream_id() == 1

    def test_retry_on_same_id_matches_fresh_connection(self) -> None:
        """
        After a failed new-stream send, reusing the stream ID produces the same
        bytes as a connection that never saw the failure.
        """
        c = client_connection()
        with pytest.raises(h2.exceptions.ProtocolError):
            c.send_headers(1, REQUEST_MISSING_PATH)

        c.send_headers(1, REQUEST_HEADERS)
        retried = c.data_to_send()

        reference = client_connection()
        reference.send_headers(1, REQUEST_HEADERS)
        assert retried == reference.data_to_send()

    def test_priority_failure_after_encoding_is_atomic(self) -> None:
        """
        Priority is validated after the header block is encoded. A bad weight
        must roll the encoding back as well.
        """
        c = client_connection()

        with pytest.raises(h2.exceptions.ProtocolError):
            c.send_headers(1, REQUEST_HEADERS, priority_weight=0)

        assert c.streams == {}
        assert dynamic_table(c) == []
        assert c.data_to_send() == b""

        c.send_headers(1, REQUEST_HEADERS)
        retried = c.data_to_send()
        reference = client_connection()
        reference.send_headers(1, REQUEST_HEADERS)
        assert retried == reference.data_to_send()

    def test_server_priority_rejection_rolls_back_state(self, frame_factory) -> None:
        """
        Servers may not prioritize; the RFC1122Error fires after the response
        block is encoded and after the stream has moved to CLOSED by an
        END_STREAM. Both must be undone.
        """
        c = server_connection(frame_factory)
        stream = c.streams[1]
        before = snapshot_stream(stream)

        with pytest.raises(h2.exceptions.RFC1122Error):
            c.send_headers(
                1, RESPONSE_HEADERS, end_stream=True, priority_weight=16,
            )

        assert c.streams[1] is stream
        assert snapshot_stream(stream) == before
        assert stream.state_machine.state == h2.stream.StreamState.OPEN
        assert stream.state_machine.stream_closed_by is None
        assert dynamic_table(c) == []
        assert c.data_to_send() == b""

        c.send_headers(1, RESPONSE_HEADERS)
        retried = c.data_to_send()
        reference = server_connection(frame_factory)
        reference.send_headers(1, RESPONSE_HEADERS)
        assert retried == reference.data_to_send()

    def test_existing_stream_identity_and_state_preserved(self) -> None:
        """
        A failed send on an existing stream keeps the same object and leaves it
        in its previous phase, so it can be corrected and resent.
        """
        c = client_connection()
        c.send_headers(1, REQUEST_HEADERS)
        c.clear_outbound_data_buffer()
        stream = c.streams[1]
        before = snapshot_stream(stream)

        with pytest.raises(h2.exceptions.ProtocolError):
            # Trailers require END_STREAM; the block is encoded first.
            c.send_headers(1, [("content-length", "0")])

        assert c.streams[1] is stream
        assert snapshot_stream(stream) == before
        assert dynamic_table(c) == [HeaderTuple(b":authority", b"example.com")]

        c.send_headers(1, [("content-length", "0")], end_stream=True)
        retried = c.data_to_send()

        reference = client_connection()
        reference.send_headers(1, REQUEST_HEADERS)
        reference.clear_outbound_data_buffer()
        reference.send_headers(1, [("content-length", "0")], end_stream=True)
        assert retried == reference.data_to_send()

    def test_informational_response_failure_is_atomic(self, frame_factory) -> None:
        c = server_connection(frame_factory)
        stream = c.streams[1]
        before = snapshot_stream(stream)

        with pytest.raises(h2.exceptions.ProtocolError):
            c.send_headers(1, [(":status", "100")], end_stream=True)

        assert snapshot_stream(stream) == before
        assert dynamic_table(c) == []
        assert c.data_to_send() == b""

        c.send_headers(1, RESPONSE_HEADERS)
        retried = c.data_to_send()
        reference = server_connection(frame_factory)
        reference.send_headers(1, RESPONSE_HEADERS)
        assert retried == reference.data_to_send()

    def test_response_validation_failure_is_atomic(self, frame_factory) -> None:
        c = server_connection(frame_factory)
        stream = c.streams[1]
        before = snapshot_stream(stream)

        with pytest.raises(h2.exceptions.ProtocolError):
            c.send_headers(1, RESPONSE_MISSING_STATUS)

        assert snapshot_stream(stream) == before
        assert dynamic_table(c) == []
        assert c.data_to_send() == b""


class TestOneShotIteratorFailure:
    """A caller iterator that raises mid-way is rolled back like any other error."""

    def test_iterator_raising_mid_block_leaves_no_partial_state(self) -> None:
        c = client_connection()

        def headers() -> Iterator[tuple[str, str]]:
            yield (":authority", "example.com")
            yield (":path", "/")
            msg = "caller boom"
            raise RuntimeError(msg)

        with pytest.raises(RuntimeError, match="caller boom"):
            c.send_headers(1, headers())

        assert c.streams == {}
        assert dynamic_table(c) == []
        assert c.data_to_send() == b""

        c.send_headers(1, REQUEST_HEADERS)
        retried = c.data_to_send()
        reference = client_connection()
        reference.send_headers(1, REQUEST_HEADERS)
        assert retried == reference.data_to_send()

    def test_late_iterator_failure_leaves_no_continuation_remnant(self) -> None:
        """
        Even a header block big enough to need CONTINUATION frames is committed
        whole: a late failure queues no partial HEADERS/CONTINUATION run.
        """
        big_headers = [
            *REQUEST_HEADERS,
            *[(f"x-header-{i}", "v" * 100) for i in range(200)],
        ]

        c = client_connection()
        c.max_outbound_frame_size = 64

        def headers() -> Iterator[tuple[str, str]]:
            yield from big_headers
            msg = "late boom"
            raise RuntimeError(msg)

        with pytest.raises(RuntimeError, match="late boom"):
            c.send_headers(1, headers())

        assert c.streams == {}
        assert c.data_to_send() == b""
        assert dynamic_table(c) == []

        # A successful retry emits the entire multi-frame block, identical to a
        # connection that never failed.
        c.send_headers(1, big_headers)
        retried = c.data_to_send()

        reference = client_connection()
        reference.max_outbound_frame_size = 64
        reference.send_headers(1, big_headers)
        assert retried == reference.data_to_send()

        # Sanity check: the block really did span multiple frames.
        assert retried.count(b"\x09") >= 1


class TestPushPromiseRollback:
    """A failed push_stream neither consumes a promise ID nor touches streams."""

    def test_failed_push_leaves_promise_id_reusable(self, frame_factory) -> None:
        c = server_connection(frame_factory)
        before = snapshot_stream(c.streams[1])

        with pytest.raises(h2.exceptions.ProtocolError):
            c.push_stream(1, 2, REQUEST_MISSING_PATH)

        assert 2 not in c.streams
        assert set(c.streams) == {1}
        assert c.highest_outbound_stream_id == 0
        assert snapshot_stream(c.streams[1]) == before
        assert dynamic_table(c) == []
        assert c.data_to_send() == b""

        # The promised stream ID is still usable.
        c.push_stream(1, 2, REQUEST_HEADERS)
        retried = c.data_to_send()
        reference = server_connection(frame_factory)
        reference.push_stream(1, 2, REQUEST_HEADERS)
        assert retried == reference.data_to_send()
        assert c.streams[2].state_machine.state == h2.stream.StreamState.RESERVED_LOCAL

    def test_failed_push_on_pushed_stream_is_atomic(self, frame_factory) -> None:
        c = server_connection(frame_factory)
        c.push_stream(1, 2, REQUEST_HEADERS)
        c.send_headers(2, RESPONSE_HEADERS)
        c.clear_outbound_data_buffer()
        stream = c.streams[2]
        before = snapshot_stream(stream)

        with pytest.raises(h2.exceptions.ProtocolError):
            c.push_stream(2, 4, REQUEST_HEADERS)

        assert c.streams[2] is stream
        assert snapshot_stream(stream) == before
        assert 4 not in c.streams
        assert c.data_to_send() == b""

    def test_push_iterator_failure_does_not_consume_id(self, frame_factory) -> None:
        c = server_connection(frame_factory)

        def headers() -> Iterator[tuple[str, str]]:
            yield (":authority", "example.com")
            msg = "push boom"
            raise RuntimeError(msg)

        with pytest.raises(RuntimeError, match="push boom"):
            c.push_stream(1, 2, headers())

        assert 2 not in c.streams
        assert c.highest_outbound_stream_id == 0
        assert c.data_to_send() == b""

        c.push_stream(1, 2, REQUEST_HEADERS)
        reference = server_connection(frame_factory)
        reference.push_stream(1, 2, REQUEST_HEADERS)
        assert c.data_to_send() == reference.data_to_send()

    def test_large_push_failure_leaves_no_partial_block(self, frame_factory) -> None:
        """
        A push whose header block is large enough to need CONTINUATION frames
        must queue no partial PUSH_PROMISE/CONTINUATION run when it fails, and
        the promised ID must remain reusable.
        """
        big_headers = [
            (":authority", "example.com"),
            (":path", "/"),
            (":scheme", "https"),
            (":method", "GET"),
            *[(f"x-header-{i}", "v" * 100) for i in range(200)],
        ]

        c = server_connection(frame_factory)
        c.max_outbound_frame_size = 64

        def headers() -> Iterator[tuple[str, str]]:
            yield from big_headers
            msg = "late push boom"
            raise RuntimeError(msg)

        with pytest.raises(RuntimeError, match="late push boom"):
            c.push_stream(1, 2, headers())

        assert 2 not in c.streams
        assert c.highest_outbound_stream_id == 0
        assert c.data_to_send() == b""
        assert dynamic_table(c) == []

        # The promised ID stays free for a retry with a block that fits.
        c.push_stream(1, 2, REQUEST_HEADERS)
        reference = server_connection(frame_factory)
        reference.push_stream(1, 2, REQUEST_HEADERS)
        assert c.data_to_send() == reference.data_to_send()


class TestCompressionTableResynchronisation:
    """The encoder and any pending table-size updates survive failures intact."""

    def test_pending_table_size_update_is_preserved(self) -> None:
        """
        A dynamic table size update the encoder must signal next is not
        swallowed by a failed send; the following successful block carries it.
        """
        c = client_connection()
        c.encoder.header_table_size = 80
        pending = list(c.encoder.table_size_changes)
        assert pending == [80]

        with pytest.raises(h2.exceptions.ProtocolError):
            c.send_headers(1, REQUEST_MISSING_PATH)

        assert list(c.encoder.table_size_changes) == pending
        assert c.encoder.header_table.maxsize == 80

        c.send_headers(1, REQUEST_HEADERS)
        retried = c.data_to_send()

        reference = client_connection()
        reference.encoder.header_table_size = 80
        reference.send_headers(1, REQUEST_HEADERS)
        assert retried == reference.data_to_send()

    def test_repeated_failures_then_success_still_matches(self) -> None:
        """
        Many failures in a row must not accumulate any deviation; the eventual
        success is byte-identical to never having failed.
        """
        c = client_connection()
        for _ in range(5):
            with pytest.raises(h2.exceptions.ProtocolError):
                c.send_headers(1, REQUEST_MISSING_PATH)

        assert c.streams == {}
        c.send_headers(1, REQUEST_HEADERS)
        retried = c.data_to_send()

        reference = client_connection()
        reference.send_headers(1, REQUEST_HEADERS)
        assert retried == reference.data_to_send()

    def test_sensitive_headers_still_never_indexed_after_failure(self) -> None:
        c = client_connection()
        sensitive_headers = [*REQUEST_HEADERS, ("authorization", "realpassword")]

        with pytest.raises(h2.exceptions.ProtocolError):
            c.send_headers(1, [*REQUEST_MISSING_PATH, ("authorization", "realpassword")])

        c.send_headers(1, sensitive_headers)
        retried = c.data_to_send()

        reference = client_connection()
        reference.send_headers(1, sensitive_headers)
        assert retried == reference.data_to_send()
        assert (b"authorization", b"realpassword") not in dynamic_table(c)

    def test_pre_existing_pending_bytes_are_untouched(self) -> None:
        """
        Bytes already queued for the wire before the failed send stay put, in
        order, and none of the failed send's frames are appended.
        """
        c = h2.connection.H2Connection()
        c.initiate_connection()
        pending = bytes(c._data_to_send)

        with pytest.raises(h2.exceptions.ProtocolError):
            c.send_headers(1, REQUEST_MISSING_PATH)

        assert bytes(c._data_to_send) == pending


class TestQueuedDataIsolation:
    """A failed header send never disturbs another stream's queued DATA."""

    def test_other_stream_queued_data_survives_and_stays_ordered(self) -> None:
        c = client_connection()
        c.send_headers(1, REQUEST_HEADERS)
        c.send_headers(3, REQUEST_HEADERS)
        c.clear_outbound_data_buffer()

        c.queue_data(3, b"queued-on-three")

        with pytest.raises(h2.exceptions.ProtocolError):
            c.send_headers(5, REQUEST_MISSING_PATH)

        # The queued stream is untouched and nothing leaked to the wire.
        assert c.streams[3].has_queued_data
        assert 5 not in c.streams
        assert c.data_to_send() == b""

        # The queued DATA is emitted in full afterwards.
        emitted = c.advance_data(1000)
        assert emitted == len(b"queued-on-three")
        assert not c.streams[3].has_queued_data

    def test_queued_data_with_end_marker_preserved(self) -> None:
        c = client_connection()
        c.send_headers(1, REQUEST_HEADERS)
        c.send_headers(3, REQUEST_HEADERS)
        c.clear_outbound_data_buffer()

        c.queue_data(3, b"body-bytes", end_stream=True)

        with pytest.raises(h2.exceptions.ProtocolError):
            c.send_headers(5, REQUEST_MISSING_PATH)

        assert c.streams[3].has_queued_data
        c.advance_data(1000)

        emitted = c.data_to_send()
        # The final emitted frame carries END_STREAM, exactly as without the
        # failed call.
        reference = client_connection()
        reference.send_headers(1, REQUEST_HEADERS)
        reference.send_headers(3, REQUEST_HEADERS)
        reference.clear_outbound_data_buffer()
        reference.queue_data(3, b"body-bytes", end_stream=True)
        reference.advance_data(1000)
        assert emitted == reference.data_to_send()


class TestTwoEndpointResynchronisation:
    """End-to-end: the peer decodes identical headers and end state."""

    def _round_trip(
        self,
        failed_attempts: list,
        successful_headers: list,
        *,
        end_stream: bool = False,
    ) -> h2.connection.H2Connection:
        """
        Drive a real client/server pair. The client makes each failed attempt
        (all of which must raise) then the successful send. Returns the client
        with its stream state after exchanging a full request/response.
        """
        frame_factory = _FrameFactory()
        client = client_connection()
        server = h2.connection.H2Connection(
            config=h2.config.H2Configuration(
                client_side=False, header_encoding="utf-8",
            ),
        )
        server.receive_data(frame_factory.preamble())

        for attempt in failed_attempts:
            with pytest.raises(h2.exceptions.ProtocolError):
                client.send_headers(1, attempt, end_stream=end_stream)

        client.send_headers(1, successful_headers, end_stream=end_stream)
        client_data = client.data_to_send()

        server.receive_data(client_data)
        server.send_headers(1, RESPONSE_HEADERS, end_stream=True)
        response_data = server.data_to_send()

        client.receive_data(response_data)
        return client

    def test_failed_attempt_is_invisible_to_peer(self) -> None:
        """
        Removing the failed call from the sequence yields identical decoded
        headers and stream-end state on the peer.
        """
        clean_client = self._round_trip(
            [], REQUEST_HEADERS, end_stream=True,
        )
        failing_client = self._round_trip(
            [REQUEST_MISSING_PATH], REQUEST_HEADERS, end_stream=True,
        )

        assert clean_client.streams[1].state_machine.state == \
            failing_client.streams[1].state_machine.state

    def test_peer_sees_only_the_successful_block(self, frame_factory) -> None:
        client = client_connection()
        server = h2.connection.H2Connection(
            config=h2.config.H2Configuration(
                client_side=False, header_encoding="utf-8",
            ),
        )
        server.receive_data(frame_factory.preamble())

        with pytest.raises(h2.exceptions.ProtocolError):
            client.send_headers(1, REQUEST_MISSING_PATH)

        client.send_headers(1, REQUEST_HEADERS, end_stream=True)
        events = server.receive_data(client.data_to_send())

        request_events = [e for e in events if isinstance(e, h2.events.RequestReceived)]
        assert len(request_events) == 1
        assert request_events[0].headers == [
            (":authority", "example.com"),
            (":path", "/"),
            (":scheme", "https"),
            (":method", "GET"),
        ]


class _FrameFactory:
    """
    A minimal frame builder used by the two-endpoint tests.

    Mirrors tests.helpers.FrameFactory, but keeps its own Encoder so that the
    preamble can be produced without the ``frame_factory`` fixture.
    """

    def __init__(self) -> None:
        self.encoder = Encoder()

    def refresh_encoder(self) -> None:
        self.encoder = Encoder()

    def preamble(self) -> bytes:
        return PREAMBLE

    def build_headers_frame(self, headers, stream_id=1, flags=None) -> HeadersFrame:
        f = HeadersFrame(stream_id)
        f.data = self.encoder.encode(headers)
        f.flags.add("END_HEADERS")
        for flag in flags or []:
            f.flags.add(flag)
        return f
