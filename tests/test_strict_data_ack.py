"""
Tests for ``H2Configuration(strict_data_ack=True)`` and
``H2Connection.acknowledge_data_event``.

These tests reuse the repository's ``frame_factory`` fixture (the same one
used by ``test_flow_control_window`` and ``test_stream_reset``) to build
well-formed HTTP/2 frames and inspect the ``WINDOW_UPDATE`` / ``RST_STREAM``
frames emitted by the connection.

The strict mode models a gateway that fans received ``DATA`` events out to
different consumers: processing reports may arrive out of order or be
redelivered, and streams may be reset before every event has been confirmed.
"""
from __future__ import annotations

import copy
import dataclasses
import gc
import weakref

import pytest
from hyperframe.frame import RstStreamFrame, WindowUpdateFrame

import h2.config
import h2.connection
import h2.events
import h2.errors
import h2.stream
from h2.frame_buffer import FrameBuffer


class TestStrictDataAckConfig:
    """
    The new configuration option is opt-in, boolean-checked and defaults off.
    """

    def test_defaults_to_disabled(self) -> None:
        config = h2.config.H2Configuration()
        assert config.strict_data_ack is False

    def test_can_be_enabled(self) -> None:
        config = h2.config.H2Configuration(strict_data_ack=True)
        assert config.strict_data_ack is True

    @pytest.mark.parametrize("value", [None, "True", 1, 0])
    def test_rejects_non_bool_init(self, value: object) -> None:
        with pytest.raises(ValueError):
            h2.config.H2Configuration(strict_data_ack=value)  # type: ignore[arg-type]

    @pytest.mark.parametrize("value", [None, "True", 1])
    def test_rejects_non_bool_attr(self, value: object) -> None:
        config = h2.config.H2Configuration()
        with pytest.raises(ValueError):
            config.strict_data_ack = value  # type: ignore[assignment]


class StrictAckTestBase:
    """
    Shared helpers for the strict-data-ack tests.
    """

    example_request_headers = [
        (b":authority", b"example.com"),
        (b":path", b"/"),
        (b":scheme", b"https"),
        (b":method", b"POST"),
    ]
    example_response_headers = [
        (b":status", b"200"),
        (b"server", b"fake-serv/0.1.0"),
        (b"content-length", b"0"),
    ]

    DEFAULT_FLOW_WINDOW = 65535

    def _server(self, frame_factory, strict: bool = True) -> h2.connection.H2Connection:
        config = h2.config.H2Configuration(
            client_side=False,
            strict_data_ack=strict,
        )
        c = h2.connection.H2Connection(config=config)
        c.initiate_connection()
        c.receive_data(frame_factory.preamble())
        # Drop the initial SETTINGS frame so assertions about later output
        # are exact.
        c.clear_outbound_data_buffer()
        return c

    def _receive_headers(self, c, frame_factory, stream_id: int = 1, headers=None):
        frame = frame_factory.build_headers_frame(
            headers or self.example_request_headers,
            stream_id=stream_id,
        )
        return c.receive_data(frame.serialize())

    def _receive_data_frame(self, c, frame_factory, data: bytes, stream_id: int = 1, **kwargs):
        frame = frame_factory.build_data_frame(data, stream_id=stream_id, **kwargs)
        return c.receive_data(frame.serialize())

    @staticmethod
    def _data_events(events: list[h2.events.Event]) -> list[h2.events.DataReceived]:
        return [event for event in events if isinstance(event, h2.events.DataReceived)]

    @staticmethod
    def _parse_frames(data: bytes) -> list:
        buffer = FrameBuffer(server=False)
        buffer.max_frame_size = 2**24
        buffer.add_data(data)
        return list(buffer)

    @staticmethod
    def _window_update(frame_factory, stream_id: int, increment: int) -> bytes:
        return frame_factory.build_window_update_frame(
            stream_id, increment,
        ).serialize()


class TestStrictDataEventAcknowledgement(StrictAckTestBase):
    """
    Core per-event acknowledgement accounting.
    """

    def test_first_ack_returns_true_and_restores_both_windows(
            self, frame_factory) -> None:
        c = self._server(frame_factory)
        self._receive_headers(c, frame_factory, stream_id=1)
        events = self._receive_data_frame(c, frame_factory, b"some data", stream_id=1)
        event = self._data_events(events)[0]

        assert event.flow_controlled_length == len(b"some data")
        assert c.inbound_flow_control_window == self.DEFAULT_FLOW_WINDOW - 9
        assert c.remote_flow_control_window(1) == self.DEFAULT_FLOW_WINDOW - 9

        assert c.acknowledge_data_event(event) is True

        # The acknowledgement is applied to the window state immediately, even
        # though the frames are only retrieved via data_to_send().
        assert c.inbound_flow_control_window == self.DEFAULT_FLOW_WINDOW
        assert c.remote_flow_control_window(1) == self.DEFAULT_FLOW_WINDOW

        assert c.data_to_send() == (
            self._window_update(frame_factory, 0, 9)
            + self._window_update(frame_factory, 1, 9)
        )

    def test_ack_uses_flow_controlled_length_including_padding(
            self, frame_factory) -> None:
        c = self._server(frame_factory)
        self._receive_headers(c, frame_factory, stream_id=1)
        events = self._receive_data_frame(
            c, frame_factory, b"some data", stream_id=1, padding_len=10,
        )
        event = self._data_events(events)[0]

        # 9 payload bytes + 10 padding bytes + 1 padding-length byte.
        assert event.flow_controlled_length == 20

        assert c.acknowledge_data_event(event) is True

        assert c.data_to_send() == (
            self._window_update(frame_factory, 0, 20)
            + self._window_update(frame_factory, 1, 20)
        )
        assert c.inbound_flow_control_window == self.DEFAULT_FLOW_WINDOW
        assert c.remote_flow_control_window(1) == self.DEFAULT_FLOW_WINDOW

    def test_acks_may_arrive_out_of_order(self, frame_factory) -> None:
        c = self._server(frame_factory)
        self._receive_headers(c, frame_factory, stream_id=1)
        events = c.receive_data(
            frame_factory.build_data_frame(b"aaaa", stream_id=1).serialize()
            + frame_factory.build_data_frame(b"bbbbbb", stream_id=1).serialize(),
        )
        first, second = self._data_events(events)

        # Confirm the second event first, as an out-of-order consumer report.
        assert c.acknowledge_data_event(second) is True
        assert c.data_to_send() == (
            self._window_update(frame_factory, 0, 6)
            + self._window_update(frame_factory, 1, 6)
        )

        assert c.acknowledge_data_event(first) is True
        assert c.data_to_send() == (
            self._window_update(frame_factory, 0, 4)
            + self._window_update(frame_factory, 1, 4)
        )

        assert c.inbound_flow_control_window == self.DEFAULT_FLOW_WINDOW
        assert c.remote_flow_control_window(1) == self.DEFAULT_FLOW_WINDOW

    def test_mutating_event_fields_after_receipt_has_no_effect(
            self, frame_factory) -> None:
        c = self._server(frame_factory)
        self._receive_headers(c, frame_factory, stream_id=1)
        events = self._receive_data_frame(c, frame_factory, b"payload", stream_id=1)
        event = self._data_events(events)[0]

        event.stream_id = 999
        event.flow_controlled_length = 12345
        event.data = b"mutated body"
        event.stream_ended = None

        assert c.acknowledge_data_event(event) is True

        # The captured stream ID (1) and length (7) are used, not the
        # mutated public fields.
        assert c.data_to_send() == (
            self._window_update(frame_factory, 0, 7)
            + self._window_update(frame_factory, 1, 7)
        )

    def test_duplicate_ack_returns_false_without_frames_or_window_change(
            self, frame_factory) -> None:
        c = self._server(frame_factory)
        self._receive_headers(c, frame_factory, stream_id=1)
        events = self._receive_data_frame(c, frame_factory, b"abcdef", stream_id=1)
        event = self._data_events(events)[0]

        assert c.acknowledge_data_event(event) is True
        c.data_to_send()  # drain the first acknowledgement frames

        conn_window_before = c.inbound_flow_control_window
        stream_window_before = c.remote_flow_control_window(1)

        assert c.acknowledge_data_event(event) is False
        assert c.acknowledge_data_event(event) is False

        assert c.data_to_send() == b""
        assert c.inbound_flow_control_window == conn_window_before
        assert c.remote_flow_control_window(1) == stream_window_before

    def test_zero_length_event_emits_no_window_update(self, frame_factory) -> None:
        c = self._server(frame_factory)
        self._receive_headers(c, frame_factory, stream_id=1)
        events = self._receive_data_frame(c, frame_factory, b"", stream_id=1)
        event = self._data_events(events)[0]
        assert event.flow_controlled_length == 0

        assert c.acknowledge_data_event(event) is True
        assert c.data_to_send() == b""
        assert c._strict_data_unacked == {}

    def test_ack_after_end_stream_data_still_returns_stream_window(
            self, frame_factory) -> None:
        c = self._server(frame_factory)
        self._receive_headers(c, frame_factory, stream_id=1)
        events = self._receive_data_frame(
            c, frame_factory, b"end", stream_id=1, flags=["END_STREAM"],
        )
        event = self._data_events(events)[0]
        assert event.stream_ended is not None
        assert isinstance(event.stream_ended, h2.events.StreamEnded)
        # The remote has closed its send direction but the stream is not yet
        # bidirectionally closed, so the stream window is still returned.
        assert c.streams[1].open

        assert c.acknowledge_data_event(event) is True
        assert c.data_to_send() == (
            self._window_update(frame_factory, 0, 3)
            + self._window_update(frame_factory, 1, 3)
        )

    def test_ack_after_bidirectional_normal_close_and_cleanup_returns_connection_only(
            self, frame_factory) -> None:
        c = self._server(frame_factory)
        self._receive_headers(c, frame_factory, stream_id=1)

        first_events = self._receive_data_frame(c, frame_factory, b"a" * 10, stream_id=1)
        second_events = self._receive_data_frame(
            c, frame_factory, b"b" * 10, stream_id=1, flags=["END_STREAM"],
        )
        first = self._data_events(first_events)[0]
        second = self._data_events(second_events)[0]

        # The local application finishes the exchange with a final response
        # carrying END_STREAM: the stream is now closed in both directions.
        c.send_headers(
            stream_id=1,
            headers=self.example_response_headers,
            end_stream=True,
        )
        c.data_to_send()  # drain the response HEADERS

        # Force the connection to clean the closed stream out of self.streams.
        assert c.open_inbound_streams == 0
        assert 1 not in c.streams
        assert c._closed_streams[1] == h2.stream.StreamClosedBy.SEND_END_STREAM

        c.clear_outbound_data_buffer()

        # Events are confirmed only after the stream was fully closed and
        # cleaned up: the connection quota is still returned, but no
        # per-stream WINDOW_UPDATE is emitted.
        assert c.acknowledge_data_event(first) is True
        assert c.acknowledge_data_event(second) is True

        raw = c.data_to_send()
        assert raw == (
            self._window_update(frame_factory, 0, 10)
            + self._window_update(frame_factory, 0, 10)
        )
        frames = self._parse_frames(raw)
        assert all(isinstance(frame, WindowUpdateFrame) for frame in frames)
        assert {frame.stream_id for frame in frames} == {0}
        assert c.inbound_flow_control_window == self.DEFAULT_FLOW_WINDOW
        assert c._strict_data_unacked == {}

        # The events are now duplicates and stay silent.
        assert c.acknowledge_data_event(first) is False
        assert c.acknowledge_data_event(second) is False
        assert c.data_to_send() == b""

    def test_ack_after_bidirectional_close_but_before_cleanup_returns_connection_only(
            self, frame_factory) -> None:
        c = self._server(frame_factory)
        self._receive_headers(c, frame_factory, stream_id=1)
        events = self._receive_data_frame(
            c, frame_factory, b"final", stream_id=1, flags=["END_STREAM"],
        )
        event = self._data_events(events)[0]

        # Both directions are now closed by the final response END_STREAM,
        # but the H2Stream object is still present in c.streams.
        c.send_headers(
            stream_id=1,
            headers=self.example_response_headers,
            end_stream=True,
        )
        c.data_to_send()
        assert 1 in c.streams
        assert c.streams[1].closed
        assert not c.streams[1].open
        c.clear_outbound_data_buffer()

        assert c.acknowledge_data_event(event) is True
        assert c.data_to_send() == self._window_update(frame_factory, 0, 5)

    def test_client_side_strict_ack_works(self, frame_factory) -> None:
        c = h2.connection.H2Connection(
            config=h2.config.H2Configuration(strict_data_ack=True),
        )
        c.initiate_connection()
        c.send_headers(stream_id=1, headers=self.example_request_headers)
        c.clear_outbound_data_buffer()

        response_headers = [
            (b":status", b"200"),
            (b"server", b"fake-serv/0.1.0"),
        ]
        response_headers_frame = frame_factory.build_headers_frame(
            response_headers, stream_id=1,
        )
        body = b"response body"
        data_frame = frame_factory.build_data_frame(body, stream_id=1)
        events = c.receive_data(response_headers_frame.serialize() + data_frame.serialize())
        event = self._data_events(events)[0]

        assert c.acknowledge_data_event(event) is True
        assert c.data_to_send() == (
            self._window_update(frame_factory, 0, len(body))
            + self._window_update(frame_factory, 1, len(body))
        )


class TestStrictDataAckIdentity(StrictAckTestBase):
    """
    Only the exact original DataReceived object of this connection is accepted.
    """

    def _strict_connection_with_event(self, frame_factory):
        c = self._server(frame_factory)
        self._receive_headers(c, frame_factory, stream_id=1)
        events = self._receive_data_frame(c, frame_factory, b"identity", stream_id=1)
        return c, self._data_events(events)[0]

    def test_handmade_event_is_rejected(self, frame_factory) -> None:
        c, _original = self._strict_connection_with_event(frame_factory)
        bad = h2.events.DataReceived(
            stream_id=1, data=b"handmade", flow_controlled_length=8,
        )

        conn_window = c.inbound_flow_control_window
        stream_window = c.remote_flow_control_window(1)
        c.clear_outbound_data_buffer()

        with pytest.raises(ValueError):
            c.acknowledge_data_event(bad)

        assert c.data_to_send() == b""
        assert c.inbound_flow_control_window == conn_window
        assert c.remote_flow_control_window(1) == stream_window

    @pytest.mark.parametrize(
        "copy_factory",
        [
            lambda event: copy.copy(event),
            lambda event: copy.deepcopy(event),
            lambda event: dataclasses.replace(event),
        ],
        ids=["copy.copy", "copy.deepcopy", "dataclasses.replace"],
    )
    def test_copied_event_is_rejected(self, frame_factory, copy_factory) -> None:
        c, original = self._strict_connection_with_event(frame_factory)
        copied = copy_factory(original)

        c.clear_outbound_data_buffer()
        with pytest.raises(ValueError):
            c.acknowledge_data_event(copied)

        # The failed validation left the genuine event usable.
        assert c.data_to_send() == b""
        assert c.acknowledge_data_event(original) is True
        assert c.data_to_send() == (
            self._window_update(frame_factory, 0, len(b"identity"))
            + self._window_update(frame_factory, 1, len(b"identity"))
        )

    def test_event_from_another_connection_is_rejected(self, frame_factory) -> None:
        c1, event1 = self._strict_connection_with_event(frame_factory)
        c2 = self._server(frame_factory)
        # The shared frame factory's HPACK encoder has warmed its dynamic
        # table while building c1's headers; give c2's independent decoder a
        # fresh encoder context, exactly as the repository's own tests do.
        frame_factory.refresh_encoder()
        self._receive_headers(c2, frame_factory, stream_id=1)
        events2 = self._receive_data_frame(c2, frame_factory, b"identity", stream_id=1)
        event2 = self._data_events(events2)[0]

        c1.clear_outbound_data_buffer()
        with pytest.raises(ValueError):
            c1.acknowledge_data_event(event2)

        assert c1.data_to_send() == b""
        # The foreign connection's event is still valid for its own connection.
        assert c2.acknowledge_data_event(event2) is True
        assert c2.data_to_send() != b""
        # The first connection's own event is unaffected.
        assert c1.acknowledge_data_event(event1) is True

    @pytest.mark.parametrize(
        "bad_event",
        [None, object(), h2.events.StreamEnded(stream_id=1), h2.events.WindowUpdated(stream_id=0, delta=1)],
    )
    def test_non_data_events_are_rejected(self, frame_factory, bad_event) -> None:
        c, _ = self._strict_connection_with_event(frame_factory)
        with pytest.raises(ValueError):
            c.acknowledge_data_event(bad_event)  # type: ignore[arg-type]

    def test_new_method_raises_when_strict_mode_disabled(self, frame_factory) -> None:
        c = self._server(frame_factory, strict=False)
        self._receive_headers(c, frame_factory, stream_id=1)
        events = self._receive_data_frame(c, frame_factory, b"legacy", stream_id=1)
        event = self._data_events(events)[0]
        c.clear_outbound_data_buffer()

        with pytest.raises(ValueError):
            c.acknowledge_data_event(event)

        assert c.data_to_send() == b""

        # The legacy flow control API keeps working exactly as before.
        c.acknowledge_received_data(event.flow_controlled_length, stream_id=1)
        c.increment_flow_control_window(increment=5)
        frames = self._parse_frames(c.data_to_send())
        assert any(
            isinstance(frame, WindowUpdateFrame) and frame.stream_id == 0
            and frame.window_increment == 5
            for frame in frames
        )

    @pytest.mark.parametrize(
        "call",
        [
            lambda c: c.acknowledge_received_data(9, stream_id=1),
            lambda c: c.increment_flow_control_window(10),
            lambda c: c.increment_flow_control_window(10, stream_id=1),
        ],
        ids=["acknowledge_received_data", "increment_connection", "increment_stream"],
    )
    def test_legacy_flow_control_methods_raise_in_strict_mode(
            self, frame_factory, call) -> None:
        c = self._server(frame_factory)
        self._receive_headers(c, frame_factory, stream_id=1)
        self._receive_data_frame(c, frame_factory, b"some data", stream_id=1)
        c.clear_outbound_data_buffer()

        conn_window = c.inbound_flow_control_window
        stream_window = c.remote_flow_control_window(1)

        with pytest.raises(ValueError):
            call(c)

        assert c.data_to_send() == b""
        assert c.inbound_flow_control_window == conn_window
        assert c.remote_flow_control_window(1) == stream_window


class TestStrictDataAckReset(StrictAckTestBase):
    """
    Reset streams refund their outstanding event total to the connection.
    """

    def test_local_reset_refunds_aggregate_unacked_total_once(
            self, frame_factory) -> None:
        c = self._server(frame_factory)
        self._receive_headers(c, frame_factory, stream_id=1)
        events = c.receive_data(
            frame_factory.build_data_frame(b"0123456789", stream_id=1).serialize()
            + frame_factory.build_data_frame(b"abcdefghijklmnopqrst", stream_id=1).serialize()
            + frame_factory.build_data_frame(b"z" * 30, stream_id=1).serialize(),
        )
        first, second, third = self._data_events(events)

        # Confirm the middle chunk: its quota is returned immediately and the
        # reset must only refund the two remaining chunks (10 + 30 = 40).
        assert c.acknowledge_data_event(second) is True
        c.data_to_send()  # drain the two WINDOW_UPDATE frames for chunk two

        assert c._strict_data_unacked == {1: 40}
        c.clear_outbound_data_buffer()

        c.reset_stream(1)

        expected_rst = frame_factory.build_rst_stream_frame(
            stream_id=1, error_code=h2.errors.ErrorCodes.NO_ERROR,
        ).serialize()
        expected_update = self._window_update(frame_factory, 0, 40)
        assert c.data_to_send() == expected_rst + expected_update

        assert c.inbound_flow_control_window == self.DEFAULT_FLOW_WINDOW

        # Every outstanding event is now invalid; the acknowledged one is a
        # duplicate. None of these calls changes windows or queues frames.
        assert c.acknowledge_data_event(first) is False
        assert c.acknowledge_data_event(second) is False
        assert c.acknowledge_data_event(third) is False
        assert c.data_to_send() == b""
        assert c._strict_data_unacked == {}

    def test_local_reset_refunds_even_when_events_are_lost(
            self, frame_factory) -> None:
        c = self._server(frame_factory)
        headers = frame_factory.build_headers_frame(self.example_request_headers, stream_id=1)
        payloads = [b"a" * 10, b"b" * 20, b"c" * 30]
        data_blob = b"".join(
            frame_factory.build_data_frame(payload, stream_id=1).serialize()
            for payload in payloads
        )

        events = c.receive_data(headers.serialize() + data_blob)
        data_events = self._data_events(events)
        total = sum(event.flow_controlled_length for event in data_events)
        assert total == 60

        # The application loses the events (for example, the consumer queue
        # is discarded) and never confirms them.
        del data_events, events
        gc.collect()

        assert c.inbound_flow_control_window == self.DEFAULT_FLOW_WINDOW - total
        c.clear_outbound_data_buffer()

        c.reset_stream(1)

        frames = self._parse_frames(c.data_to_send())
        assert len(frames) == 2
        rst, window_update = frames
        assert isinstance(rst, RstStreamFrame)
        assert rst.stream_id == 1
        assert isinstance(window_update, WindowUpdateFrame)
        assert window_update.stream_id == 0
        assert window_update.window_increment == total

        # The connection quota is fully restored even though no event was
        # ever acknowledged.
        assert c.inbound_flow_control_window == self.DEFAULT_FLOW_WINDOW
        assert c._strict_data_unacked == {}

    def test_reset_without_unacked_bytes_emits_no_window_update(
            self, frame_factory) -> None:
        # A stream that only received headers has nothing to refund.
        c = self._server(frame_factory)
        self._receive_headers(c, frame_factory, stream_id=1)
        c.clear_outbound_data_buffer()

        c.reset_stream(1)
        assert c.data_to_send() == frame_factory.build_rst_stream_frame(1).serialize()

        # A stream whose DATA events were all acknowledged also has no
        # outstanding total.
        frame_factory.refresh_encoder()
        c2 = self._server(frame_factory)
        self._receive_headers(c2, frame_factory, stream_id=1)
        events = self._receive_data_frame(c2, frame_factory, b"abc", stream_id=1)
        event = self._data_events(events)[0]
        assert c2.acknowledge_data_event(event) is True
        c2.data_to_send()
        c2.clear_outbound_data_buffer()

        c2.reset_stream(1)
        assert c2.data_to_send() == frame_factory.build_rst_stream_frame(1).serialize()
        assert c2.acknowledge_data_event(event) is False

    def test_remote_reset_refunds_total_and_invalidates_events(
            self, frame_factory) -> None:
        c = self._server(frame_factory)
        self._receive_headers(c, frame_factory, stream_id=1)
        self._receive_headers(c, frame_factory, stream_id=3)
        events1 = self._receive_data_frame(c, frame_factory, b"x" * 12, stream_id=1)
        events3 = self._receive_data_frame(c, frame_factory, b"y" * 7, stream_id=3)
        event1 = self._data_events(events1)[0]
        event3 = self._data_events(events3)[0]
        c.clear_outbound_data_buffer()

        rst = frame_factory.build_rst_stream_frame(
            stream_id=1, error_code=h2.errors.ErrorCodes.CANCEL,
        )
        reset_events = c.receive_data(rst.serialize())
        assert any(
            isinstance(event, h2.events.StreamReset) and event.stream_id == 1
            for event in reset_events
        )

        # Only the connection WINDOW_UPDATE for stream 1's total is queued;
        # a received RST_STREAM is not answered with another RST_STREAM.
        assert c.data_to_send() == self._window_update(frame_factory, 0, 12)

        assert c.acknowledge_data_event(event1) is False
        assert c.data_to_send() == b""

        # Other streams keep working normally.
        assert c.acknowledge_data_event(event3) is True
        assert c.data_to_send() == (
            self._window_update(frame_factory, 0, 7)
            + self._window_update(frame_factory, 3, 7)
        )
        assert c.inbound_flow_control_window == self.DEFAULT_FLOW_WINDOW

    def test_data_and_reset_in_same_receive_call_invalidates_data_event(
            self, frame_factory) -> None:
        c = self._server(frame_factory)
        headers = frame_factory.build_headers_frame(self.example_request_headers, stream_id=1)
        data = frame_factory.build_data_frame(b"z" * 15, stream_id=1)
        rst = frame_factory.build_rst_stream_frame(stream_id=1)

        events = c.receive_data(
            headers.serialize() + data.serialize() + rst.serialize(),
        )

        data_events = self._data_events(events)
        reset_events = [
            event for event in events if isinstance(event, h2.events.StreamReset)
        ]
        assert len(data_events) == 1
        assert len(reset_events) == 1
        event = data_events[0]

        # The reset refunded the DATA bytes in the same receive_data() call.
        assert c.data_to_send() == self._window_update(frame_factory, 0, 15)

        # The DATA event returned by that very call is now invalid.
        assert c.acknowledge_data_event(event) is False
        assert c.data_to_send() == b""
        assert c._strict_data_unacked == {}

    def test_reset_of_one_stream_does_not_affect_other_streams(
            self, frame_factory) -> None:
        c = self._server(frame_factory)
        events: list[h2.events.DataReceived] = []
        for stream_id, payload in ((1, b"one"), (3, b"three"), (5, b"five!!")):
            self._receive_headers(c, frame_factory, stream_id=stream_id)
            batch = self._receive_data_frame(c, frame_factory, payload, stream_id=stream_id)
            events.extend(self._data_events(batch))
        by_id = {event.stream_id: event for event in events}

        c.reset_stream(3)
        frames = self._parse_frames(c.data_to_send())
        assert isinstance(frames[0], RstStreamFrame)
        assert frames[0].stream_id == 3
        refund = frames[1]
        assert isinstance(refund, WindowUpdateFrame)
        assert refund.stream_id == 0
        assert refund.window_increment == len(b"three")

        assert c.acknowledge_data_event(by_id[3]) is False

        assert c.acknowledge_data_event(by_id[1]) is True
        assert c.acknowledge_data_event(by_id[5]) is True
        raw = c.data_to_send()
        parsed = self._parse_frames(raw)
        stream_updates = [
            frame for frame in parsed
            if isinstance(frame, WindowUpdateFrame) and frame.stream_id != 0
        ]
        assert sorted((frame.stream_id, frame.window_increment) for frame in stream_updates) == [
            (1, 3), (5, 6),
        ]

    def test_ack_after_reset_and_stream_cleanup_returns_false(
            self, frame_factory) -> None:
        c = self._server(frame_factory)
        self._receive_headers(c, frame_factory, stream_id=1)
        events = self._receive_data_frame(c, frame_factory, b"gone", stream_id=1)
        event = self._data_events(events)[0]

        c.reset_stream(1)
        c.data_to_send()  # drain RST + refund WINDOW_UPDATE

        # Clean the closed stream out of c.streams into _closed_streams, as
        # the application would by querying the open-stream counts.
        assert c.open_inbound_streams == 0
        assert 1 not in c.streams
        assert c._closed_streams[1] == h2.stream.StreamClosedBy.SEND_RST_STREAM
        c.clear_outbound_data_buffer()

        assert c.acknowledge_data_event(event) is False
        assert c.data_to_send() == b""
        assert c.inbound_flow_control_window == self.DEFAULT_FLOW_WINDOW

    def test_remote_rst_after_local_reset_does_not_double_refund(
            self, frame_factory) -> None:
        c = self._server(frame_factory)
        self._receive_headers(c, frame_factory, stream_id=1)
        events = self._receive_data_frame(c, frame_factory, b"once", stream_id=1)
        event = self._data_events(events)[0]

        c.reset_stream(1)
        reset_output = c.data_to_send()
        frames = self._parse_frames(reset_output)
        assert len(frames) == 2
        assert isinstance(frames[1], WindowUpdateFrame)
        assert frames[1].window_increment == 4
        assert c.inbound_flow_control_window == self.DEFAULT_FLOW_WINDOW

        # The peer's RST_STREAM arrives after our local reset; the stream is
        # already CLOSED and the ledger was consumed by the local refund.
        rst = frame_factory.build_rst_stream_frame(stream_id=1)
        later_events = c.receive_data(rst.serialize())
        assert later_events == []
        assert c.data_to_send() == b""

        assert c.acknowledge_data_event(event) is False
        assert c.data_to_send() == b""
        assert c.inbound_flow_control_window == self.DEFAULT_FLOW_WINDOW


class TestStrictDataAckUsageAndLifecycle(StrictAckTestBase):
    """
    End-to-end gateway-style usage and the memory/state bounds required by the
    specification.
    """

    def test_gateway_fanout_out_of_order_duplicates_and_reset(
            self, frame_factory) -> None:
        """
        Usage example: enable strict acknowledgement, hand each returned
        DataReceived to a consumer, and let consumers confirm in completion
        order. Retries may confirm the same event twice; a reset refunds
        anything consumers never reported.
        """
        c = h2.connection.H2Connection(
            config=h2.config.H2Configuration(client_side=False, strict_data_ack=True),
        )
        c.initiate_connection()
        c.receive_data(frame_factory.preamble())
        c.clear_outbound_data_buffer()

        headers1 = frame_factory.build_headers_frame(
            self.example_request_headers, stream_id=1,
        )
        headers3 = frame_factory.build_headers_frame(
            self.example_request_headers, stream_id=3,
        )
        chunks = [
            (1, b"alpha"),   # 5 bytes
            (1, b"beta!!"),  # 6 bytes
            (3, b"gamma"),   # 5 bytes
            (3, b"delta!!"),  # 7 bytes
        ]
        blob = headers1.serialize() + headers3.serialize() + b"".join(
            frame_factory.build_data_frame(data, stream_id=stream_id).serialize()
            for stream_id, data in chunks
        )
        events = c.receive_data(blob)
        data_events = self._data_events(events)
        assert len(data_events) == 4

        # Consumers finish in arbitrary order; the first report is redelivered
        # by the gateway's retry logic.
        completion_order = [
            data_events[3],  # stream 3, 7 bytes
            data_events[1],  # stream 1, 6 bytes
            data_events[0],  # stream 1, 5 bytes
            data_events[2],  # stream 3, 5 bytes
        ]
        assert [c.acknowledge_data_event(event) for event in completion_order] == [
            True, True, True, True,
        ]
        assert c.acknowledge_data_event(completion_order[0]) is False

        frames = self._parse_frames(c.data_to_send())
        connection_updates = [
            frame for frame in frames
            if isinstance(frame, WindowUpdateFrame) and frame.stream_id == 0
        ]
        stream_updates = [
            frame for frame in frames
            if isinstance(frame, WindowUpdateFrame) and frame.stream_id != 0
        ]
        assert len(connection_updates) == 4
        assert len(stream_updates) == 4
        assert sum(frame.window_increment for frame in connection_updates) == 23
        assert sum(frame.window_increment for frame in stream_updates) == 23
        assert c._strict_data_unacked == {}

        # A later stream whose consumer is gone is reset: the unconfirmed
        # total is refunded to the connection in one WINDOW_UPDATE.
        headers5 = frame_factory.build_headers_frame(
            self.example_request_headers, stream_id=5,
        )
        lost_data = frame_factory.build_data_frame(b"lost-bytes", stream_id=5)
        lost_events = c.receive_data(headers5.serialize() + lost_data.serialize())
        lost_event = self._data_events(lost_events)[0]

        c.reset_stream(5)
        reset_frames = self._parse_frames(c.data_to_send())
        assert isinstance(reset_frames[0], RstStreamFrame)
        assert reset_frames[0].stream_id == 5
        refund = reset_frames[1]
        assert isinstance(refund, WindowUpdateFrame)
        assert refund.stream_id == 0
        assert refund.window_increment == len(b"lost-bytes")

        assert c.acknowledge_data_event(lost_event) is False
        assert c._strict_data_unacked == {}

    def test_connection_does_not_strongly_reference_events(
            self, frame_factory) -> None:
        c = self._server(frame_factory)
        headers = frame_factory.build_headers_frame(
            self.example_request_headers, stream_id=1,
        )
        data = frame_factory.build_data_frame(b"weak-reference-me", stream_id=1)

        event_ref: weakref.ref[h2.events.DataReceived] | None = None

        def receive_and_ack() -> h2.events.DataReceived:
            nonlocal event_ref
            events = c.receive_data(headers.serialize() + data.serialize())
            event = self._data_events(events)[0]
            event_ref = weakref.ref(event)
            assert c.acknowledge_data_event(event) is True
            return event

        event = receive_and_ack()
        assert event_ref is not None
        assert event_ref() is event

        # Drop the application's reference; the connection must not keep the
        # event (or its ticket/payload) alive.
        del event
        gc.collect()
        assert event_ref() is None

        # The connection's strict-mode state contains only the per-stream
        # aggregate ledger and the per-connection token.
        assert c._strict_data_unacked == {}
        assert not hasattr(c, "_strict_data_events")
        assert not hasattr(c, "_strict_data_tickets")

    def test_ledger_does_not_accumulate_with_acknowledged_events(
            self, frame_factory) -> None:
        c = self._server(frame_factory)
        self._receive_headers(c, frame_factory, stream_id=1)

        chunk_size = 100
        chunk_count = 200
        events: list[h2.events.DataReceived] = []
        for index in range(chunk_count):
            frame = frame_factory.build_data_frame(
                bytes([index % 256]) * chunk_size, stream_id=1,
            )
            batch = c.receive_data(frame.serialize())
            events.extend(self._data_events(batch))

        assert len(events) == chunk_count
        assert c._strict_data_unacked == {1: chunk_count * chunk_size}

        for event in events:
            assert c.acknowledge_data_event(event) is True

        assert c._strict_data_unacked == {}

        frames = self._parse_frames(c.data_to_send())
        updates = [frame for frame in frames if isinstance(frame, WindowUpdateFrame)]
        assert len(updates) == 2 * chunk_count
        assert all(frame.window_increment == chunk_size for frame in updates)
        assert sum(f.window_increment for f in updates if f.stream_id == 0) == chunk_count * chunk_size
        assert sum(f.window_increment for f in updates if f.stream_id == 1) == chunk_count * chunk_size

        # Confirming every event a second time is cheap and leaves no state.
        for event in events:
            assert c.acknowledge_data_event(event) is False
        assert c.data_to_send() == b""
        assert c._strict_data_unacked == {}

    def test_ledger_drains_across_many_reset_streams(self, frame_factory) -> None:
        c = self._server(frame_factory)
        stream_count = 64
        for stream_id in range(1, 2 * stream_count, 2):
            self._receive_headers(c, frame_factory, stream_id=stream_id)
            self._receive_data_frame(
                c, frame_factory, b"x" * 16, stream_id=stream_id,
            )

        assert len(c._strict_data_unacked) == stream_count

        for stream_id in range(1, 2 * stream_count, 2):
            c.reset_stream(stream_id)

        assert c._strict_data_unacked == {}
        raw = c.data_to_send()
        frames = self._parse_frames(raw)
        connection_updates = [
            frame for frame in frames
            if isinstance(frame, WindowUpdateFrame) and frame.stream_id == 0
        ]
        assert len(connection_updates) == stream_count
        assert all(frame.window_increment == 16 for frame in connection_updates)
        assert sum(frame.window_increment for frame in connection_updates) == stream_count * 16
