"""
test_data_queue
~~~~~~~~~~~~~~~

Tests for the queued, weighted-fair outbound DATA scheduler added to
``H2Connection``: ``queue_data``, ``set_data_weight`` and ``advance_data``.

The tests exercise both the connection-level API and its interaction with the
legacy ``send_data``/``end_stream`` entry points, and check the exact frame
sequences produced through the repository ``FrameFactory`` helpers.
"""
from __future__ import annotations

import pytest
from hyperframe.frame import DataFrame, Frame, RstStreamFrame

import h2.config
import h2.connection
import h2.errors
import h2.events
import h2.exceptions
import h2.settings
from h2.stream import StreamState

REQUEST_HEADERS = [
    (b":authority", b"example.com"),
    (b":path", b"/"),
    (b":scheme", b"https"),
    (b":method", b"GET"),
]


def parse_frames(data: bytes) -> list[Frame]:
    """Parse a raw byte stream back into hyperframe frames."""
    frames: list[Frame] = []
    view = memoryview(data)
    while view:
        frame, length = Frame.parse_frame_header(view[:9])
        frame.parse_body(view[9:9 + length])
        frames.append(frame)
        view = view[9 + length:]
    return frames


def drain(c: h2.connection.H2Connection) -> list[Frame]:
    """Return and parse everything currently buffered on the connection."""
    return parse_frames(c.data_to_send())


def data_frames(frames: list[Frame]) -> list[DataFrame]:
    return [f for f in frames if isinstance(f, DataFrame)]


class TestQueueBasics:
    """Enqueueing, weight validation and budget validation."""

    def _connection(self) -> h2.connection.H2Connection:
        c = h2.connection.H2Connection()
        c.initiate_connection()
        for stream_id in (1, 3, 5):
            c.send_headers(stream_id, REQUEST_HEADERS)
        c.clear_outbound_data_buffer()
        return c

    def test_queue_emits_nothing_until_advanced(self) -> None:
        """
        Queueing data does not build frames and does not touch flow control.
        """
        c = self._connection()
        window_before = c.outbound_flow_control_window
        stream_window_before = c.streams[1].outbound_flow_control_window

        c.queue_data(1, b"hello world")

        assert c.data_to_send() == b""
        assert c.outbound_flow_control_window == window_before
        assert c.streams[1].outbound_flow_control_window == stream_window_before
        assert c.streams[1].queued_data_length == len(b"hello world")

    def test_advance_returns_payload_bytes_emitted(self) -> None:
        """
        ``advance_data`` returns the number of payload bytes actually emitted.
        """
        c = self._connection()
        c.queue_data(1, b"0123456789")

        assert c.advance_data(4) == 4
        assert c.advance_data(100) == 6
        assert c.advance_data(100) == 0

    def test_advance_respects_budget(self) -> None:
        """
        A single ``advance_data`` call emits at most ``budget`` payload bytes.
        """
        c = self._connection()
        c.queue_data(1, b"x" * 100)

        emitted = c.advance_data(17)
        frames = data_frames(drain(c))

        assert emitted == 17
        assert sum(len(f.data) for f in frames) == 17

    @pytest.mark.parametrize("bad_budget", [0, -1, -100])
    def test_advance_rejects_non_positive_budget(self, bad_budget) -> None:
        c = self._connection()
        with pytest.raises(ValueError):
            c.advance_data(bad_budget)

    @pytest.mark.parametrize("bad_budget", [1.0, "1", None, True])
    def test_advance_rejects_non_integer_budget(self, bad_budget) -> None:
        c = self._connection()
        with pytest.raises(TypeError):
            c.advance_data(bad_budget)

    @pytest.mark.parametrize("weight", [1, 2, 128, 256])
    def test_valid_weights_accepted(self, weight) -> None:
        c = self._connection()
        c.set_data_weight(1, weight)
        assert c.streams[1].data_weight == weight

    @pytest.mark.parametrize("bad_weight", [0, 257, -1])
    def test_out_of_range_weight_rejected(self, bad_weight) -> None:
        c = self._connection()
        with pytest.raises(ValueError):
            c.set_data_weight(1, bad_weight)

    @pytest.mark.parametrize("bad_weight", [1.0, "1", None, True])
    def test_non_integer_weight_rejected(self, bad_weight) -> None:
        c = self._connection()
        with pytest.raises(TypeError):
            c.set_data_weight(1, bad_weight)

    def test_unknown_stream_queue_rejected(self) -> None:
        c = self._connection()
        with pytest.raises(h2.exceptions.NoSuchStreamError):
            c.queue_data(7, b"data")

    def test_queue_on_closed_stream_rejected(self) -> None:
        c = self._connection()
        c.reset_stream(1)
        with pytest.raises(h2.exceptions.StreamClosedError):
            c.queue_data(1, b"data")


class TestFraming:
    """Frame slicing by window and maximum frame size."""

    def _connection(self) -> h2.connection.H2Connection:
        c = h2.connection.H2Connection()
        c.initiate_connection()
        c.send_headers(1, REQUEST_HEADERS)
        c.clear_outbound_data_buffer()
        return c

    def test_respects_max_frame_size(self) -> None:
        c = self._connection()
        c.queue_data(1, b"x" * 100)

        c.advance_data(100)

        frames = data_frames(drain(c))
        assert [len(f.data) for f in frames] == [100]
        # The connection's default frame limit is 16384.
        c2 = self._connection()
        c2.queue_data(1, b"x" * (c2.max_outbound_frame_size + 50))
        c2.advance_data(c2.max_outbound_frame_size + 50)
        frames = data_frames(drain(c2))
        assert all(f.body_len <= c2.max_outbound_frame_size for f in frames)
        assert sum(len(f.data) for f in frames) == c2.max_outbound_frame_size + 50

    def test_respects_connection_window(self) -> None:
        c = self._connection()
        c.outbound_flow_control_window = 5
        c.queue_data(1, b"x" * 100)

        emitted = c.advance_data(100)
        assert emitted == 5
        assert c.outbound_flow_control_window == 0
        assert c.streams[1].outbound_flow_control_window == 65530
        assert sum(len(f.data) for f in data_frames(drain(c))) == 5

    def test_respects_stream_window(self) -> None:
        c = self._connection()
        c.streams[1].outbound_flow_control_window = 5
        c.queue_data(1, b"x" * 100)

        emitted = c.advance_data(100)
        assert emitted == 5
        assert c.streams[1].outbound_flow_control_window == 0
        assert c.outbound_flow_control_window == 65530

    def test_no_window_precharged_at_queue_time(self) -> None:
        """
        Queueing does not reserve window: a partial send leaves the remaining
        window correct and the unsent bytes are not pre-debited.
        """
        c = self._connection()
        c.outbound_flow_control_window = 10
        c.streams[1].outbound_flow_control_window = 10
        c.queue_data(1, b"x" * 100)

        assert c.advance_data(4) == 4
        assert c.outbound_flow_control_window == 6
        assert c.streams[1].outbound_flow_control_window == 6
        # Nothing beyond what was emitted has been debited.
        assert c.streams[1].queued_data_length == 96

    def test_blocked_stream_skipped_others_progress(self) -> None:
        """
        A stream with a zero (or negative) window must not block writable
        streams.
        """
        c = self._connection()
        c.send_headers(3, REQUEST_HEADERS)
        c.clear_outbound_data_buffer()
        c.queue_data(1, b"A" * 10)
        c.queue_data(3, b"B" * 10)
        c.streams[1].outbound_flow_control_window = 0

        emitted = c.advance_data(10)
        frames = data_frames(drain(c))
        assert emitted == 10
        assert {f.stream_id for f in frames} == {3}

    def test_negative_stream_window_skipped(self) -> None:
        """
        A stream driven negative by SETTINGS_INITIAL_WINDOW_SIZE is skipped,
        not clamped, and other streams still progress.
        """
        c = self._connection()
        c.send_headers(3, REQUEST_HEADERS)
        c.clear_outbound_data_buffer()
        c.queue_data(1, b"A" * 10)
        c.queue_data(3, b"B" * 10)
        c.streams[1].outbound_flow_control_window = -20

        emitted = c.advance_data(10)
        frames = data_frames(drain(c))
        assert emitted == 10
        assert {f.stream_id for f in frames} == {3}
        # The negative window was not silently clamped.
        assert c.streams[1].outbound_flow_control_window == -20

    def test_window_update_resumes_blocked_stream(self, frame_factory) -> None:
        """
        After flow control is restored, previously skipped data is emitted.
        """
        c = self._connection()
        c.queue_data(1, b"x" * 10)
        c.streams[1].outbound_flow_control_window = 0

        assert c.advance_data(10) == 0

        f = frame_factory.build_window_update_frame(1, 10)
        c.receive_data(f.serialize())
        c.clear_outbound_data_buffer()

        assert c.advance_data(10) == 10
        assert sum(len(f.data) for f in data_frames(drain(c))) == 10

    def test_settings_increase_resumes_blocked_stream(self, frame_factory) -> None:
        """
        A SETTINGS_INITIAL_WINDOW_SIZE increase re-schedules streams that were
        previously skipped for lack of window.
        """
        c = self._connection()
        c.queue_data(1, b"x" * 10)
        c.streams[1].outbound_flow_control_window = 0
        assert c.advance_data(10) == 0

        f = frame_factory.build_settings_frame(
            {h2.settings.SettingCodes.INITIAL_WINDOW_SIZE: 100000},
        )
        c.receive_data(f.serialize())
        c.clear_outbound_data_buffer()

        assert c.advance_data(10) == 10
        assert sum(len(f.data) for f in data_frames(drain(c))) == 10


class TestOrderingAndEndStream:
    """Per-stream ordering and END_STREAM semantics."""

    def _connection(self) -> h2.connection.H2Connection:
        c = h2.connection.H2Connection()
        c.initiate_connection()
        c.send_headers(1, REQUEST_HEADERS)
        c.clear_outbound_data_buffer()
        return c

    def test_bytes_delivered_in_order(self) -> None:
        c = self._connection()
        c.queue_data(1, b"first")
        c.queue_data(1, b"second")
        c.advance_data(100)

        frames = data_frames(drain(c))
        # Either one frame or several, the concatenation is byte-identical.
        assert b"".join(f.data for f in frames) == b"firstsecond"

    def test_end_stream_only_on_last_segment(self) -> None:
        c = self._connection()
        c.queue_data(1, b"hello world", end_stream=True)

        c.advance_data(5)
        first = data_frames(drain(c))
        assert [f.data for f in first] == [b"hello"]
        assert "END_STREAM" not in first[0].flags

        c.advance_data(100)
        rest = data_frames(drain(c))
        assert b"".join(f.data for f in rest) == b" world"
        assert "END_STREAM" in rest[-1].flags

    def test_empty_queue_without_end_is_a_noop(self) -> None:
        """
        Queueing empty data without an END_STREAM marker adds nothing and
        leaves the stream schedulable only if it already had queued bytes.
        """
        c = self._connection()
        c.queue_data(1, b"")
        assert c.streams[1].queued_data_length == 0
        assert not c.streams[1].has_queued_data
        assert c.advance_data(10) == 0

    def test_empty_end_stream_marker_completes(self) -> None:
        c = self._connection()
        c.queue_data(1, b"", end_stream=True)

        c.advance_data(10)
        frames = data_frames(drain(c))
        assert len(frames) == 1
        assert frames[0].data == b""
        assert "END_STREAM" in frames[0].flags
        assert c.streams[1].state_machine.state == StreamState.HALF_CLOSED_LOCAL

    def test_end_stream_after_queued_body(self) -> None:
        c = self._connection()
        c.queue_data(1, b"body")

        c.advance_data(100)
        assert not any("END_STREAM" in f.flags for f in data_frames(drain(c)))

        # The user now decides to finish the stream.
        c.queue_data(1, b"", end_stream=True)
        c.advance_data(100)
        frames = data_frames(drain(c))
        assert len(frames) == 1
        assert "END_STREAM" in frames[0].flags

    def test_append_after_end_stream_rejected(self) -> None:
        c = self._connection()
        c.queue_data(1, b"body", end_stream=True)

        with pytest.raises(h2.exceptions.ProtocolError):
            c.queue_data(1, b"more")

    def test_append_after_empty_end_stream_rejected(self) -> None:
        c = self._connection()
        c.queue_data(1, b"", end_stream=True)

        with pytest.raises(h2.exceptions.ProtocolError):
            c.queue_data(1, b"more")


class TestWeightedFairness:
    """The weighted-fair scheduling bound."""

    def _connection(self, stream_ids) -> h2.connection.H2Connection:
        c = h2.connection.H2Connection()
        c.initiate_connection()
        for stream_id in stream_ids:
            c.send_headers(stream_id, REQUEST_HEADERS)
        c.clear_outbound_data_buffer()
        return c

    def _run(self, c, streams, weights, budget, rounds):
        for stream_id in streams:
            c.set_data_weight(stream_id, weights[stream_id])
        for stream_id in streams:
            c.queue_data(stream_id, b"x" * 2_000_000)
        # Give everything plenty of window so fairness, not flow control, is
        # what is being measured.
        c.outbound_flow_control_window = 2**28
        for stream_id in streams:
            c.streams[stream_id].outbound_flow_control_window = 2**28

        sent = dict.fromkeys(streams, 0)
        kept = dict.fromkeys(streams, True)
        worst = 0
        for _ in range(rounds):
            if not any(kept.values()):
                break
            c.advance_data(budget)
            for frame in data_frames(drain(c)):
                sent[frame.stream_id] += len(frame.data)
                if c.streams[frame.stream_id].queued_data_length == 0:
                    kept[frame.stream_id] = False
            if all(kept.values()):
                weighted = [sent[s] / weights[s] for s in streams]
                worst = max(worst, max(weighted) - min(weighted))
        return sent, worst

    def test_bound_holds_with_one_byte_advances(self) -> None:
        """
        The central guarantee: with a fixed frame limit F and continuously
        writable, continuously backlogged streams, the served payload divided
        by weight differs between any two streams by at most F. This must hold
        even when advancing one byte at a time, which requires the scheduler
        to remember progress between calls.
        """
        c = self._connection([1, 3, 5])
        weights = {1: 1, 3: 2, 5: 5}
        sent, worst = self._run(c, [1, 3, 5], weights, budget=1, rounds=1000)

        assert worst <= c.max_outbound_frame_size
        # Distinct weights produce distinct service: not silently equalised.
        assert sent[5] > sent[3] > sent[1]

    @pytest.mark.parametrize("budget", [3, 37, 4096])
    def test_bound_holds_for_varied_budgets(self, budget) -> None:
        c = self._connection([1, 3, 5])
        weights = {1: 1, 3: 2, 5: 5}
        _, worst = self._run(c, [1, 3, 5], weights, budget=budget, rounds=200)
        assert worst <= c.max_outbound_frame_size

    def test_progress_is_not_reset_between_calls(self) -> None:
        """
        Advancing repeatedly must not reset a stream's scheduling credit; the
        stream that was served least keeps getting the next turn.
        """
        c = self._connection([1, 3])
        c.queue_data(1, b"a" * 1000)
        c.queue_data(3, b"b" * 1000)
        c.set_data_weight(1, 1)
        c.set_data_weight(3, 4)

        counts = {1: 0, 3: 0}
        for _ in range(100):
            c.advance_data(1)
            for frame in data_frames(drain(c)):
                counts[frame.stream_id] += 1

        # The heavier stream should be served markedly more often.
        assert counts[3] > counts[1]

    def test_weight_change_takes_effect(self) -> None:
        """
        A weight change re-keys the stream without losing its queued data.
        """
        c = self._connection([1, 3])
        c.queue_data(1, b"a" * 1000)
        c.queue_data(3, b"b" * 1000)
        c.set_data_weight(1, 1)
        c.set_data_weight(3, 1)
        c.advance_data(100)
        drain(c)

        c.set_data_weight(1, 8)
        counts = {1: 0, 3: 0}
        for _ in range(200):
            c.advance_data(1)
            for frame in data_frames(drain(c)):
                counts[frame.stream_id] += len(frame.data)

        assert counts[1] > counts[3]


class TestLegacyInterop:
    """Interaction with the pre-existing send_data/end_stream entry points."""

    def _connection(self) -> h2.connection.H2Connection:
        c = h2.connection.H2Connection()
        c.initiate_connection()
        c.send_headers(1, REQUEST_HEADERS)
        c.clear_outbound_data_buffer()
        return c

    def test_send_data_behind_queue(self) -> None:
        """
        Bytes added through the legacy ``send_data`` while data is queued must
        not overtake the queued bytes.
        """
        c = self._connection()
        c.queue_data(1, b"AAAA")
        c.send_data(1, b"BB")

        # Nothing was emitted directly: the legacy bytes joined the queue.
        assert c.data_to_send() == b""

        c.advance_data(100)
        assert b"".join(f.data for f in data_frames(drain(c))) == b"AAAABB"

    def test_end_stream_behind_queue(self) -> None:
        """
        ``end_stream`` while data is queued queues an empty marker behind it.
        """
        c = self._connection()
        c.queue_data(1, b"XXXX")
        c.end_stream(1)

        assert c.data_to_send() == b""
        c.advance_data(100)
        frames = data_frames(drain(c))
        assert [f.data for f in frames] == [b"XXXX", b""]
        assert "END_STREAM" in frames[-1].flags

    def test_send_data_blocked_by_queued_stream_still_orders(self) -> None:
        """
        A legacy ``send_data`` that would be legal on its own is still ordered
        behind queued data even if the queue is flow-control blocked.
        """
        c = self._connection()
        c.queue_data(1, b"first")
        c.streams[1].outbound_flow_control_window = 0
        c.send_data(1, b"second")

        assert c.data_to_send() == b""
        assert c.streams[1].queued_data_length == len(b"firstsecond")

    def test_legacy_send_data_unchanged_without_queue(self) -> None:
        """
        Without queued data the legacy frame-size / flow-control behaviour is
        unchanged.
        """
        c = self._connection()
        with pytest.raises(h2.exceptions.FlowControlError):
            c.outbound_flow_control_window = 5
            c.send_data(1, b"some data")

        c.outbound_flow_control_window = 65535
        with pytest.raises(h2.exceptions.FrameTooLargeError):
            c.send_data(1, b"x" * (c.max_outbound_frame_size + 1))

    def test_legacy_send_data_padding_rejected_when_queued(self) -> None:
        c = self._connection()
        c.queue_data(1, b"queued")
        with pytest.raises(h2.exceptions.ProtocolError):
            c.send_data(1, b"data", pad_length=1)

    def test_stream_level_send_data_padding_rejected_when_queued(self) -> None:
        """
        The stream-level ``send_data`` rejects padding when bytes are already
        queued, since a padded frame cannot be re-sliced without changing the
        wire semantics.
        """
        c = self._connection()
        c.queue_data(1, b"queued")
        stream = c.streams[1]
        with pytest.raises(h2.exceptions.ProtocolError):
            stream.send_data(b"data", pad_length=1)

    def test_stream_level_send_data_appends_to_queue(self) -> None:
        """
        Calling the stream-level ``send_data`` directly while data is queued
        appends to the queue rather than emitting out of order.
        """
        c = self._connection()
        c.queue_data(1, b"queued")
        stream = c.streams[1]
        assert stream.send_data(b"later") == []
        assert stream.queued_data_length == len(b"queuedlater")

        # The scheduler still knows about the stream.
        c.advance_data(100)
        assert b"".join(f.data for f in data_frames(drain(c))) == b"queuedlater"

    def test_legacy_frame_bytes_identical_when_not_queued(self, frame_factory) -> None:
        c = self._connection()
        c.send_data(1, b"some data", end_stream=True)
        expected = frame_factory.build_data_frame(
            b"some data", flags=["END_STREAM"],
        ).serialize()
        assert c.data_to_send() == expected


class TestResetInvalidation:
    """Local and remote resets discard queued data."""

    def _client(self) -> h2.connection.H2Connection:
        c = h2.connection.H2Connection()
        c.initiate_connection()
        c.send_headers(1, REQUEST_HEADERS)
        c.clear_outbound_data_buffer()
        return c

    def test_local_reset_discards_queue(self, frame_factory) -> None:
        c = self._client()
        c.queue_data(1, b"payload", end_stream=True)

        c.reset_stream(1)
        frames = drain(c)
        assert [type(f) for f in frames] == [RstStreamFrame]
        assert not data_frames(frames)

        assert c.advance_data(1000) == 0

    def test_window_update_after_local_reset_does_not_revive(self, frame_factory) -> None:
        c = self._client()
        c.queue_data(1, b"payload", end_stream=True)
        c.reset_stream(1)
        drain(c)

        f = frame_factory.build_window_update_frame(1, 1000)
        c.receive_data(f.serialize())
        c.clear_outbound_data_buffer()

        assert c.advance_data(1000) == 0
        assert c.data_to_send() == b""

    def test_remote_reset_discards_queue(self, frame_factory) -> None:
        config = h2.config.H2Configuration(client_side=False)
        c = h2.connection.H2Connection(config=config)
        c.initiate_connection()
        c.receive_data(frame_factory.preamble())
        f = frame_factory.build_headers_frame(REQUEST_HEADERS)
        c.receive_data(f.serialize())
        c.clear_outbound_data_buffer()

        c.queue_data(1, b"response body", end_stream=True)

        rst = frame_factory.build_rst_stream_frame(
            1, h2.errors.ErrorCodes.CANCEL,
        )
        c.receive_data(rst.serialize())
        c.clear_outbound_data_buffer()

        assert c.advance_data(1000) == 0
        assert c.data_to_send() == b""

    def test_remote_reset_window_update_does_not_revive(self, frame_factory) -> None:
        config = h2.config.H2Configuration(client_side=False)
        c = h2.connection.H2Connection(config=config)
        c.initiate_connection()
        c.receive_data(frame_factory.preamble())
        f = frame_factory.build_headers_frame(REQUEST_HEADERS)
        c.receive_data(f.serialize())
        c.clear_outbound_data_buffer()
        c.queue_data(1, b"response body", end_stream=True)

        rst = frame_factory.build_rst_stream_frame(1, h2.errors.ErrorCodes.CANCEL)
        c.receive_data(rst.serialize())
        c.clear_outbound_data_buffer()

        wuf = frame_factory.build_window_update_frame(1, 1000)
        c.receive_data(wuf.serialize())
        c.clear_outbound_data_buffer()

        assert c.advance_data(1000) == 0
        assert c.data_to_send() == b""


class TestTwoStackIntegration:
    """End-to-end: a client with queued DATA feeds a real server."""

    def test_client_streams_interleave_and_server_receives(self, frame_factory) -> None:
        client = h2.connection.H2Connection()
        client.initiate_connection()
        client.send_headers(1, REQUEST_HEADERS)
        client.send_headers(3, REQUEST_HEADERS)

        client.set_data_weight(1, 1)
        client.set_data_weight(3, 3)
        client.queue_data(1, b"a" * 50, end_stream=True)
        client.queue_data(3, b"b" * 50, end_stream=True)

        server = h2.connection.H2Connection(
            config=h2.config.H2Configuration(client_side=False),
        )

        # Deliver the client's preamble, SETTINGS and request HEADERS to the
        # server, then feed the server's response (its SETTINGS) back.
        server.receive_data(client.data_to_send())
        client.receive_data(server.data_to_send())

        received: dict[int, bytearray] = {1: bytearray(), 3: bytearray()}
        ended: set[int] = set()

        for _ in range(100):
            if not (client.streams[1].has_queued_data or
                    client.streams[3].has_queued_data):
                break
            client.advance_data(7)
            payload = client.data_to_send()
            if not payload:
                continue
            for event in server.receive_data(payload):
                if isinstance(event, h2.events.DataReceived):
                    received[event.stream_id] += event.data
                elif isinstance(event, h2.events.StreamEnded):
                    ended.add(event.stream_id)

        assert bytes(received[1]) == b"a" * 50
        assert bytes(received[3]) == b"b" * 50
        assert ended == {1, 3}


class TestSchedulerInternals:
    """Direct checks of the accounting exposed for maintenance."""

    def test_accounting_only_counts_emitted_bytes(self) -> None:
        c = h2.connection.H2Connection()
        c.initiate_connection()
        c.send_headers(1, REQUEST_HEADERS)
        c.clear_outbound_data_buffer()

        c.queue_data(1, b"x" * 20)
        assert c.streams[1]._data_bytes_scheduled == 0

        c.advance_data(5)
        assert c.streams[1]._data_bytes_scheduled == 5
        c.advance_data(5)
        assert c.streams[1]._data_bytes_scheduled == 10
        drain(c)

    def test_empty_marker_not_starved_by_zero_connection_window(self) -> None:
        """
        A queued empty END_STREAM marker consumes no flow control, so it can
        complete even when the connection window is exhausted.
        """
        c = h2.connection.H2Connection()
        c.initiate_connection()
        c.send_headers(1, REQUEST_HEADERS)
        c.clear_outbound_data_buffer()
        c.queue_data(1, b"", end_stream=True)
        c.outbound_flow_control_window = 0

        c.advance_data(1)
        frames = data_frames(drain(c))
        assert len(frames) == 1
        assert "END_STREAM" in frames[0].flags
