Advanced Usage
==============

Priority
--------

.. versionadded:: 2.0.0

`RFC 7540`_ has a fairly substantial and complex section describing how to
build a HTTP/2 priority tree, and the effect that should have on sending data
from a server.

h2 does not enforce any priority logic by default for servers. This is
because scheduling data sends is outside the scope of this library, as it
likely requires fairly substantial understanding of the scheduler being used.

However, for servers that *do* want to follow the priority recommendations
given by clients, the Hyper project provides `an implementation`_ of the
`RFC 7540`_ priority tree that will be useful to plug into a server. That,
combined with the :class:`PriorityUpdated <h2.events.PriorityUpdated>` event from
this library, can be used to build a server that conforms to RFC 7540's
recommendations for priority handling.

Related Events
--------------

.. versionadded:: 2.4.0

In the 2.4.0 release h2 added support for signaling "related events".
These are a HTTP/2-only construct that exist because certain HTTP/2 events can
occur simultaneously: that is, one HTTP/2 frame can cause multiple state
transitions to occur at the same time. One example of this is a HEADERS frame
that contains priority information and carries the END_STREAM flag: this would
cause three events to fire (one of the various request/response received
events, a :class:`PriorityUpdated <h2.events.PriorityUpdated>` event, and a
:class:`StreamEnded <h2.events.StreamEnded>` event).

Ordinarily h2's logic will emit those events to you one at a time. This
means that you may attempt to process, for example, a
:class:`DataReceived <h2.events.DataReceived>` event, not knowing that the next
event out will be a :class:`StreamEnded <h2.events.StreamEnded>` event.
h2 *does* know this, however, and so will forbid you from taking certain
actions that are a violation of the HTTP/2 protocol.

To avoid this asymmetry of information, events that can occur simultaneously
now carry properties for their "related events". These allow users to find the
events that can have occurred simultaneously with each other before the event
is emitted by h2. The following objects have "related events":

- :class:`RequestReceived <h2.events.RequestReceived>`:

    - :data:`stream_ended <h2.events.RequestReceived.stream_ended>`: any
      :class:`StreamEnded <h2.events.StreamEnded>` event that occurred at the
      same time as receiving this request.

    - :data:`priority_updated
      <h2.events.RequestReceived.priority_updated>`: any
      :class:`PriorityUpdated <h2.events.PriorityUpdated>` event that occurred
      at the same time as receiving this request.

- :class:`ResponseReceived <h2.events.ResponseReceived>`:

    - :data:`stream_ended <h2.events.ResponseReceived.stream_ended>`: any
      :class:`StreamEnded <h2.events.StreamEnded>` event that occurred at the
      same time as receiving this response.

    - :data:`priority_updated
      <h2.events.ResponseReceived.priority_updated>`: any
      :class:`PriorityUpdated <h2.events.PriorityUpdated>` event that occurred
      at the same time as receiving this response.

- :class:`TrailersReceived <h2.events.TrailersReceived>`:

    - :data:`stream_ended <h2.events.TrailersReceived.stream_ended>`: any
      :class:`StreamEnded <h2.events.StreamEnded>` event that occurred at the
      same time as receiving this set of trailers. This will **always** be
      present for trailers, as they must terminate streams.

    - :data:`priority_updated
      <h2.events.TrailersReceived.priority_updated>`: any
      :class:`PriorityUpdated <h2.events.PriorityUpdated>` event that occurred
      at the same time as receiving this response.

- :class:`InformationalResponseReceived
  <h2.events.InformationalResponseReceived>`:

    - :data:`priority_updated
      <h2.events.InformationalResponseReceived.priority_updated>`: any
      :class:`PriorityUpdated <h2.events.PriorityUpdated>` event that occurred
      at the same time as receiving this informational response.

- :class:`DataReceived <h2.events.DataReceived>`:

    - :data:`stream_ended <h2.events.DataReceived.stream_ended>`: any
      :class:`StreamEnded <h2.events.StreamEnded>` event that occurred at the
      same time as receiving this data.


.. warning:: h2 does not know if you are looking for related events or
             expecting to find events in the event stream. Therefore, it will
             always emit "related events" in the event stream. If you are using
             the "related events" event pattern, you will want to be careful to
             avoid double-processing related events.

.. _h2-connection-advanced:

Connections: Advanced
---------------------

Thread Safety
~~~~~~~~~~~~~

``H2Connection`` objects are *not* thread-safe. They cannot safely be accessed
from multiple threads at once. This is a deliberate design decision: it is not
trivially possible to design the ``H2Connection`` object in a way that would
be either lock-free or have the locks at a fine granularity.

Your implementations should bear this in mind, and handle it appropriately. It
should be simple enough to use locking alongside the ``H2Connection``: simply
lock around the connection object itself. Because the ``H2Connection`` object
does no I/O it should be entirely safe to do that. Alternatively, have a single
thread take ownership of the ``H2Connection`` and use a message-passing
interface to serialize access to the ``H2Connection``.

If you are using a non-threaded concurrency approach (e.g. Twisted), this
should not affect you.

Internal Buffers
~~~~~~~~~~~~~~~~

In order to avoid doing I/O, the ``H2Connection`` employs an internal buffer.
This buffer is *unbounded* in size: it can potentially grow infinitely. This
means that, if you are not making sure to regularly empty it, you are at risk
of exceeding the memory limit of a single process and finding your program
crashes.

It is highly recommended that you send data at regular intervals, ideally as
soon as possible.

.. _advanced-sending-data:

Sending Data
~~~~~~~~~~~~

When sending data on the network, it's important to remember that you may not
be able to send an unbounded amount of data at once. Particularly when using
TCP, it is often the case that there are limits on how much data may be in
flight at any one time. These limits can be very low, and your operating system
will only buffer so much data in memory before it starts to complain.

For this reason, it is possible to consume only a subset of the data available
when you call :meth:`data_to_send <h2.connection.H2Connection.data_to_send>`.
However, once you have pulled the data out of the ``H2Connection`` internal
buffer, it is *not* possible to put it back on again. For that reason, it is
advisable that you confirm how much space is available in the OS buffer before
sending.

Alternatively, use tools made available by your framework. For example, the
Python standard library :mod:`socket <python:socket>` module provides a
:meth:`sendall <python:socket.socket.sendall>` method that will automatically
block until all the data has been sent. This will enable you to always use the
unbounded form of
:meth:`data_to_send <h2.connection.H2Connection.data_to_send>`, and will help
you avoid subtle bugs.

When To Send
~~~~~~~~~~~~

In addition to knowing how much data to send (see :ref:`advanced-sending-data`)
it is important to know when to send data. For h2, this amounts to
knowing when to call :meth:`data_to_send
<h2.connection.H2Connection.data_to_send>`.

h2 may write data into its send buffer at two times. The first is
whenever :meth:`receive_data <h2.connection.H2Connection.receive_data>` is
called. This data is sent in response to some control frames that require no
user input: for example, responding to PING frames. The second time is in
response to user action: whenever a user calls a method like
:meth:`send_headers <h2.connection.H2Connection.send_headers>`, data may be
written into the buffer.

In a standard design for a h2 consumer, then, that means there are two
places where you'll potentially want to send data. The first is in your
"receive data" loop. This is where you take the data you receive, pass it into
:meth:`receive_data <h2.connection.H2Connection.receive_data>`, and then
dispatch events. For this loop, it is usually best to save sending data until
the loop is complete: that allows you to empty the buffer only once.

The other place you'll want to send the data is when initiating requests or
taking any other active, unprompted action on the connection. In this instance,
you'll want to make all the relevant ``send_*`` calls, and *then* call
:meth:`data_to_send <h2.connection.H2Connection.data_to_send>`.

Queued, Weighted DATA
~~~~~~~~~~~~~~~~~~~~~

The ordinary :meth:`send_data <h2.connection.H2Connection.send_data>` method
does not buffer: it builds exactly the frames you ask for, and raises if they
would violate flow control or the maximum frame size. This is fine when you
control when each stream writes. It is a poor fit, however, when several
streams are producing data concurrently and one of them has a flow control
window the peer never replenishes: a naive implementation either blocks the
whole connection on that one stream, or has to implement its own slicing and
scheduling.

For that case, h2 provides a small internal queue and a weighted-fair
scheduler:

* :meth:`queue_data <h2.connection.H2Connection.queue_data>` appends payload
  to a per-stream queue. No frames are built and nothing is deducted from
  either flow control window.
* :meth:`set_data_weight <h2.connection.H2Connection.set_data_weight>` sets a
  per-stream scheduling weight between ``1`` and ``256``. This is a purely
  local hint and is unrelated to the RFC 7540 priority tree (and sends no
  ``PRIORITY`` frame).
* :meth:`advance_data <h2.connection.H2Connection.advance_data>` takes a
  payload-byte budget ``N`` and emits DATA frames into the normal outbound
  buffer until that budget is exhausted, the queues are empty, or every stream
  is flow-control blocked. Frames are still retrieved with
  :meth:`data_to_send <h2.connection.H2Connection.data_to_send>`.

Each ``advance_data`` call slices frames by the connection window, the stream
window and :data:`max_outbound_frame_size
<h2.connection.H2Connection.max_outbound_frame_size>`. Streams whose window is
zero, or has been driven negative by a ``SETTINGS_INITIAL_WINDOW_SIZE``
reduction, are skipped while other writable streams continue to make progress.
Both windows are debited only for bytes actually emitted.

Data queued on a stream is delivered in the order it was supplied. The
queuing is shared with the older entry points: calling :meth:`send_data
<h2.connection.H2Connection.send_data>` or :meth:`end_stream
<h2.connection.H2Connection.end_stream>` while a stream has queued data appends
behind it rather than overtaking it. An ``END_STREAM`` marker is only written to
the wire when the final byte is actually emitted (or, for an empty body, the
marker frame itself). Once an ``END_STREAM`` marker is queued, no more data may
be queued on that stream. If a stream is reset, either locally or by the peer,
everything still queued for it is discarded and cannot be revived by later
``WINDOW_UPDATE`` frames.

Fairness
^^^^^^^^

Scheduling is weighted-fair queueing. Each stream carries a virtual finish
time, the total payload it has emitted divided by its weight, stored as an
exact rational (not a float, so there is no drift). ``advance_data`` always
serves the stream with the smallest finish time. Consequently, while two
streams are both continuously backlogged and writable, the difference between
their emitted-payload-per-unit-weight is bounded by a single maximum-size
frame ``F``. The accounting is *cumulative*: it is never reset between
``advance_data`` calls, so the bound holds even if you advance one byte at a
time. Note that streams served earlier necessarily receive more absolute bytes
than streams served later, so at any instant the bound is on the *weighted*
service, not on raw byte totals.

The state this costs is modest: one heap entry per backlogged stream (ordered
by an exact ``Fraction`` key), plus a per-stream count of emitted payload
bytes. Entries are inserted when a stream first gets queued data or is
unblocked, and removed as queues drain; stale entries left by weight changes or
resets are discarded lazily when they reach the top of the heap. A
``WINDOW_UPDATE`` or a growing ``SETTINGS_INITIAL_WINDOW_SIZE`` re-schedules
every stream that still has queued data, which is O(n) in the number of
backlogged streams but only happens on those relatively rare events.

Headers
-------

HTTP/2 defines several "special header fields" which are used to encode data
that was previously sent in either the request or status line of HTTP/1.1.
These header fields are distinguished from ordinary header fields because their
field name begins with a ``:`` character. The special header fields defined in
`RFC 7540`_ are:

- ``:status``
- ``:path``
- ``:method``
- ``:scheme``
- ``:authority``

`RFC 7540`_ **mandates** that all of these header fields appear *first* in the
header block, before the ordinary header fields. This could cause difficulty if
the :meth:`send_headers <h2.connection.H2Connection.send_headers>` method
accepted a plain ``dict`` for the ``headers`` argument, because ``dict``
objects are unordered. For this reason, we require that you provide a list of
two-tuples.

.. _RFC 7540: https://tools.ietf.org/html/rfc7540
.. _an implementation: http://python-hyper.org/projects/priority/en/latest/

Flow Control
------------

HTTP/2 defines a complex flow control system that uses a sliding window of
data on both a per-stream and per-connection basis. Essentially, each
implementation allows its peer to send a specific amount of data at any time
(the "flow control window") before it must stop. Each stream has a separate
window, and the connection as a whole has a window. Each window can be opened
by an implementation by sending a ``WINDOW_UPDATE`` frame, either on a specific
stream (causing the window for that stream to be opened), or on stream ``0``,
which causes the window for the entire connection to be opened.

In HTTP/2, only data in ``DATA`` frames is flow controlled. All other frames
are exempt from flow control. Each ``DATA`` frame consumes both stream and
connection flow control window bytes. This means that the maximum amount of
data that can be sent on any one stream before a ``WINDOW_UPDATE`` frame is
received is the *lower* of the stream and connection windows. The maximum
amount of data that can be sent on *all* streams before a ``WINDOW_UPDATE``
frame is received is the size of the connection flow control window.

Working With Flow Control
~~~~~~~~~~~~~~~~~~~~~~~~~

The amount of flow control window a ``DATA`` frame consumes is the sum of both
its contained application data *and* the amount of padding used. h2 shows
this to the user in a :class:`DataReceived <h2.events.DataReceived>` event by
using the :data:`flow_controlled_length
<h2.events.DataReceived.flow_controlled_length>` field. When working with flow
control in h2, users *must* use this field: simply using
``len(datareceived.data)`` can eventually lead to deadlock.

When data has been received and given to the user in a :class:`DataReceived
<h2.events.DataReceived>`, it is the responsibility of the user to re-open the
flow control window when the user is ready for more data. h2 does not do
this automatically to avoid flooding the user with data: if we did, the remote
peer could send unbounded amounts of data that the user would need to buffer
before processing.

To re-open the flow control window, then, the user must call
:meth:`increment_flow_control_window
<h2.connection.H2Connection.increment_flow_control_window>` with the
:data:`flow_controlled_length <h2.events.DataReceived.flow_controlled_length>`
of the received data. h2 requires that you manage both the connection
and the stream flow control windows separately, so you may need to increment
both the stream the data was received on and stream ``0``.

When sending data, a HTTP/2 implementation must not send more than flow control
window available for that stream. As noted above, the maximum amount of data
that can be sent on the stream is the minimum of the stream and the connection
flow control windows. You can find out how much data you can send on a given
stream by using the :meth:`local_flow_control_window
<h2.connection.H2Connection.local_flow_control_window>` method, which will do
all of these calculations for you. If you attempt to send more than this amount
of data on a stream, h2 will throw a :class:`ProtocolError
<h2.exceptions.ProtocolError>` and refuse to send the data.

In h2, receiving a ``WINDOW_UPDATE`` frame causes a :class:`WindowUpdated
<h2.events.WindowUpdated>` event to fire. This will notify you that there is
potentially more room in a flow control window. Note that, just because an
increment of a given size was received *does not* mean that that much more data
can be sent: remember that both the connection and stream flow control windows
constrain how much data can be sent.

As a result, when a :class:`WindowUpdated <h2.events.WindowUpdated>` event
fires with a non-zero stream ID, and the user has more data to send on that
stream, the user should call :meth:`local_flow_control_window
<h2.connection.H2Connection.local_flow_control_window>` to check if there
really is more room to send data on that stream.

When a :class:`WindowUpdated <h2.events.WindowUpdated>` event fires with a
stream ID of ``0``, that may have unblocked *all* streams that are currently
blocked. The user should use :meth:`local_flow_control_window
<h2.connection.H2Connection.local_flow_control_window>` to check all blocked
streams to see if more data is available.

Auto Flow Control
~~~~~~~~~~~~~~~~~

.. versionadded:: 2.5.0

In most cases, there is no advantage for users in managing their own flow
control strategies. While particular high performance or specific-use-case
applications may gain value from directly controlling the emission of
``WINDOW_UPDATE`` frames, the average application can use a
lowest-common-denominator strategy to emit those frames. As of version 2.5.0,
h2 now provides this automatic strategy for users, if they want to use
it.

This automatic strategy is built around a single method:
:meth:`acknowledge_received_data
<h2.connection.H2Connection.acknowledge_received_data>`. This method
flags to the connection object that your application has dealt with a certain
number of flow controlled bytes, and that the window should be incremented in
some way. Whenever your application has "processed" some received bytes, this
method should be called to signal that they have been processed.

The key difference between this method and :meth:`increment_flow_control_window
<h2.connection.H2Connection.increment_flow_control_window>` is that the method
:meth:`acknowledge_received_data
<h2.connection.H2Connection.acknowledge_received_data>` does not guarantee that
it will emit a ``WINDOW_UPDATE`` frame, and if it does it will not necessarily
emit them for *only* the stream or *only* the frame. Instead, the
``WINDOW_UPDATE`` frames will be *coalesced*: they will be emitted only when
a certain number of bytes have been freed up.

For most applications, this method should be preferred to the manual flow
control mechanism.

Rejecting oversized header blocks per stream
--------------------------------------------

By default, when an inbound HPACK header block expands past the negotiated
``SETTINGS_MAX_HEADER_LIST_SIZE`` connection-level limit, h2 raises a
:class:`DenialOfServiceError <h2.exceptions.DenialOfServiceError>` and the
whole HTTP/2 connection has to be closed: the hpack decoder has already
partially mutated its dynamic table, so the compression context cannot be
recovered.

If you would rather keep the connection alive and isolate the offending
stream, configure an additional *per-stream soft quota* on the
:class:`H2Configuration <h2.config.H2Configuration>`:

.. code-block:: python

    import h2.config
    import h2.connection

    config = h2.config.H2Configuration(
        client_side=False,
        max_inbound_header_list_size=8192,
    )
    server = h2.connection.H2Connection(config=config)

The quota counts the decompressed cost of a header block as the sum of
each field's name bytes, value bytes and the 32-byte HPACK entry overhead
(the same accounting as :func:`hpack.table.table_entry_size`). A block
whose total cost is at most the quota is delivered normally. A block that
crosses it is handled as a *stream error* instead:

* the entire block is still consumed, through its final
  ``END_HEADERS`` flag, and every HPACK dynamic-table mutation it contains
  (incremental indexing and table-size updates) is applied, so the shared
  compression context stays synchronized with the peer;
* no header event (request, response, informational response, trailer or
  pushed stream) is delivered for the block;
* h2 emits a ``RST_STREAM`` frame carrying
  :data:`ENHANCE_YOUR_CALM <h2.errors.ErrorCodes.ENHANCE_YOUR_CALM>` and
  fires a :class:`StreamReset <h2.events.StreamReset>` event;
* the rejected stream is closed, so any subsequent ``DATA`` (including an
  ``END_STREAM`` marker) is suppressed rather than delivered;
* every other stream, including events already delivered, is unaffected.

The quota is local policy and is not signalled to the peer; it complements
rather than replaces the connection-level decompression hard cap, which
always remains in force. Likewise, the limit on the number of
``CONTINUATION`` frames is unchanged: either of those conditions still
closes the whole connection. A malformed block -- an invalid table index,
a truncated literal or an illegal table-size update -- is also still a
connection error, even if the malformed bytes appear after the block has
already crossed the soft quota: compression errors are never silently
reclassified as stream-level over-quota.

When the option is left at its default of ``None``, h2 behaves exactly as
it did before the option existed.
