#!/usr/bin/env python3
"""
Demonstrate atomic outbound header-block sending.

Two real ``H2Connection`` endpoints are wired back-to-back (a client and a
server). We first make a request that fails validation partway through HPACK
encoding, then retry the same stream ID. The server decodes the retried request
and we show that:

* the failed call produced no bytes on the wire,
* the compression tables stayed in sync, so the peer decodes the retried block
  correctly, and
* the retried bytes are identical to a run in which the failure never happened.

Run with the project's ``src`` on ``PYTHONPATH``::

    PYTHONPATH=src python3 examples/atomic_send_demo/demo.py
"""
from __future__ import annotations

import h2.config
import h2.connection
import h2.events
import h2.exceptions

GOOD_REQUEST = [
    (":authority", "example.com"),
    (":path", "/"),
    (":scheme", "https"),
    (":method", "GET"),
    ("user-agent", "atomic-demo/1.0"),
]
# Same request, but missing the mandatory :path. Encoding still writes the
# other fields into the dynamic table before validation rejects the block.
BAD_REQUEST = [
    (":authority", "example.com"),
    (":scheme", "https"),
    (":method", "GET"),
]


def new_pair():
    client = h2.connection.H2Connection()
    server = h2.connection.H2Connection(
        config=h2.config.H2Configuration(client_side=False, header_encoding="utf-8"),
    )
    # The client's ``initiate_connection`` emits the connection preface
    # followed by its SETTINGS; the server answers with its own SETTINGS.
    client.initiate_connection()
    server.receive_data(client.data_to_send())
    client.receive_data(server.data_to_send())
    client.clear_outbound_data_buffer()
    server.clear_outbound_data_buffer()
    return client, server


def run(attempt_failure: bool) -> tuple[bytes, list, str]:
    """Drive a request/response, optionally preceded by a failed attempt."""
    client, server = new_pair()

    if attempt_failure:
        try:
            client.send_headers(1, BAD_REQUEST)
        except h2.exceptions.ProtocolError as exc:
            print(f"  failed attempt raised ProtocolError: {exc}")
        leaked = client.data_to_send()
        print(f"  bytes leaked by failed attempt: {len(leaked)}")
        assert leaked == b"", "failed send must not queue any bytes"

    client.send_headers(1, GOOD_REQUEST, end_stream=True)
    request_bytes = client.data_to_send()

    events = server.receive_data(request_bytes)
    request_event = next(
        e for e in events if isinstance(e, h2.events.RequestReceived)
    )

    server.send_headers(1, [(":status", "200")], end_stream=True)
    client.receive_data(server.data_to_send())

    end_state = client.streams[1].state_machine.state.name
    return request_bytes, request_event.headers, end_state


def main() -> None:
    print("Case A: no failed attempt (reference run)")
    clean_bytes, clean_headers, clean_end = run(attempt_failure=False)
    print(f"  request header block: {clean_bytes.hex()}")

    print("\nCase B: failed attempt, then retry on the same stream ID")
    retry_bytes, retry_headers, retry_end = run(attempt_failure=True)
    print(f"  request header block: {retry_bytes.hex()}")

    print("\nComparison")
    print(f"  bytes identical to reference: {retry_bytes == clean_bytes}")
    print(f"  peer decoded headers identical: {retry_headers == clean_headers}")
    print(f"  decoded headers: {retry_headers}")
    print(f"  client stream end state: {retry_end} (reference {clean_end})")

    assert retry_bytes == clean_bytes
    assert retry_headers == clean_headers
    assert retry_end == clean_end
    print("\nOK: the failed send left no trace; compression stayed in sync.")


if __name__ == "__main__":
    main()
