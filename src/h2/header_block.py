"""
h2/header_block
~~~~~~~~~~~~~~~

Single-pass, quota-aware HPACK header block decoding.

The stock :class:`hpack.hpack.Decoder` API only supports an all-or-nothing
model: every decoded field of a block is accumulated into a list and, when a
block grows past ``max_header_list_size``, it raises
:class:`hpack.OversizedHeaderListError` *mid-decoding*. At that point the
HPACK dynamic table has already been partially mutated, so h2 has no choice
but to tear the whole HTTP/2 connection down.

This module adds an optional, *per-stream* soft quota (``L``). When the
quota is enabled, a header block is consumed in exactly one pass with one of
two outcomes:

* the block's decompressed cost (``len(name) + len(value) + 32`` per field,
  matching :func:`hpack.table.table_entry_size`) stays at or below ``L``:
  the decoded fields are returned exactly as ``Decoder.decode`` would;
* the cost exceeds ``L``: the block is *rejected* for that single stream,
  but the pass does not stop. The walker stays in a "draining" mode that
  keeps applying every dynamic-table mutation (incremental indexing and
  table-size updates) until END_HEADERS, so the shared compression context
  remains byte-for-byte in sync with the peer. No fields from the block are
  delivered and the caller emits a stream-level
  ``ENHANCE_YOUR_CALM`` RST_STREAM instead of closing the connection.

Only the public, documented hpack API is used (``decode_integer``,
``decode_huffman``, :class:`~hpack.struct.HeaderTuple`,
:func:`~hpack.table.table_entry_size`, the decoder's public
``header_table``/``header_table_size``/``max_allowed_table_size``
attributes and the hpack exception hierarchy). The installed third-party
package is not modified or monkey-patched.

Design alternatives considered
------------------------------

**Pre-check then decode (two passes).** A first, table-mutating pass would
measure the block, followed by a second full ``Decoder.decode`` for the
blocks that pass. This reuses the stock decoder verbatim, but it doubles
HPACK parsing work for every accepted block, needs either a throwaway shadow
dynamic table (whose eviction behaviour must be kept identical to the real
one) or it mutates the real table twice (which double-adds entries and
corrupts eviction order), and still has to retain every field during the
measuring pass unless a second bespoke walker is written -- at which point
it is strictly more work than the single-pass design for no extra benefit.

**Subclassing/wrapping the private hpack parse methods.** The hpack decoder
exposes ``_decode_literal``/``_decode_indexed``/``_update_encoding_context``
private hooks. Driving those would avoid re-writing the representation
dispatch, but couples h2 to underscore-private internals that are not part
of hpack's API contract, and the hooks still append to the decoder's
internal field list, so the unbounded-memory problem (point 5 of the
feature request) would remain.

**Chosen: single-pass bounded consumption.** One walk of the block, sharing
the real decoder's :class:`~hpack.table.HeaderTable` so every mutation is
exactly the one the stock decoder would have made. Accepted blocks keep
their fields (retained cost never exceeds ``L`` plus one in-flight field);
rejected blocks retain nothing, while their table mutations are all
honoured. Malformed encodings raise the same hpack exceptions as the stock
decoder at the same point in the byte stream, so compression errors remain
connection errors and are never swallowed as stream-level over-quota.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from hpack.exceptions import HPACKDecodingError, InvalidTableSizeError, OversizedHeaderListError
from hpack.hpack import decode_integer
from hpack.huffman_table import decode_huffman
from hpack.struct import HeaderTuple, NeverIndexedHeaderTuple
from hpack.table import table_entry_size

if TYPE_CHECKING:  # pragma: no cover
    from collections.abc import Sequence

    from hpack.hpack import Decoder
    from hpack.struct import Header


@dataclass(slots=True)
class DecodedHeaderBlock:
    """
    The outcome of consuming one complete HPACK header block.

    :param headers: The decoded fields, in wire order. Empty when the block
        was rejected for exceeding the soft quota.
    :param rejected: ``True`` if the block's decompressed cost exceeded the
        soft quota. The block has nonetheless been consumed in full and all
        of its dynamic-table mutations have been applied.
    :param inflated_size: The total decompressed cost of every field in the
        block, including fields that were not retained after rejection.
    :param peak_retained_size: The largest value at which the sum of
        :func:`~hpack.table.table_entry_size` of the fields retained in
        :attr:`headers` would have been observed while decoding. Bounded by
        the soft quota (plus one in-flight field) whenever a quota is set.
    """

    headers: Sequence[Header] = field(default_factory=list)
    rejected: bool = False
    inflated_size: int = 0
    peak_retained_size: int = 0


def decode_header_block(
    decoder: Decoder,
    data: bytes | bytearray | memoryview,
    *,
    soft_limit: int | None = None,
) -> DecodedHeaderBlock:
    """
    Decode one complete HPACK header block against ``decoder``'s state.

    :param decoder: The connection-shared :class:`hpack.hpack.Decoder`. Its
        dynamic table is mutated exactly as a plain ``decoder.decode`` call
        would mutate it, including for rejected blocks.
    :param data: The full, assembled HPACK header block (HEADERS/PUSH_PROMISE
        plus every CONTINUATION).
    :param soft_limit: Optional positive per-block quota ``L``, counted in
        decompressed field cost (name bytes + value bytes + 32 per field).
        A block whose total cost is exactly ``soft_limit`` is accepted; a
        block that crosses it is rejected (drained, not delivered). When
        ``None`` the stock decoder is used directly and behaviour is
        identical to previous h2 releases.
    """
    if soft_limit is None:
        # Legacy path: keep the stock decoder's exact behaviour and error
        # surfaces when no stream-level quota has been configured.
        headers: list[Header] = list(decoder.decode(bytes(data), raw=True))
        inflated_size = sum(table_entry_size(n, v) for n, v in headers)
        return DecodedHeaderBlock(
            headers=headers,
            rejected=False,
            inflated_size=inflated_size,
            peak_retained_size=inflated_size,
        )

    walker = _BoundedHeaderBlockWalker(decoder, soft_limit, data)
    return walker.walk()


class _BoundedHeaderBlockWalker:
    """
    The single-pass quota-aware walker.

    The representation dispatch, integer/huffman decoding and dynamic-table
    mutations mirror :meth:`hpack.hpack.Decoder.decode` one-to-one; the only
    behavioural additions are the soft-quota bookkeeping and "draining"
    mode, in which fields are still decoded (so that indexing side effects
    happen and malformed bytes are still detected) but no longer retained.
    """

    def __init__(self, decoder: Decoder, soft_limit: int,
                 data: bytes | bytearray | memoryview) -> None:
        self._decoder = decoder
        self._soft_limit = soft_limit
        # The connection-level hard cap is retained alongside the soft
        # quota: crossing it remains a connection error.
        self._hard_limit = decoder.max_header_list_size
        self._data = memoryview(bytes(data))
        self._data_len = len(self._data)
        self._headers: list[HeaderTuple] = []
        self._inflated_size = 0
        self._retained_size = 0
        self._peak_retained_size = 0
        self._rejected = False
        self._seen_header = False

    def walk(self) -> DecodedHeaderBlock:
        position = 0
        while position < self._data_len:
            position += self._consume_next(position)

        # Confirm that the negotiated table size is still respected after
        # every mutation of the block, including drained ones.
        if self._decoder.header_table_size > self._decoder.max_allowed_table_size:
            msg = "Encoder did not shrink table size to within the max"
            raise InvalidTableSizeError(msg)

        return DecodedHeaderBlock(
            headers=[] if self._rejected else self._headers,
            rejected=self._rejected,
            inflated_size=self._inflated_size,
            peak_retained_size=self._peak_retained_size,
        )

    def _consume_next(self, position: int) -> int:
        """
        Decode and apply the single HPACK representation starting at
        ``position``, returning how many bytes it consumed. Mirrors the
        representation dispatch of :meth:`hpack.hpack.Decoder.decode`.
        """
        current = self._data[position]
        if current & 0x80:
            return self._consume_indexed(position)
        if current & 0x40:
            return self._consume_literal(position, should_index=True)
        if current & 0x20:
            # A dynamic table size update is only legal before any
            # actual header field, exactly as in hpack's Decoder.
            if self._seen_header:
                msg = "Table size update not at the start of the block"
                raise HPACKDecodingError(msg)
            return self._consume_table_size_update(position)
        return self._consume_literal(position, should_index=False)

    def _retain(self, header: HeaderTuple) -> None:
        """
        Account for one decoded field and decide whether it may be retained.
        """
        self._seen_header = True
        cost = table_entry_size(header[0], header[1])
        self._inflated_size += cost

        # The connection-level hard cap is independent of the soft quota and
        # always applies, even while draining a rejected block.
        if self._inflated_size > self._hard_limit:
            msg = f"A header list larger than {self._hard_limit} has been received"
            raise OversizedHeaderListError(msg)

        if self._rejected:
            return

        if self._inflated_size > self._soft_limit:
            # The block crossed the stream-level quota: flip into draining
            # mode. This field, and every later field of the block, are
            # discarded; the walk continues for table synchronization and
            # compression-error detection.
            self._rejected = True
            self._retained_size = 0
            self._headers = []
            return

        self._headers.append(header)
        self._retained_size += cost
        self._peak_retained_size = max(
            self._peak_retained_size, self._retained_size,
        )

    def _consume_indexed(self, position: int) -> int:
        index, consumed = decode_integer(self._data[position:], 7)
        name, value = self._decoder.header_table.get_by_index(index)
        self._retain(HeaderTuple(name, value))
        return consumed

    def _consume_table_size_update(self, position: int) -> int:
        new_size, consumed = decode_integer(self._data[position:], 5)
        if new_size > self._decoder.max_allowed_table_size:
            msg = "Encoder exceeded max allowable table size"
            raise InvalidTableSizeError(msg)
        self._decoder.header_table_size = new_size
        return consumed

    def _read_field(self, position: int) -> tuple[bytes, int]:
        """
        Read one Huffman-or-plain length-prefixed field (a name or a value)
        starting at ``position``. Returns the decoded bytes and the position
        just past the field.
        """
        length, consumed = decode_integer(self._data[position:], 7)
        raw = self._data[position + consumed:position + consumed + length]
        if len(raw) != length:
            msg = "Truncated header block"
            raise HPACKDecodingError(msg)
        if self._data[position] & 0x80:
            return decode_huffman(raw), position + consumed + length
        return bytes(raw), position + consumed + length

    def _consume_literal(self, position: int, *, should_index: bool) -> int:
        start = position
        first_byte = self._data[position]

        if should_index:
            indexed_name = first_byte & 0x3F
            name_prefix = 6
            not_indexable = False
        else:
            indexed_name = first_byte & 0x0F
            name_prefix = 4
            not_indexable = bool(first_byte & 0x10)

        if indexed_name:
            index, consumed = decode_integer(self._data[position:], name_prefix)
            name = self._decoder.header_table.get_by_index(index)[0]
            position += consumed
        else:
            # The first byte is consumed; a literal name (optionally
            # Huffman-encoded) follows.
            name, position = self._read_field(position + 1)

        value, position = self._read_field(position)

        if not_indexable:
            header: HeaderTuple = NeverIndexedHeaderTuple(name, value)
        else:
            header = HeaderTuple(name, value)

        # Incremental indexing mutates the shared dynamic table and must
        # happen for rejected blocks too.
        if should_index:
            self._decoder.header_table.add(name, value)

        self._retain(header)
        return position - start
