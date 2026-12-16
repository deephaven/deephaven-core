#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#
"""A helper that sets the Barrage encodings a table's columns get, for tests of encoded Arrow columns."""

from collections.abc import Sequence

from deephaven.barrage_schema import (
    BARRAGE_SCHEMA_ATTRIBUTE,
    ColumnEncoding,
    DictWidth,
    RunEndWidth,
    build_schema,
)
from deephaven.table import Table


def with_barrage_encodings(
    table: Table,
    dict_cols: Sequence[str] = (),
    ree_cols: Sequence[str] = (),
    ree_dict_cols: Sequence[str] = (),
) -> Table:
    """Returns the table with a Barrage schema attribute that dictionary encodes dict_cols, run-end encodes ree_cols,
    and run-end encodes ree_dict_cols over dictionary encoded values."""
    encodings = {}
    for name in dict_cols:
        encodings[name] = ColumnEncoding(dictionary=DictWidth.INT32)
    for name in ree_cols:
        encodings[name] = ColumnEncoding(run_end=RunEndWidth.INT32)
    for name in ree_dict_cols:
        encodings[name] = ColumnEncoding(
            run_end=RunEndWidth.INT32, dictionary=DictWidth.INT32
        )
    # A schema started from the table definition has no encodings, so the encodings named here are the only ones
    schema = build_schema(table.definition, encodings=encodings)
    return table.with_attributes({BARRAGE_SCHEMA_ATTRIBUTE: schema})
