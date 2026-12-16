#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#

import queue
import unittest
from typing import Any

import pydeephaven as dh

_NUM_ROWS = 100

# Makes plain_table, and encoded_table: the same data, with a Barrage schema attribute that asks for dictionary encoded
# columns (strings, and ints with nulls), run-end encoded columns (ints, and doubles and timestamps with runs of nulls),
# a run-end encoded column over dictionary encoded values, and a list column whose elements are dictionary encoded.
_TABLES_SCRIPT = f"""
import pyarrow as pa
from deephaven import empty_table
from deephaven.barrage_schema import (
    BARRAGE_SCHEMA_ATTRIBUTE, ColumnEncoding, DictWidth, RunEndWidth, build_schema)

def _with_barrage_encodings(table):
    # A schema started from the table has no encodings, so the encodings named here are the only ones
    dictionary = ColumnEncoding(dictionary=DictWidth.INT32)
    run_end = ColumnEncoding(run_end=RunEndWidth.INT32)
    schema = build_schema(
        table,
        column_types={{"Tags": pa.list_(pa.dictionary(pa.int32(), pa.string()))}},
        encodings={{
            "Sym": dictionary,
            "Block": run_end,
            "Both": ColumnEncoding(run_end=RunEndWidth.INT32, dictionary=DictWidth.INT32),
            "Dbl": run_end,
            "Num": dictionary,
            "Ts": run_end,
        }},
    )
    return table.with_attributes({{BARRAGE_SCHEMA_ATTRIBUTE: schema}})

plain_table = empty_table({_NUM_ROWS}).update([
    "Sym = ii % 3 == 0 ? `AAPL` : `MSFT`",
    "Block = (int) (ii / 10)",
    "Both = ((int) (ii / 10)) % 2 == 0 ? `X` : null",
    "Tags = new String[] {{ Sym, ii % 2 == 0 ? `even` : `odd` }}",
    "Dbl = ((int) (ii / 10)) % 2 == 0 ? NULL_DOUBLE : 1.5",
    "Num = ii % 3 == 0 ? NULL_INT : (int) (ii % 2)",
    "Ts = ((int) (ii / 10)) % 2 == 0 ? null : '2024-01-01T00:00:00Z'",
])
encoded_table = _with_barrage_encodings(plain_table)
"""

_COLUMNS = ["Sym", "Block", "Both", "Tags", "Dbl", "Num", "Ts"]


class TickingEncodingsTestCase(unittest.TestCase):
    def test_subscribe_to_barrage_encoded_columns(self):
        session = dh.Session()
        try:
            session.run_script(_TABLES_SCRIPT)
            plain = self._subscribe_and_collect(session.open_table("plain_table"))
            encoded = self._subscribe_and_collect(session.open_table("encoded_table"))
        finally:
            session.close()
        for name in _COLUMNS:
            self.assertEqual(len(plain[name]), _NUM_ROWS, name)
            self.assertEqual(plain[name], encoded[name], name)

    def _subscribe_and_collect(self, table) -> dict[str, list[Any]]:
        """Subscribes to table and returns the values of its added rows, column by column, once all have arrived."""
        values: dict[str, list[Any]] = {name: [] for name in _COLUMNS}
        done: queue.Queue = queue.Queue()

        def on_update(update):
            added = update.added()
            for name in _COLUMNS:
                if name in added:
                    values[name].extend(added[name].to_pylist())
            if len(values[_COLUMNS[0]]) >= _NUM_ROWS:
                done.put(None)

        def on_error(error: Exception):
            done.put(error)

        listener_handle = dh.listen(table, on_update, on_error)
        listener_handle.start()
        try:
            result = done.get(block=True, timeout=30)
        except queue.Empty:
            self.fail("Timed out waiting for the subscription's rows")
        finally:
            listener_handle.stop()
        if isinstance(result, Exception):
            raise result
        return values


if __name__ == "__main__":
    unittest.main()
