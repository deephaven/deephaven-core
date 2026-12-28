#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#

import datetime
import decimal
import math
import threading
import unittest
from dataclasses import dataclass
from time import monotonic, sleep
from types import MappingProxyType
from zoneinfo import ZoneInfo

import jpy
import numpy as np
import pandas as pd

from deephaven import (
    DHError,
    _wrapper,
    dtypes,
    empty_table,
    input_table,
    merge,
    merge_sorted,
    new_table,
    read_csv,
    time,
    time_table,
)
from deephaven.column import (
    bool_col,
    byte_col,
    char_col,
    datetime_col,
    double_col,
    float_col,
    int_col,
    jobj_col,
    long_col,
    pyobj_col,
    short_col,
    string_col,
)
from deephaven.constants import (
    NULL_BYTE,
    NULL_DOUBLE,
    NULL_FLOAT,
    NULL_INT,
    NULL_LONG,
    NULL_SHORT,
)
from deephaven.stream import (
    add_only_to_blink,
    blink_to_append_only,
    stream_to_append_only,
)
from deephaven.table import Table
from deephaven.table_factory import (
    DynamicTableWriter,
    InputTable,
    _arrow_table_from_mapping,
    ring_table,
)
from tests.testbase import BaseTestCase

JArrayList = jpy.get_type("java.util.ArrayList")
_JBlinkTableTools = jpy.get_type("io.deephaven.engine.table.impl.BlinkTableTools")
_JDateTimeUtils = jpy.get_type("io.deephaven.time.DateTimeUtils")
_JTable = jpy.get_type("io.deephaven.engine.table.Table")


@dataclass
class CustomClass:
    f1: int
    f2: str


class TableFactoryTestCase(BaseTestCase):
    def setUp(self):
        super().setUp()
        self.test_table = read_csv("tests/data/test_table.csv")

    def tearDown(self) -> None:
        self.test_table = None
        super().tearDown()

    def test_empty_table(self):
        t = empty_table(10)
        self.assertEqual(0, len(t.definition))

    def test_empty_table_error(self):
        with self.assertRaises(DHError) as cm:
            t = empty_table("abc")

        self.assertIn("RuntimeError", cm.exception.root_cause)
        self.assertIn(
            "no matching Java method overloads found", cm.exception.compact_traceback
        )

    def test_time_table(self):
        t = time_table("PT00:00:01")
        self.assertEqual(1, len(t.definition))
        self.assertTrue(t.is_refreshing)

        t = time_table("PT00:00:01", start_time="2021-11-06T13:21:00 ET")
        self.assertEqual(1, len(t.definition))
        self.assertTrue(t.is_refreshing)
        self.assertEqual(
            "2021-11-06T13:21:00.000000000 ET",
            _JDateTimeUtils.formatDateTime(
                t.j_table.getColumnSource("Timestamp").get(0), time.to_j_time_zone("ET")
            ),
        )

        t = time_table(1000_000_000)
        self.assertEqual(1, len(t.definition))
        self.assertTrue(t.is_refreshing)

        t = time_table(1000_1000_1000, start_time="2021-11-06T13:21:00 ET")
        self.assertEqual(1, len(t.definition))
        self.assertTrue(t.is_refreshing)
        self.assertEqual(
            "2021-11-06T13:21:00.000000000 ET",
            _JDateTimeUtils.formatDateTime(
                t.j_table.getColumnSource("Timestamp").get(0), time.to_j_time_zone("ET")
            ),
        )

        p = time.to_timedelta(time.to_j_duration("PT1s"))
        t = time_table(p)
        self.assertEqual(1, len(t.definition))
        self.assertTrue(t.is_refreshing)

        st = time.to_datetime(time.to_j_instant("2021-11-06T13:21:00 ET"))
        t = time_table(p, start_time=st)
        self.assertEqual(1, len(t.definition))
        self.assertTrue(t.is_refreshing)
        self.assertEqual(
            "2021-11-06T13:21:00.000000000 ET",
            _JDateTimeUtils.formatDateTime(
                t.j_table.getColumnSource("Timestamp").get(0), time.to_j_time_zone("ET")
            ),
        )

    def test_time_table_epoch_start(self) -> None:
        # A start_time of 0 nanoseconds is the Epoch. The period is long, so the table holds one row, not one per
        # period since 1970.
        hundred_years_ns = 100 * 365 * 24 * 3600 * 1_000_000_000
        t = time_table(hundred_years_ns, start_time=0)
        self.assertEqual(
            "1970-01-01T00:00:00.000000000 UTC",
            _JDateTimeUtils.formatDateTime(
                t.j_table.getColumnSource("Timestamp").get(0),
                time.to_j_time_zone("UTC"),
            ),
        )

    def test_time_table_blink(self):
        t = time_table("PT1s", blink_table=True)
        self.assertEqual(1, len(t.definition))
        self.assertTrue(t.is_blink)

    def test_time_table_error(self):
        with self.assertRaises(DHError) as cm:
            time_table("PT00:0a:01")

        self.assertIn("DateTimeParseException", cm.exception.root_cause)

        with self.assertRaises(DHError):
            time_table(None)

    def test_merge(self):
        t1 = self.test_table.update(formulas=["Timestamp=epochNanosToInstant(0L)"])
        t2 = self.test_table.update(formulas=["Timestamp=nowSystem()"])
        mt = merge([t1, t2])
        self.assertFalse(mt.is_refreshing)

    def test_merge_sorted_error(self):
        t1 = time_table("PT00:00:01")
        t2 = self.test_table.update(formulas=["Timestamp=nowSystem()"])
        with self.assertRaises(DHError) as cm:
            mt = merge_sorted(order_by="a", tables=[t1, t2])
            self.assertFalse(mt.is_refreshing)

        self.assertIn("UnsupportedOperationException", cm.exception.root_cause)

    def test_new_table(self):
        jobj1 = JArrayList()
        jobj1.add(1)
        jobj1.add(-1)
        jobj2 = JArrayList()
        jobj2.add(2)
        jobj2.add(-2)
        cols = [
            bool_col(name="Boolean", data=[True, False]),
            byte_col(name="Byte", data=(1, -1)),
            char_col(name="Char", data="-1"),
            short_col(name="Short", data=[1, -1]),
            int_col(name="Int", data=[1, -1]),
            long_col(name="Long", data=[1, -1]),
            long_col(name="NPLong", data=np.array([1, -1], dtype=np.int8)),
            float_col(name="Float", data=[1.01, -1.01]),
            double_col(name="Double", data=[1.01, -1.01]),
            string_col(name="String", data=["foo", "bar"]),
            datetime_col(name="Datetime", data=[1, -1]),
            pyobj_col(name="PyObj", data=[CustomClass(1, "1"), CustomClass(-1, "-1")]),
            pyobj_col(name="PyObj1", data=[[1, 2, 3], CustomClass(-1, "-1")]),
            pyobj_col(name="PyObj2", data=[False, "False"]),
            jobj_col(name="JObj", data=[jobj1, jobj2]),
        ]

    def test_new_table_dict(self):
        jobj1 = JArrayList()
        jobj1.add(1)
        jobj1.add(-1)
        jobj2 = JArrayList()
        jobj2.add(2)
        jobj2.add(-2)
        bool_cols = {
            "Boolean": [True, False],
        }
        integer_cols = {
            "Byte": (1, -1),
            "Short": [1, -1],
            "Int": [1, -1],
            "Long": [1, -1],
        }
        float_cols = {
            "Float": [1.01, -1.01],
            "Double": [1.01, -1.01],
        }
        string_cols = {
            "String": np.array(["foo", "bar"]),
        }
        datetime_cols = {
            "Datetime": np.array([1, -1], dtype=np.dtype("datetime64[ns]"))
        }

        obj_cols = {
            "PyObj": [CustomClass(1, "1"), CustomClass(-1, "-1")],
            "PyObj1": [[1, 2, 3], CustomClass(-1, "-1")],
            "PyObj2": [False, "False"],
            "JObj": [jobj1, jobj2],
        }

        dtype_cols_map = {
            dtypes.bool_: bool_cols,
            dtypes.int64: integer_cols,
            dtypes.float64: float_cols,
            dtypes.string: string_cols,
            dtypes.Instant: datetime_cols,
            dtypes.PyObject: obj_cols,
        }

        for dtype, cols in dtype_cols_map.items():
            with self.subTest(f"Testing {dtype}"):
                t = new_table(cols=cols)
                self.assertEqual(t.size, 2)
                for c in t.columns:
                    self.assertEqual(c.data_type, dtype)

        dtype_np_cols_map = {
            dtypes.int8: np.array([1, -1], dtype=np.int8),
            dtypes.int16: np.array([1, -1], dtype=np.int16),
            dtypes.int32: np.array([1, -1], dtype=np.int32),
            dtypes.int64: np.array([1, -1], dtype=np.int64),
            dtypes.float32: np.array([1.01, -1.01], dtype=np.float32),
            dtypes.float64: np.array([1.01, -1.01], dtype=np.float64),
        }
        d_cols = {
            dtype.j_name.capitalize(): cols for dtype, cols in dtype_np_cols_map.items()
        }
        t = new_table(cols=d_cols)
        for tc, dtype in zip(t.columns, dtype_np_cols_map.keys()):
            self.assertEqual(tc.data_type, dtype)

    def test_new_table_dict_arrow_types(self) -> None:
        t = new_table(
            {
                "Whole": [1.0, 2.0, 3.0],
                "NanNone": [1.5, math.nan, None],
                "Date": [datetime.date(2024, 1, 1), None, None],
                "Time": [datetime.time(1, 2), None, None],
                "Delta": [datetime.timedelta(seconds=5), None, None],
                "Decimal": [decimal.Decimal("1.5"), None, None],
                "Bytes": [b"ab", None, None],
                "List": [[1, 2], [3], None],
            }
        )
        self.assertEqual(
            [
                dtypes.double,
                dtypes.double,
                dtypes.LocalDate,
                dtypes.LocalTime,
                dtypes.Duration,
                dtypes.BigDecimal,
                dtypes.byte_array,
                dtypes.long_array,
            ],
            [c.data_type for c in t.columns],
        )
        nan_none = [row[0] for row in t.iter_tuple(cols="NanNone")]
        self.assertEqual(1.5, nan_none[0])
        self.assertTrue(math.isnan(nan_none[1]))
        self.assertEqual(NULL_DOUBLE, nan_none[2])

    def test_new_table_dict_unsigned_and_half_float(self) -> None:
        # These values have the same bits as a Deephaven null constant of a narrower signed type. They must stay
        # values, not become nulls.
        t = new_table(
            {
                "U8": np.array([0, 127, 128, 255], dtype=np.uint8),
                "U16": np.array([0, 2**15, 2**16 - 2, 2**16 - 1], dtype=np.uint16),
                "U32": np.array([0, 2**31 - 1, 2**31, 2**32 - 1], dtype=np.uint32),
                "F16": np.array([-0.0, 0.0, 1.5, np.nan], dtype=np.float16),
            }
        )
        self.assertEqual(
            [dtypes.short, dtypes.int32, dtypes.long, dtypes.float32],
            [col.data_type for col in t.columns],
        )
        rows = list(t.update(["F16Null = isNull(F16)"]).iter_dict())
        self.assertEqual([0, 127, 128, 255], [r["U8"] for r in rows])
        self.assertEqual([0, 2**15, 2**16 - 2, 2**16 - 1], [r["U16"] for r in rows])
        self.assertEqual([0, 2**31 - 1, 2**31, 2**32 - 1], [r["U32"] for r in rows])
        self.assertEqual([False] * 4, [r["F16Null"] for r in rows])
        self.assertEqual(-1.0, math.copysign(1.0, rows[0]["F16"]))
        self.assertEqual(1.5, rows[2]["F16"])
        self.assertTrue(math.isnan(rows[3]["F16"]))

    def test_new_table_dict_unsigned_and_half_float_lists(self) -> None:
        # The same values inside list cells must also stay values.
        t = new_table(
            {
                "U8": [np.array([0, 128, 255], dtype=np.uint8)],
                "U16": [np.array([0, 2**16 - 1], dtype=np.uint16)],
                "U32": [np.array([0, 2**31], dtype=np.uint32)],
                "F16": [np.array([-0.0, 1.5], dtype=np.float16)],
            }
        )
        self.assertEqual(
            [
                dtypes.short_array,
                dtypes.int32_array,
                dtypes.long_array,
                dtypes.float32_array,
            ],
            [col.data_type for col in t.columns],
        )
        row = list(t.iter_dict())[0]
        self.assertEqual([0, 128, 255], list(row["U8"]))
        self.assertEqual([0, 2**16 - 1], list(row["U16"]))
        self.assertEqual([0, 2**31], list(row["U32"]))
        self.assertEqual([-0.0, 1.5], list(row["F16"]))
        self.assertEqual(-1.0, math.copysign(1.0, row["F16"][0]))

    def test_new_table_dict_uint64(self) -> None:
        import pyarrow as pa
        import pyarrow.compute as pc

        # 2**63 has the same bits as Deephaven's null long. It must stay a value, not become a null.
        values = [0, 2**63 - 1, 2**63, 2**64 - 1, None]
        u64 = pa.array(values, pa.uint64())
        for name, arr in [
            ("plain", u64),
            ("dictionary", u64.dictionary_encode()),
            ("run_end", pc.run_end_encode(u64)),
        ]:
            with self.subTest(name):
                t = new_table({"U64": arr})
                self.assertEqual(dtypes.BigInteger, t.columns[0].data_type)
                actual = [r[0] for r in t.iter_tuple()]
                self.assertEqual(
                    [None if v is None else str(v) for v in values],
                    [None if v is None else str(v) for v in actual],
                )

        t = new_table({"U64": np.array([2**63], dtype=np.uint64)})
        self.assertEqual(["9223372036854775808"], [str(r[0]) for r in t.iter_tuple()])

        cell = [1, 2**63, None]
        for arrow_type in (
            pa.list_(pa.uint64()),
            pa.list_(pa.uint64(), 3),
            pa.list_view(pa.uint64()),
        ):
            with self.subTest(str(arrow_type)):
                t = new_table({"U64": pa.array([cell, None], arrow_type)})
                self.assertEqual(
                    "[Ljava.math.BigInteger;", t.columns[0].data_type.j_name
                )
                rows = [r[0] for r in t.iter_tuple()]
                self.assertEqual(
                    ["1", "9223372036854775808", None],
                    [None if v is None else str(v) for v in rows[0]],
                )
                self.assertIsNone(rows[1])

        nested = pa.array([[cell]], pa.list_(pa.list_(pa.uint64())))
        t = new_table({"U64": nested})
        self.assertEqual("[[Ljava.math.BigInteger;", t.columns[0].data_type.j_name)
        inner = list(t.iter_tuple())[0][0][0]
        self.assertEqual("9223372036854775808", str(inner[1]))

    def test_new_table_dict_unsigned_list_view(self) -> None:
        import pyarrow as pa

        for arrow_type, value in [
            (pa.uint8(), 128),
            (pa.uint16(), 2**16 - 1),
            (pa.uint32(), 2**31),
            (pa.uint64(), 2**63),
            (pa.float16(), 1.5),
        ]:
            with self.subTest(str(arrow_type)):
                arr = pa.array([[value], None], pa.list_view(arrow_type))
                cells = [r[0] for r in new_table({"X": arr}).iter_tuple()]
                self.assertEqual([str(value)], [str(v) for v in cells[0]])
                self.assertIsNone(cells[1])

    def test_new_table_dict_unsigned_encoded(self) -> None:
        import pyarrow as pa
        import pyarrow.compute as pc

        for arrow_type, values, dtype in [
            (pa.uint8(), [0, 128, 255], dtypes.short),
            (pa.uint16(), [0, 2**15, 2**16 - 1], dtypes.int32),
        ]:
            plain = pa.array(values, arrow_type)
            for name, arr in [
                ("dictionary", plain.dictionary_encode()),
                ("run_end", pc.run_end_encode(plain)),
            ]:
                with self.subTest(f"{name} {arrow_type}"):
                    t = new_table({"X": arr})
                    self.assertEqual(dtype, t.columns[0].data_type)
                    self.assertEqual(values, [r[0] for r in t.iter_tuple()])

    def test_new_table_dict_mapping_not_dict(self) -> None:
        t = new_table(MappingProxyType({"X": [1.5, None]}))
        self.assertEqual(["X"], [c.name for c in t.columns])
        self.assertEqual(NULL_DOUBLE, list(t.iter_tuple())[1][0])

    def test_new_table_dict_column_names(self) -> None:
        # The all-None and the mixed column go through pandas. The names must not depend on that.
        for values in ([1.5], [None], [1, "x"]):
            with self.subTest(str(values)):
                t = new_table(
                    {"Last Price": values, "A.B": values, "Price ($)": values}
                )
                self.assertEqual(
                    ["Last_Price", "A_B", "Price"], [c.name for c in t.columns]
                )
                for name in ("123", "in", "$"):
                    with self.assertRaises(DHError):
                        new_table({name: values})
                # Two keys that become the same column name raise instead of dropping a column.
                with self.assertRaises(DHError) as cm:
                    new_table({"A.B": values, "A_B": values})
                self.assertIn("the same column name", str(cm.exception))

        # The Arrow import would drop the non-ASCII letters.
        t = new_table({"é": [1.5], "Preço": [2.5]})
        self.assertEqual(["é", "Preço"], [c.name for c in t.columns])

    def test_new_table_dict_values_not_split(self) -> None:
        # A str or bytes value is repeated on every row, and a dict value gives its values, not its keys.
        t = new_table({"A": [1, 2, 3], "Str": "abc", "Bytes": b"abc"})
        self.assertEqual([(i, "abc", b"abc") for i in (1, 2, 3)], list(t.iter_tuple()))

        t = new_table({"A": {"x": 1, "y": 2}})
        self.assertEqual([1, 2], [r[0] for r in t.iter_tuple()])

    def test_new_table_dict_mixed_types_keep_values(self) -> None:
        # pyarrow would convert each of these to the type of its first value and lose data.
        day = datetime.date(2024, 1, 1)
        moment = datetime.datetime(2024, 1, 1, 5)
        utc = datetime.timezone.utc
        for values in (
            [day, moment],
            [day, 5],
            [1.5, True],
            ["a", b"b"],
            [moment, moment.replace(tzinfo=utc)],
            [datetime.time(1, 2, tzinfo=utc)],
            [[day], [moment]],
        ):
            with self.subTest(str(values)):
                t = new_table({"X": values})
                self.assertEqual(dtypes.PyObject, t.columns[0].data_type)
                self.assertEqual(values, [r[0] for r in t.iter_tuple()])

        for values in ([day, moment], [datetime.time(1, 2, tzinfo=utc)]):
            for column in (
                pd.Categorical(values, categories=pd.Index(values, dtype=object)),
                pd.array(values, dtype=object),
            ):
                with self.subTest(repr(column)):
                    t = new_table({"X": column})
                    self.assertEqual(dtypes.PyObject, t.columns[0].data_type)
                    self.assertEqual(values, [r[0] for r in t.iter_tuple()])

        t = new_table({"X": [day, pd.NaT]})
        self.assertEqual(dtypes.PyObject, t.columns[0].data_type)
        self.assertIs(pd.NaT, list(t.iter_tuple())[1][0])

    def test_new_table_dict_instants(self) -> None:
        ny = ZoneInfo("America/New_York")
        for name, values, expected in [
            (
                "nanoseconds",
                [pd.Timestamp("2024-01-01 00:00:00.123456789"), pd.NaT],
                ["2024-01-01T00:00:00.123456789Z", None],
            ),
            (
                "time_zone",
                [datetime.datetime(2024, 1, 1, tzinfo=ny), None],
                ["2024-01-01T05:00:00Z", None],
            ),
            (
                "time_zone_index",
                pd.date_range("2024-01-01", periods=1, tz=ny),
                ["2024-01-01T05:00:00Z"],
            ),
        ]:
            with self.subTest(name):
                t = new_table({"X": values})
                self.assertEqual(dtypes.Instant, t.columns[0].data_type)
                actual = [r[0] for r in t.iter_tuple()]
                self.assertEqual(
                    expected, [None if v is None else str(v) for v in actual]
                )

    def test_new_table_dict_times_out_of_range(self) -> None:
        # These don't fit in 64-bit nanoseconds. They must not wrap around to another time. pandas 3 raises on them, and
        # pandas 2 keeps them as Python objects.
        for value in (datetime.datetime(3000, 1, 1), datetime.datetime(1, 1, 1)):
            with self.subTest(str(value)):
                try:
                    t = new_table({"X": [value]})
                except DHError:
                    continue
                self.assertEqual([value], [r[0] for r in t.iter_tuple()])

        # pyarrow would wrap the day around to another date, so the Arrow path must refuse it.
        far = np.array(["9999999-01-01"], dtype="datetime64[D]")
        self.assertIsNone(_arrow_table_from_mapping({"X": far}))
        self.assertIsNone(_arrow_table_from_mapping({"X": [far]}))
        t = new_table({"X": np.array(["9999-01-01", "NaT"], dtype="datetime64[D]")})
        self.assertEqual(dtypes.LocalDate, t.columns[0].data_type)
        self.assertEqual(["9999-01-01", "None"], [str(r[0]) for r in t.iter_tuple()])

        t = new_table({"X": [datetime.timedelta(days=200000)]})
        self.assertEqual(dtypes.PyObject, t.columns[0].data_type)
        self.assertEqual(np.timedelta64(200000, "D"), [r[0] for r in t.iter_tuple()][0])

    def test_new_table_dict_unsafe_arrow_types(self) -> None:
        import pyarrow as pa
        import pyarrow.compute as pc

        # The Arrow import would make 128 a null in both.
        t = new_table({"X": pa.array([[(1, 128)]], pa.map_(pa.int64(), pa.uint8()))})
        self.assertEqual([[(1, 128)]], [r[0] for r in t.iter_tuple()])

        run_end = pc.run_end_encode(pa.array([128], pa.uint8()))
        with self.assertRaises(DHError):
            new_table({"X": pa.ListArray.from_arrays([0, 1], run_end)})

    def test_new_table_dict_pandas_fallback(self) -> None:
        t = new_table(
            {
                "Mixed": [1, "x"],
                "AllNone": [None, None],
            }
        )
        for c in t.columns:
            self.assertEqual(dtypes.PyObject, c.data_type)

        self.assertEqual(dtypes.int64, new_table({"Empty": []}).columns[0].data_type)

        aligned = new_table(
            {
                "A": pd.Series([1, 2], index=[5, 6]),
                "B": pd.Series([3, 4], index=[6, 5]),
            }
        )
        self.assertEqual([(1, 4), (2, 3)], [tuple(r) for r in aligned.iter_tuple()])

    def test_new_table_nulls(self):
        null_cols = [
            datetime_col("datetime_col", [None]),
            string_col("string_col", [None]),
            char_col("char_col", [None]),
            bool_col("bool_col", [None]),
            int_col("int_col", [None]),
            long_col("long_col", [None]),
            float_col("float_col", [None]),
            double_col("double_col", [None]),
            byte_col("byte_col", [None]),
            short_col("short_col", [None]),
        ]
        t = new_table(cols=null_cols)
        self.assertEqual(t.to_string().count("null"), len(null_cols))

    def test_input_column_error(self):
        j_al = JArrayList()

        self.assertIsNotNone(bool_col(name="Boolean", data=[True, -1]))

        with self.assertRaises(DHError):

            class NoBoolAllowed:
                def __bool__(self):
                    raise TypeError("This object cannot be converted to a boolean")

            bool_col(name="Boolean", data=[True, NoBoolAllowed()])

    def test_invalid_column_name(self):
        bad_name = "Asdf:"

        with self.subTest("new_table"):
            with self.assertRaises(DHError) as cm:
                new_table(cols=[int_col(name=bad_name, data=[1, 2, 3])])
            self.assertIn("Invalid column name", str(cm.exception))

        with self.subTest("input_table from col_defs"):
            with self.assertRaises(DHError) as cm:
                input_table(col_defs={bad_name: dtypes.int32})
            self.assertIn("Invalid column name", str(cm.exception))

        with self.subTest("keyed input_table from col_defs"):
            with self.assertRaises(DHError) as cm:
                input_table(
                    col_defs={"Key": dtypes.string, bad_name: dtypes.int32},
                    key_cols="Key",
                )
            self.assertIn("Invalid column name", str(cm.exception))

        with self.subTest("DynamicTableWriter"):
            with self.assertRaises(DHError) as cm:
                DynamicTableWriter({bad_name: dtypes.int32})
            self.assertIn("Invalid column name", str(cm.exception))

    def test_dynamic_table_writer(self):
        with self.subTest("Correct Input"):
            col_defs = {"Numbers": dtypes.int32, "Words": dtypes.string}
            with DynamicTableWriter(col_defs) as table_writer:
                table_writer.write_row(1, "Testing")
                table_writer.write_row(2, "Dynamic")
                table_writer.write_row(3, "Table")
                table_writer.write_row(4, "Writer")
                result = table_writer.table
                self.assertTrue(result.is_refreshing)
                self.wait_ticking_table_update(result, row_count=4, timeout=5)

        with self.subTest("One too many values in the arguments"):
            with (
                DynamicTableWriter(col_defs) as table_writer,
                self.assertRaises(DHError) as cm,
            ):
                table_writer.write_row(1, "Testing", "shouldn't be here")
            self.assertIn("RuntimeError", cm.exception.root_cause)

        with self.subTest("Proper numerical value conversion"):
            col_defs = {
                "Double": dtypes.double,
                "Float": dtypes.float32,
                "Long": dtypes.long,
                "Int32": dtypes.int32,
                "Short": dtypes.short,
                "Byte": dtypes.byte,
            }
            with DynamicTableWriter(col_defs) as table_writer:
                table_writer.write_row(10, 10, 11, 11, 11, 11)
                table_writer.write_row(10.1, 10.1, 11.1, 11.1, 11.1, 11.1)
                table_writer.write_row(
                    NULL_DOUBLE, NULL_FLOAT, NULL_LONG, NULL_INT, NULL_SHORT, NULL_BYTE
                )
            self.wait_ticking_table_update(table_writer.table, row_count=3, timeout=4)

            expected_dtypes = list(col_defs.values())
            self.assertEqual(
                expected_dtypes, [col.data_type for col in table_writer.table.columns]
            )
            table_string = table_writer.table.to_string()
            self.assertEqual(6, table_string.count("null"))
            self.assertEqual(2, table_string.count("10.0"))
            self.assertEqual(2, table_string.count("10.1"))
            self.assertEqual(8, table_string.count("11"))

        with self.subTest("Incorrect value types"):
            with (
                DynamicTableWriter(col_defs) as table_writer,
                self.assertRaises(DHError) as cm,
            ):
                table_writer.write_row(10, "10", 10, 10, 10, "10")
            self.assertIn("RuntimeError", cm.exception.root_cause)

    def test_dtw_with_array_types(self):
        with self.subTest("Array type columns"):
            col_defs = {
                "ByteArray": dtypes.byte_array,
                "ShortArray": dtypes.short_array,
                "Int32Array": dtypes.int32_array,
                "LongArray": dtypes.long_array,
                "Float32Array": dtypes.float32_array,
                "DoubleArray": dtypes.double_array,
                "StringArray": dtypes.string_array,
            }
            with DynamicTableWriter(col_defs) as table_writer:
                b_array = dtypes.array(dtypes.byte, [1, 1, 1])
                s_array = dtypes.array(dtypes.short, [128, 228, 328])
                i_array = dtypes.array(dtypes.int32, [32768, 42768, 52768])
                l_array = dtypes.array(dtypes.long, [2**32, 2**33, 2**36])
                f_array = dtypes.array(dtypes.float32, [1.0, 1.1, 1.2])
                d_array = dtypes.array(
                    dtypes.double, [1.0 / 2**32, 1.1 / 2**33, 1.2 / 2**36]
                )
                str_array = dtypes.array(
                    dtypes.string, ["some", "not so random", "text"]
                )
                table_writer.write_row(
                    b_array, s_array, i_array, l_array, f_array, d_array, str_array
                )
                t = table_writer.table
                self.wait_ticking_table_update(t, row_count=1, timeout=5)
                self.assertNotIn("null", t.to_string())

    def test_dtw_single_string_arg(self):
        col_defs = {"A_String": dtypes.string}
        table_writer = DynamicTableWriter(col_defs)
        table_writer.write_row("Hello world!")
        t = table_writer.table
        self.wait_ticking_table_update(t, row_count=1, timeout=5)
        self.assertIn("Hello", t.to_string())

        col_defs = {"A_Long": dtypes.long}
        table_writer = DynamicTableWriter(col_defs)
        table_writer.write_row(10**10)
        t = table_writer.table
        self.wait_ticking_table_update(t, row_count=1, timeout=5)
        self.assertIn("10000000000", t.to_string())

    def test_input_table(self):
        cols = [
            bool_col(name="Boolean", data=[True, False]),
            byte_col(name="Byte", data=(1, -1)),
            char_col(name="Char", data="-1"),
            short_col(name="Short", data=[1, -1]),
            int_col(name="Int", data=[1, -1]),
            long_col(name="Long", data=[1, -1]),
            long_col(name="NPLong", data=np.array([1, -1], dtype=np.int8)),
            float_col(name="Float", data=[1.01, -1.01]),
            double_col(name="Double", data=[1.01, -1.01]),
            string_col(name="String", data=["foo", "bar"]),
        ]
        t = new_table(cols=cols)
        self.assertEqual(t.size, 2)
        with self.subTest("from table definition"):
            append_only_input_table = input_table(col_defs=t.definition)
            self.assertEqual(append_only_input_table.key_names, [])
            self.assertEqual(
                append_only_input_table.value_names,
                [col._column_definition.name for col in cols],
            )
            append_only_input_table.add(t)
            self.assertEqual(append_only_input_table.size, 2)
            append_only_input_table.add(t)
            self.assertEqual(append_only_input_table.size, 4)

            keyed_input_table = input_table(col_defs=t.definition, key_cols="String")
            self.assertEqual(keyed_input_table.key_names, ["String"])
            self.assertEqual(
                keyed_input_table.value_names,
                [
                    col._column_definition.name
                    for col in cols
                    if col._column_definition.name != "String"
                ],
            )
            keyed_input_table.add(t)
            self.assertEqual(keyed_input_table.size, 2)
            keyed_input_table.add(t)
            self.assertEqual(keyed_input_table.size, 2)

        with self.subTest("from init table"):
            append_only_input_table = input_table(init_table=t)
            self.assertEqual(append_only_input_table.key_names, [])
            self.assertEqual(
                append_only_input_table.value_names,
                [col._column_definition.name for col in cols],
            )
            self.assertEqual(append_only_input_table.size, 2)
            append_only_input_table.add(t)
            self.assertEqual(append_only_input_table.size, 4)

            keyed_input_table = input_table(init_table=t, key_cols="String")
            self.assertEqual(keyed_input_table.key_names, ["String"])
            self.assertEqual(
                keyed_input_table.value_names,
                [
                    col._column_definition.name
                    for col in cols
                    if col._column_definition.name != "String"
                ],
            )
            self.assertEqual(keyed_input_table.size, 2)
            keyed_input_table.add(t)
            self.assertEqual(keyed_input_table.size, 2)
            keyed_input_table.add(append_only_input_table)
            self.assertEqual(keyed_input_table.size, 2)

        with self.subTest("deletion on input table"):
            append_only_input_table = input_table(init_table=t)
            with self.assertRaises(DHError) as cm:
                append_only_input_table.delete(t)
            self.assertIn("doesn't support delete operation", str(cm.exception))

            keyed_input_table = input_table(init_table=t, key_cols=["String", "Double"])
            self.assertEqual(keyed_input_table.key_names, ["String", "Double"])
            self.assertEqual(
                keyed_input_table.value_names,
                [
                    col._column_definition.name
                    for col in cols
                    if col._column_definition.name != "String"
                    and col._column_definition.name != "Double"
                ],
            )
            self.assertEqual(keyed_input_table.size, 2)
            keyed_input_table.delete(t.select(["String", "Double"]))
            self.assertEqual(keyed_input_table.size, 0)

        with self.subTest("custom input table creation"):
            place_holder_input_table = (
                empty_table(1)
                .update_view(["Key=`A`", "Value=10"])
                .with_attributes({_JTable.INPUT_TABLE_ATTRIBUTE: "Placeholder IT"})
                .j_table
            )

            with self.assertRaises(DHError) as cm:
                InputTable(place_holder_input_table)
            self.assertIn(
                "the provided table input is not suitable for input tables.",
                str(cm.exception),
            )

            self.assertTrue(
                isinstance(_wrapper.wrap_j_object(place_holder_input_table), Table)
            )

        with self.subTest("no input table"):
            my_table = empty_table(1)

            with self.assertRaises(DHError) as cm:
                InputTable(my_table.j_table)
            self.assertIn(
                "the provided table input is not suitable for input tables.",
                str(cm.exception),
            )

    def test_ring_table(self):
        cols = [
            bool_col(name="Boolean", data=[True, False]),
            byte_col(name="Byte", data=(1, -1)),
            char_col(name="Char", data="-1"),
            short_col(name="Short", data=[1, -1]),
            int_col(name="Int", data=[1, -1]),
            long_col(name="Long", data=[1, -1]),
            long_col(name="NPLong", data=np.array([1, -1], dtype=np.int8)),
            float_col(name="Float", data=[1.01, -1.01]),
            double_col(name="Double", data=[1.01, -1.01]),
            string_col(name="String", data=["foo", "bar"]),
        ]
        t = new_table(cols=cols)
        keyed_input_table = input_table(init_table=t, key_cols=["String"])
        ring_t = ring_table(parent=keyed_input_table, capacity=6, initialize=False)
        for i in range(5):
            keyed_input_table.delete(t.select(["String"]))
            keyed_input_table.add(t)
        self.assertTrue(keyed_input_table.is_refreshing)
        self.assertEqual(keyed_input_table.size, 2)
        self.assertTrue(ring_t.is_refreshing)
        self.wait_ticking_table_update(ring_t, 6, 5)

    def test_add_only_to_blink(self):
        t = time_table("PT00:00:01")
        bt = add_only_to_blink(t)
        self.assertTrue(bt.is_refreshing)
        self.assertTrue(bt.is_blink)

        t = empty_table(0).update("Timestamp=nowSystem()")
        with self.assertRaises(DHError) as cm:
            add_only_to_blink(t)
        self.assertIn("failed to create a blink table", str(cm.exception))

    def test_blink_to_append_only(self):
        _JTimeTable = jpy.get_type("io.deephaven.engine.table.impl.TimeTable")
        _JBaseTable = jpy.get_type("io.deephaven.engine.table.impl.BaseTable")
        tt = Table(
            _JTimeTable.newBuilder().period("PT00:00:01").blinkTable(True).build()
        )
        self.assertTrue(tt.is_refreshing)
        self.assertTrue(jpy.cast(tt.j_table, _JBaseTable).isBlink())

        bt = blink_to_append_only(tt)
        self.assertTrue(bt.is_refreshing)
        self.assertFalse(jpy.cast(bt.j_table, _JBaseTable).isBlink())

        # TODO (https://github.com/deephaven/deephaven-core/issues/3853): Delete this part of the test
        st = stream_to_append_only(tt)
        self.assertTrue(st.is_refreshing)
        self.assertFalse(jpy.cast(st.j_table, _JBaseTable).isBlink())

    def test_instant_array(self):
        from deephaven import DynamicTableWriter
        from deephaven import dtypes as dht
        from deephaven import time as dhtu

        col_defs_5 = {"InstantArray": dht.instant_array}

        dtw5 = DynamicTableWriter(col_defs_5)
        t5 = dtw5.table
        dtw5.write_row(
            dht.array(
                dht.Instant,
                [
                    dhtu.to_j_instant("2021-01-01T00:00:00 ET"),
                    dhtu.to_j_instant("2022-01-01T00:00:00 ET"),
                ],
            )
        )
        self.wait_ticking_table_update(t5, row_count=1, timeout=5)
        self.assertEqual(t5.size, 1)

    def test_input_table_empty_data(self):
        from deephaven import execution_context as ec
        from deephaven import update_graph as ugp

        ug = ec.get_exec_ctx().update_graph
        cm = ugp.exclusive_lock(ug)

        with cm:
            t = time_table("PT1s", blink_table=True)
            it = input_table(t.definition, key_cols="Timestamp")
            it.add(t)
            self.assertEqual(it.size, 0)
            it.delete(t)
            self.assertEqual(it.size, 0)

        t = empty_table(0).update("Timestamp=nowSystem()")
        it.add(t)
        self.assertEqual(it.size, 0)
        it.delete(t)
        self.assertEqual(it.size, 0)

    def test_j_input_wrapping(self):
        cols = [
            bool_col(name="Boolean", data=[True, False]),
            string_col(name="String", data=["foo", "bar"]),
        ]
        t = new_table(cols=cols)
        append_only_input_table = input_table(col_defs=t.definition)

        it = _wrapper.wrap_j_object(append_only_input_table.j_table)
        self.assertTrue(isinstance(it, InputTable))

        t = _wrapper.wrap_j_object(t.j_object)
        self.assertFalse(isinstance(t, InputTable))
        self.assertTrue(isinstance(t, Table))

    def test_input_table_async(self):
        cols = [
            bool_col(name="Boolean", data=[True, False]),
            byte_col(name="Byte", data=(1, -1)),
            char_col(name="Char", data="-1"),
            short_col(name="Short", data=[1, -1]),
            int_col(name="Int", data=[1, -1]),
            long_col(name="Long", data=[1, -1]),
            long_col(name="NPLong", data=np.array([1, -1], dtype=np.int8)),
            float_col(name="Float", data=[1.01, -1.01]),
            double_col(name="Double", data=[1.01, -1.01]),
            string_col(name="String", data=["foo", "bar"]),
        ]
        t = new_table(cols=cols)

        # The callbacks run on Java's ForkJoinPool threads, sometimes two at once. With the GIL off, an unlocked
        # success_count += 1 can lose a count, and the wait for it then never ends.
        count_lock = threading.Lock()
        success_count = 0

        def on_success():
            nonlocal success_count
            with count_lock:
                success_count += 1

        def wait_for_success_count(n: int, timeout: float = 30):
            deadline = monotonic() + timeout
            while success_count < n:
                if monotonic() > deadline:
                    self.fail(
                        f"got {success_count} of {n} on_success calls after {timeout} seconds"
                    )
                sleep(0.1)

        with self.subTest("async add"):
            self.assertEqual(t.size, 2)

            append_only_input_table = input_table(col_defs=t.definition)
            append_only_input_table.add_async(t, on_success=on_success)
            append_only_input_table.add_async(t, on_success=on_success)
            wait_for_success_count(2)
            self.assertEqual(append_only_input_table.size, 4)

            keyed_input_table = input_table(col_defs=t.definition, key_cols="String")
            keyed_input_table.add_async(t, on_success=on_success)
            keyed_input_table.add_async(t, on_success=on_success)
            wait_for_success_count(4)
            self.assertEqual(keyed_input_table.size, 2)

        with self.subTest("async delete"):
            keyed_input_table = input_table(init_table=t, key_cols=["String", "Double"])
            keyed_input_table.delete_async(
                t.select(["String", "Double"]), on_success=on_success
            )
            wait_for_success_count(5)
            self.assertEqual(keyed_input_table.size, 0)
            t1 = t.drop_columns("String")

        with self.subTest("schema mismatch"):
            error_count = 0

            def on_error(e: Exception):
                nonlocal error_count
                error_count += 1

            append_only_input_table = input_table(col_defs=t1.definition)
            with self.assertRaises(DHError) as cm:
                append_only_input_table.add_async(
                    t, on_success=on_success, on_error=on_error
                )
            self.assertEqual(error_count, 0)


if __name__ == "__main__":
    unittest.main()
