#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#
import os
import unittest
from datetime import date
from decimal import Decimal
from typing import Any

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.feather as feather
import pyarrow.parquet as papq

from deephaven import DHError, empty_table, new_table, time_table
from deephaven import arrow as dharrow
from deephaven.column import (
    bool_col,
    byte_col,
    char_col,
    datetime_col,
    double_col,
    float_col,
    int_col,
    long_col,
    short_col,
    string_col,
)
from deephaven.table import Table
from tests.barrage_encodings import with_barrage_encodings
from tests.testbase import BaseTestCase


class ArrowTestCase(BaseTestCase):
    test_table: Table

    def setUp(self) -> None:
        super().setUp()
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
        ]
        self.test_table = new_table(cols=cols)

    def tearDown(self) -> None:
        del self.test_table
        super().tearDown()

    def verify_type_conversion(
        self,
        pa_types: list[pa.DataType],
        pa_data: list[Any],
        cast_for_round_trip: bool = False,
    ):
        fields = [pa.field(f"f{i}", ty) for i, ty in enumerate(pa_types)]
        schema = pa.schema(fields)
        pa_table = pa.table(pa_data, schema=schema)
        dh_table = dharrow.to_table(pa_table)
        arrow_table = dharrow.to_arrow(dh_table)
        self.assertEqual(dh_table.size, 2)
        if cast_for_round_trip:
            pa_table = pa_table.cast(arrow_table.schema)
        self.assertTrue(pa_table.equals(arrow_table))

    def test_arrow_types_bool(self):
        pa_types = [
            pa.bool_(),
        ]
        pa_data = [
            pa.array([True, False]),
        ]
        self.verify_type_conversion(pa_types=pa_types, pa_data=pa_data)

    def test_arrow_types_integers(self):
        with self.subTest("signed integers"):
            pa_types = [
                pa.int8(),
                pa.int16(),
                pa.int32(),
                pa.int64(),
            ]
            pa_data = [
                pa.array([2**7 - 1, -(2**7) + 1]),
                pa.array([2**15 - 1, -(2**15) + 1]),
                pa.array([2**31 - 1, -(2**31) + 1]),
                pa.array([2**63 - 1, -(2**63) + 1]),
            ]
            self.verify_type_conversion(pa_types=pa_types, pa_data=pa_data)

    def test_arrow_types_timestamp(self):
        pa_types = [
            pa.timestamp("ns"),
            pa.timestamp("ns", tz="MST"),
        ]
        pa_data = [
            pa.array(
                [
                    pd.Timestamp("2017-01-01T12:01:01", tz="UTC"),
                    pd.Timestamp("2017-01-01T11:01:01", tz="Europe/Paris"),
                ]
            ),
            pa.array(
                [
                    pd.Timestamp("2017-01-01T2:01:01", tz="UTC"),
                    pd.Timestamp("2017-01-01T1:01:01", tz="Europe/Paris"),
                ]
            ),
        ]
        self.verify_type_conversion(
            pa_types=pa_types, pa_data=pa_data, cast_for_round_trip=True
        )

    def test_arrow_types_unsigned_integers(self):
        with self.subTest("unsigned integers"):
            pa_types = [
                pa.uint16(),
            ]
            pa_data = [
                pa.array([2**16 - 1, 0]),
            ]

    def test_arrow_types_time(self):
        pa_types = [
            pa.time64("ns"),
            pa.date64(),
        ]

        pa_data = [
            pa.array([1_000_001, 1_000_002]),
            pa.array([date(2022, 12, 7), date(2022, 12, 30)]),
        ]
        self.verify_type_conversion(pa_types=pa_types, pa_data=pa_data)

    def test_arrow_extra_time_types(self):
        pa_types = [
            pa.timestamp("ns", tz="MST"),
        ]

        pa_data = [
            pa.array(
                [
                    pd.Timestamp("2017-01-01T12:01:01", tz="UTC"),
                    pd.Timestamp("2017-01-01T11:01:01", tz="Europe/Paris"),
                ]
            ),
        ]
        self.verify_type_conversion(pa_types=pa_types, pa_data=pa_data)

        pa_data_no_tz = [
            pa.array(
                [
                    pd.Timestamp("2017-01-01T12:01:02"),
                    pd.Timestamp("2017-01-01T11:01:01"),
                ]
            ),
        ]
        self.verify_type_conversion(pa_types=pa_types, pa_data=pa_data_no_tz)

    def test_arrow_types_floating(self):
        pa_types = [
            pa.float32(),
            pa.float64(),
        ]
        pa_data = [
            pa.array([1.1, 2.2], pa.float32()),
            pa.array([1.1, 2.2], pa.float64()),
        ]
        self.verify_type_conversion(pa_types=pa_types, pa_data=pa_data)

    def test_arrow_types_text_binary(self):
        pa_types = [
            pa.string(),
        ]
        pa_data = [
            pa.array(["foo", "bar"]),
        ]
        self.verify_type_conversion(pa_types=pa_types, pa_data=pa_data)

    def test_arrow_types_null(self):
        pa_types = [pa.null()]
        pa_data = [pa.array([None, None], type=pa.null())]
        self.verify_type_conversion(pa_types=pa_types, pa_data=pa_data)

    def test_arrow_types_uint8(self):
        pa_types = [pa.uint8()]
        pa_data = [pa.array([2**8 - 1, 0], type=pa.uint8())]
        self.verify_type_conversion(pa_types=pa_types, pa_data=pa_data)

    def test_arrow_types_uint32(self):
        pa_types = [pa.uint32()]
        pa_data = [pa.array([2**32 - 1, 0], type=pa.uint32())]
        self.verify_type_conversion(pa_types=pa_types, pa_data=pa_data)

    def test_arrow_types_uint64(self):
        pa_types = [pa.uint64()]
        pa_data = [pa.array([2**64 - 1, 0], type=pa.uint64())]
        self.verify_type_conversion(pa_types=pa_types, pa_data=pa_data)

    def test_arrow_types_float16(self):
        pa_types = [pa.float16()]
        # pyarrow requires numpy float16 instances for float16 arrays
        pa_data = [
            pa.array(np.array([1.5, -2.5], dtype=np.float16()), type=pa.float16())
        ]
        self.verify_type_conversion(pa_types=pa_types, pa_data=pa_data)

    def test_arrow_types_time32_s(self):
        pa_types = [pa.time32("s")]
        pa_data = [pa.array([1000, 2000], type=pa.time32("s"))]
        self.verify_type_conversion(pa_types=pa_types, pa_data=pa_data)

    def test_arrow_types_time32_ms(self):
        pa_types = [pa.time32("ms")]
        pa_data = [pa.array([1000, 2000], type=pa.time32("ms"))]
        self.verify_type_conversion(pa_types=pa_types, pa_data=pa_data)

    def test_arrow_types_time64_us(self):
        pa_types = [pa.time64("us")]
        pa_data = [pa.array([1000000, 2000000], type=pa.time64("us"))]
        self.verify_type_conversion(pa_types=pa_types, pa_data=pa_data)

    def test_arrow_types_date32(self):
        pa_types = [pa.date32()]
        # use numpy datetime64[D] since pyarrow expects numpy types for date32
        dates = np.array(["2022-12-07", "2022-12-30"], dtype="datetime64[D]")
        pa_data = [pa.array(dates, type=pa.date32())]
        self.verify_type_conversion(pa_types=pa_types, pa_data=pa_data)

    def test_arrow_types_duration_s(self):
        pa_types = [pa.duration("s")]
        pa_data = [pa.array([30, 60], type=pa.duration("s"))]
        self.verify_type_conversion(pa_types=pa_types, pa_data=pa_data)

    def test_arrow_types_duration_ms(self):
        pa_types = [pa.duration("ms")]
        pa_data = [pa.array([1000, 2000], type=pa.duration("ms"))]
        self.verify_type_conversion(pa_types=pa_types, pa_data=pa_data)

    def test_arrow_types_duration_us(self):
        pa_types = [pa.duration("us")]
        pa_data = [pa.array([100000, 200000], type=pa.duration("us"))]
        self.verify_type_conversion(pa_types=pa_types, pa_data=pa_data)

    def test_arrow_types_duration_ns(self):
        pa_types = [pa.duration("ns")]
        pa_data = [pa.array([1000000000, 2000000000], type=pa.duration("ns"))]
        self.verify_type_conversion(pa_types=pa_types, pa_data=pa_data)

    def test_arrow_types_month_day_nano(self):
        pa_types = [pa.month_day_nano_interval()]
        pa_data = [
            pa.array([(1, 15, 100), (2, 20, 200)], type=pa.month_day_nano_interval())
        ]
        self.verify_type_conversion(pa_types=pa_types, pa_data=pa_data)

    def test_arrow_types_binary(self):
        pa_types = [pa.binary()]
        pa_data = [pa.array([b"\x00\x01", b"\x02\x03"], type=pa.binary())]
        self.verify_type_conversion(pa_types=pa_types, pa_data=pa_data)

    def test_arrow_types_decimal128(self):
        pa_types = [pa.decimal128(10, 2)]
        pa_data = [
            pa.array([Decimal("123.45"), Decimal("-67.89")], type=pa.decimal128(10, 2))
        ]
        self.verify_type_conversion(pa_types=pa_types, pa_data=pa_data)

    def test_arrow_types_decimal256(self):
        pa_types = [pa.decimal256(20, 5)]
        pa_data = [
            pa.array(
                [Decimal("123456.78901"), Decimal("-98765.43210")],
                type=pa.decimal256(20, 5),
            )
        ]
        self.verify_type_conversion(pa_types=pa_types, pa_data=pa_data)

    def test_arrow_fixed_size_binary(self):
        pa_types = [pa.binary(2)]
        pa_data = [pa.array([b"\x00\x01", b"\x02\x03"], type=pa.binary(2))]
        self.verify_type_conversion(pa_types=pa_types, pa_data=pa_data)

    def test_arrow_list_int(self):
        list_t = pa.list_(pa.int32())
        pa_types = [list_t]
        pa_data = [pa.array([[1, 2], [3, 4]], type=list_t)]
        self.verify_type_conversion(pa_types=pa_types, pa_data=pa_data)

    def test_arrow_list_view_int(self):
        lv_t = pa.list_view(pa.int32())
        pa_types = [lv_t]
        pa_data = [pa.array([[5, 6], [7]], type=lv_t)]
        self.verify_type_conversion(pa_types=pa_types, pa_data=pa_data)

    def test_arrow_fixed_sized_list_int(self):
        fsl_t = pa.list_(pa.int32(), 3)
        pa_types = [fsl_t]
        pa_data = [pa.array([[1, 2, 3], [4, 5, 6]], type=fsl_t)]
        self.verify_type_conversion(pa_types=pa_types, pa_data=pa_data)

    def test_arrow_map_string_int(self):
        map_t = pa.map_(pa.string(), pa.int32())
        pa_types = [map_t]
        pa_data = [pa.array([{"a": 1, "b": 2}, {"c": 3}], type=map_t)]
        self.verify_type_conversion(pa_types=pa_types, pa_data=pa_data)

    def test_arrow_dense_union_string_int(self):
        union_t = pa.union(
            [pa.field("s", pa.string()), pa.field("x", pa.int64())],
            type_codes=[0, 1],
            mode="dense",
        )
        pa_types = [union_t]
        pa_data = [
            pa.UnionArray.from_dense(
                pa.array([0, 1], type=pa.int8()),
                pa.array([0, 0], type=pa.int32()),
                children=[pa.array(["x", "y"]), pa.array([10, 20])],
                field_names=["s", "x"],
                type_codes=[0, 1],
            )
        ]
        self.verify_type_conversion(pa_types=pa_types, pa_data=pa_data)

    def test_arrow_sparse_union_string_int(self):
        union_t = pa.union(
            [pa.field("s", pa.string()), pa.field("x", pa.int64())],
            type_codes=[0, 1],
            mode="sparse",
        )
        pa_types = [union_t]
        pa_data = [
            pa.UnionArray.from_sparse(
                pa.array([1, 0], type=pa.int8()),
                [pa.array(["m", "n"]), pa.array([7, 8])],
                field_names=["s", "x"],
                type_codes=[0, 1],
            )
        ]
        self.verify_type_conversion(pa_types=pa_types, pa_data=pa_data)

    def test_against_parquet(self):
        arrow_table = papq.read_table("tests/data/crypto_trades.parquet")
        dh_table = dharrow.to_table(
            arrow_table, cols=["t_ts", "t_instrument", "t_price"]
        )
        from deephaven import parquet

        dh_table_1 = parquet.read("tests/data/crypto_trades.parquet")
        self.assert_table_equals(
            dh_table, dh_table_1.view(formulas=["t_ts", "t_instrument", "t_price"])
        )

    def test_round_trip(self):
        arrow_table = papq.read_table("tests/data/crypto_trades.parquet")

        dh_table = dharrow.to_table(
            arrow_table, cols=["t_ts", "t_instrument", "t_price"]
        )
        pa_table = dharrow.to_arrow(dh_table)
        dh_table_rt = dharrow.to_table(pa_table)
        self.assertGreater(dh_table.size, 0)
        self.assert_table_equals(dh_table, dh_table_rt)

    def test_round_trip_types(self):
        pa_table = dharrow.to_arrow(self.test_table)
        dh_table_rt = dharrow.to_table(pa_table)
        pa_table_rt = dharrow.to_arrow(dh_table_rt)
        self.assert_table_equals(self.test_table, dh_table_rt)
        self.assertTrue(pa_table_rt.equals(pa_table))

    def test_round_trip_empty(self):
        cols = [
            byte_col(name="Byte", data=()),
            char_col(name="Char", data=""),
            short_col(name="Short", data=[]),
            int_col(name="Int", data=[]),
            long_col(name="Long", data=[]),
            long_col(name="NPLong", data=np.array([], dtype=np.int8)),
            float_col(name="Float", data=[]),
            double_col(name="Double", data=[]),
            string_col(name="String", data=[]),
            datetime_col(name="Datetime", data=[]),
        ]
        dh_table = new_table(cols=cols)
        pa_table = dharrow.to_arrow(dh_table)
        dh_table_rt = dharrow.to_table(pa_table)
        self.assertEqual(dh_table_rt.size, 0)
        self.assert_table_equals(dh_table, dh_table_rt)

    def test_round_trip_cols(self):
        cols = ["Byte", "Short", "Long", "String", "Datetime"]
        pa_table = dharrow.to_arrow(self.test_table)
        pa_table_cols = dharrow.to_arrow(self.test_table, cols=cols)
        dh_table = dharrow.to_table(pa_table, cols=cols)
        dh_table_1 = dharrow.to_table(pa_table_cols)
        self.assert_table_equals(dh_table_1, dh_table)

    def test_ticking_table(self):
        table = time_table("PT00:00:00.001").update(["X = i", "Y = String.valueOf(i)"])
        self.wait_ticking_table_update(table, row_count=100, timeout=5)
        pa_table = dharrow.to_arrow(table)
        self.assertEqual(len(pa_table.columns), 3)
        self.assertGreaterEqual(pa_table.num_rows, 100)

    def test_read_feather(self):
        f_path = "tests/data/test_feather"
        pa_table = dharrow.to_arrow(self.test_table)
        feather.write_feather(pa_table, f_path)
        pa_table1 = feather.read_table(f_path)
        self.assertTrue(pa_table1.equals(pa_table))
        t = dharrow.read_feather(f_path)
        self.assert_table_equals(t, self.test_table)
        os.remove(f_path)

    def test_to_arrow_with_barrage_encodings(self):
        # A table whose Barrage schema attribute asks for dictionary, run-end, and run-end over dictionary encoded
        # columns keeps those encodings in to_arrow, and decodes to the same values as the table without them.
        source = empty_table(100).update(
            [
                "Sym = i % 3 == 0 ? `AAPL` : `MSFT`",
                "Block = (int) (i / 10)",
                "Both = ((int) (i / 10)) % 2 == 0 ? `X` : null",
            ]
        )
        encoded = with_barrage_encodings(
            source, dict_cols=["Sym"], ree_cols=["Block"], ree_dict_cols=["Both"]
        )

        pa_plain = dharrow.to_arrow(source)
        pa_encoded = dharrow.to_arrow(encoded)

        self.assertTrue(pa.types.is_dictionary(pa_encoded.schema.field("Sym").type))
        self.assertTrue(
            pa.types.is_run_end_encoded(pa_encoded.schema.field("Block").type)
        )
        both_type = pa_encoded.schema.field("Both").type
        self.assertTrue(pa.types.is_run_end_encoded(both_type))
        self.assertTrue(pa.types.is_dictionary(both_type.value_type))
        for name in ["Sym", "Block", "Both"]:
            self.assertEqual(
                pa_plain.column(name).to_pylist(),
                pa_encoded.column(name).to_pylist(),
                name,
            )

    def test_to_table_with_barrage_encodings(self) -> None:
        # to_table accepts the dictionary, run-end, and run-end over dictionary encoded columns that to_arrow returns
        source = empty_table(100).update(
            [
                "Sym = i % 3 == 0 ? `AAPL` : `MSFT`",
                "Block = (int) (i / 10)",
                "Both = ((int) (i / 10)) % 2 == 0 ? `X` : null",
            ]
        )
        encoded = with_barrage_encodings(
            source, dict_cols=["Sym"], ree_cols=["Block"], ree_dict_cols=["Both"]
        )

        dh_table = dharrow.to_table(dharrow.to_arrow(encoded))

        self.assertEqual(dh_table.definition, source.definition)
        self.assert_table_equals(dh_table, source)

    def test_to_table_auto_detected_encodings(self) -> None:
        # Auto-detection makes this column run-end over dictionary, with a non-nullable field.
        source = empty_table(26300).update("S = (ii < 13150) ? `A` : `B`")
        pa_table = dharrow.to_arrow(source)
        field = pa_table.schema.field("S")
        self.assertTrue(pa.types.is_run_end_encoded(field.type))
        self.assertTrue(pa.types.is_dictionary(field.type.value_type))

        dh_table = dharrow.to_table(pa_table)

        self.assert_table_equals(dh_table, source)

    def test_to_table_dictionary_chunks(self) -> None:
        # Each chunk has its own dictionary, and to_table sends each one.
        chunks = [
            pa.array(["a", "b", "a", None]).dictionary_encode(),
            pa.array(["c", "c", "a"]).dictionary_encode(),
        ]
        pa_table = pa.table({"S": pa.chunked_array(chunks)})

        dh_table = dharrow.to_table(pa_table)

        expected = new_table([string_col("S", ["a", "b", "a", None, "c", "c", "a"])])
        self.assert_table_equals(dh_table, expected)

    def test_to_table_unsupported_dictionary_value_type(self) -> None:
        # The error names the encoded type from the user's schema.
        pa_table = pa.table(
            {"S": pa.array(["a", "b"], type=pa.large_string()).dictionary_encode()}
        )

        with self.assertRaises(DHError) as cm:
            dharrow.to_table(pa_table)

        self.assertIn("dictionary<values=large_string", str(cm.exception))
        self.assertIn("deephaven.arrow.is_deephaven_compatible", str(cm.exception))

    def _values(self, table: Table) -> list[Any]:
        """Returns the values of the table's column X, with None for a null."""
        rows = table.view(["X", "Null = isNull(X)"]).iter_tuple()
        return [None if row.Null else row.X for row in rows]

    def _to_table_values(self, pa_array: pa.Array) -> list[Any]:
        """Converts a one-column pyarrow table, and returns the column's values, with None for a null."""
        return self._values(dharrow.to_table(pa.table({"X": pa_array})))

    def test_to_table_values_with_the_bits_of_a_null(self) -> None:
        # Each middle value has the bits of the null value of the Deephaven type that is as wide as the Arrow type.
        with self.subTest("uint8"):
            values = self._to_table_values(pa.array([127, 128, 129, None], pa.uint8()))
            self.assertEqual(values, [127, 128, 129, None])
        with self.subTest("uint32"):
            values = self._to_table_values(
                pa.array([2**31 - 1, 2**31, 2**31 + 1, None], pa.uint32())
            )
            self.assertEqual(values, [2**31 - 1, 2**31, 2**31 + 1, None])
        with self.subTest("uint64"):
            values = self._to_table_values(
                pa.array([2**63 - 1, 2**63, 2**63 + 1, None], pa.uint64())
            )
            self.assertEqual(
                [str(v) for v in values],
                [str(2**63 - 1), str(2**63), str(2**63 + 1), "None"],
            )
        with self.subTest("float16"):
            values = self._to_table_values(
                pa.array([np.float16(1.5), np.float16(-0.0), None], pa.float16())
            )
            self.assertEqual([str(v) for v in values], ["1.5", "-0.0", "None"])
        with self.subTest("date32"):
            values = self._to_table_values(
                pa.array([0, -(2**31), None], pa.int32()).cast(pa.date32())
            )
            self.assertEqual(
                [str(v) for v in values], ["1970-01-01", "-5877641-06-23", "None"]
            )

    def test_to_table_nested_and_encoded_uint8(self) -> None:
        with self.subTest("list"):
            dh_table = dharrow.to_table(
                pa.table({"X": pa.array([[128, 129, None]], pa.list_(pa.uint8()))})
            ).ungroup("X")
            self.assertEqual(self._values(dh_table), [128, 129, None])
        with self.subTest("dictionary values"):
            array = pa.array([128, 129, 128, None], pa.uint8()).dictionary_encode()
            self.assertEqual(self._to_table_values(array), [128, 129, 128, None])
        with self.subTest("dictionary indices"):
            array = pa.DictionaryArray.from_arrays(
                pa.array([127, 128, 129, None], pa.uint8()), pa.array(range(200))
            )
            self.assertEqual(self._to_table_values(array), [127, 128, 129, None])
        with self.subTest("run-end encoded"):
            array = pa.RunEndEncodedArray.from_arrays(
                pa.array([2, 3], pa.int32()), pa.array([128, 129], pa.uint8())
            )
            self.assertEqual(self._to_table_values(array), [128, 128, 129])

    def test_to_table_uint16_max_is_null(self) -> None:
        # uint16 maps to char, whose null value is 65535.
        values = self._to_table_values(pa.array([65534, 65535], pa.uint16()))
        self.assertEqual(values, [65534, None])

    def test_to_table_times_out_of_range(self) -> None:
        year_3000_s = 32503680000
        for data_type, value in [
            (pa.timestamp("s"), year_3000_s),
            (pa.timestamp("s", tz="UTC"), year_3000_s),
            (pa.timestamp("s", tz="America/New_York"), year_3000_s),
            (pa.timestamp("ms"), year_3000_s * 10**3),
            (pa.timestamp("us"), -year_3000_s * 10**6),
            (pa.duration("s"), 10**10),
        ]:
            with self.subTest(data_type):
                with self.assertRaises(DHError) as cm:
                    self._to_table_values(pa.array([0, value], data_type))
                self.assertIn("does not fit in 64-bit nanoseconds", str(cm.exception))

    def test_is_deephaven_compatible(self) -> None:
        # Exact, parameterized, and encoded types pass when their values and elements are supported.
        string_dict = pa.dictionary(pa.int32(), pa.string())
        supported = [
            pa.int64(),
            pa.decimal128(5, 2),
            string_dict,
            pa.run_end_encoded(pa.int32(), string_dict),
            pa.list_(pa.int64()),
            pa.list_(string_dict),
            pa.map_(pa.string(), pa.decimal128(5, 2)),
        ]
        unsupported = [
            pa.large_string(),
            pa.dictionary(pa.int32(), pa.large_string()),
            pa.struct([pa.field("a", pa.int64())]),
            pa.list_(pa.large_string()),
            pa.list_(pa.struct([pa.field("a", pa.int64())])),
            pa.map_(pa.string(), pa.large_string()),
            pa.dense_union(
                [pa.field("s", pa.string()), pa.field("l", pa.large_string())]
            ),
        ]

        for data_type in supported:
            self.assertTrue(dharrow.is_deephaven_compatible(data_type), data_type)
        for data_type in unsupported:
            self.assertFalse(dharrow.is_deephaven_compatible(data_type), data_type)


if __name__ == "__main__":
    unittest.main()
