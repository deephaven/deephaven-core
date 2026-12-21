#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#

import contextlib
import math
import unittest
from dataclasses import dataclass

import numpy as np
import pandas
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc

from deephaven import DHError, dtypes, empty_table, new_table, time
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
    NULL_BOOLEAN,
    NULL_BYTE,
    NULL_CHAR,
    NULL_DOUBLE,
    NULL_FLOAT,
    NULL_INT,
    NULL_LONG,
    NULL_SHORT,
)
from deephaven.jcompat import j_array_list
from deephaven.pandas import _decode_for_pandas, to_pandas, to_table
from deephaven.table import Table
from tests.barrage_encodings import with_barrage_encodings
from tests.testbase import BaseTestCase


@dataclass
class CustomClass:
    f1: int
    f2: str


def _nan_as_null_where_missing(source: Table, df: pd.DataFrame) -> Table:
    """Returns the table that to_table(df) should produce for a df made from source by to_pandas.

    to_table turns every missing value in a nullable float column into a Deephaven null. Depending on the pandas version
    and the dtype backend, to_pandas can turn a Deephaven NaN into a missing value, so such a NaN comes back as null.
    """
    formulas = []
    for name, null, j_type in [
        ("Float_", "NULL_FLOAT", "float"),
        ("Double_", "NULL_DOUBLE", "double"),
    ]:
        if name not in df.columns:
            continue
        values = [row[name] for row in source.iter_dict(cols=name)]
        nan_is_missing = [
            is_missing
            for value, is_missing in zip(values, df[name].isna(), strict=True)
            if math.isnan(value)
        ]
        if any(nan_is_missing):
            formulas.append(f"{name} = ({j_type}) replaceIfNaN({name}, {null})")
    return source.update(formulas) if formulas else source


class PandasTestCase(BaseTestCase):
    def setUp(self):
        super().setUp()
        j_array_list1 = j_array_list([1, -1])
        j_array_list2 = j_array_list([2, -2])
        input_cols = [
            bool_col(name="Boolean", data=[True, False]),
            byte_col(name="Byte", data=(1, -1)),
            char_col(name="Char", data="-1"),
            short_col(name="Short", data=[1, -1]),
            int_col(name="Int_", data=[1, -1]),
            long_col(name="Long_", data=[1, NULL_LONG]),
            long_col(name="NPLong", data=np.array([1, -1], dtype=np.int8)),
            float_col(name="Float_", data=[1.01, -1.01]),
            double_col(name="Double_", data=[1.01, -1.01]),
            string_col(name="String", data=["foo", "bar"]),
            datetime_col(name="Datetime", data=[1, -1]),
            pyobj_col(name="PyObj", data=[CustomClass(1, "1"), CustomClass(-1, "-1")]),
            pyobj_col(name="PyObj1", data=[[1, 2, 3], CustomClass(-1, "-1")]),
            pyobj_col(name="PyObj2", data=[False, "False"]),
            jobj_col(name="JObj", data=[j_array_list1, j_array_list2]),
        ]
        self.test_table = new_table(cols=input_cols)

    def tearDown(self) -> None:
        self.test_table = None
        super().tearDown()

    def test_to_pandas_no_conv_null(self):
        df = to_pandas(self.test_table, dtype_backend=None, conv_null=False)
        self.assertEqual(len(df.columns), len(self.test_table.columns))
        self.assertEqual(df.size, 2 * len(self.test_table.columns))
        df_series = [df[col] for col in list(df.columns)]
        for i, col in enumerate(self.test_table.columns):
            with self.subTest(col):
                if col.data_type.np_type != np.str_:
                    self.assertEqual(col.data_type.np_type, df_series[i].dtype)
                else:
                    # in pandas 3.0.0+, for string data, the default inferred type is now StringDtype instead of np.object_
                    self.assertIn(
                        df_series[i].dtype,
                        (np.object_, pd.StringDtype(na_value=np.nan)),
                    )
                self.assertEqual(col.name, df_series[i].name)

    def test_to_pandas_remaps(self):
        prepared_table = self.test_table.update(
            formulas=["Long = isNull(Long_) ? Double.NaN : Long_"]
        )

        df = to_pandas(
            prepared_table,
            cols=["Boolean", "Long"],
            dtype_backend=None,
            conv_null=False,
        )
        self.assertEqual(df["Long"].dtype, np.float64)
        self.assertEqual(df["Boolean"].values.dtype, np.bool_)

        df1 = pd.DataFrame([[1, float("Nan")], [True, False]])
        df1.equals(df)

    def test_vector_column(self):
        strings = ["Str1", "Str1", "Str2", "Str2", "Str2"]
        doubles = [1.0, 2.0, 4.0, 8.0, 16.0]
        test_table = new_table(
            [string_col("String", strings), double_col("Doubles", doubles)]
        )

        test_table = test_table.group_by(["String"])
        df = to_pandas(test_table, cols=["String", "Doubles"])
        self.assertEqual(df["String"].dtype, pd.StringDtype())
        self.assertEqual(df["Doubles"].dtype, np.object_)

        double_series = df["Doubles"]
        self.assertEqual([1.0, 2.0], list(double_series[0]))
        self.assertEqual([4.0, 8.0, 16.0], list(double_series[1]))

    def test_invalid_col_name(self):
        with self.assertRaises(DHError) as cm:
            to_pandas(self.test_table, cols=["boolean", "Long"])

        self.assertIn("boolean", str(cm.exception))

    def test_to_table(self):
        input_cols = [
            bool_col(name="Boolean", data=[True, False]),
            byte_col(name="Byte", data=(1, -1)),
            char_col(name="Char", data="-1"),
            short_col(name="Short", data=[1, -1]),
            int_col(name="Int", data=[1, -1]),
            long_col(name="Long", data=[1, NULL_LONG]),
            long_col(name="NPLong", data=np.array([1, -1], dtype=np.int8)),
            float_col(name="Float", data=[1.01, -1.01]),
            double_col(name="Double", data=[1.01, -1.01]),
        ]
        test_table = new_table(cols=input_cols)
        df = to_pandas(test_table, dtype_backend=None, conv_null=False)
        table_from_df = to_table(df)
        self.assert_table_equals(table_from_df, test_table)

    def test_to_table_boolean_with_none(self):
        input_cols = [bool_col(name="Boolean", data=[True, None])]
        table_with_null_bool = new_table(cols=input_cols)
        prepared_table = table_with_null_bool.update(
            formulas=[
                "Boolean = isNull(Boolean) ? (byte)NULL_BYTE : (Boolean == true ? 1: 0)"
            ]
        )
        df = to_pandas(prepared_table, dtype_backend=None, conv_null=False)
        table_from_df = to_table(df)
        self.assert_table_equals(table_from_df, prepared_table)

    def test_to_table_datetime_with_none(self):
        datetime_str = "2021-12-10T23:59:59 ET"
        dt = time.to_j_instant(datetime_str)

        datetime_str = "2021-12-10T23:59:59 US/Hawaii"
        dt1 = time.to_j_instant(datetime_str)

        input_cols = [datetime_col(name="Datetime", data=[1, None, dt, dt1])]
        table_with_null_dt = new_table(cols=input_cols)

        df = to_pandas(table_with_null_dt)
        table_from_df = to_table(df)
        self.assert_table_equals(table_from_df, table_with_null_dt)

    def test_round_trip_with_nulls(self):
        # Note that no two-way conversion for those types
        # j_array_list = dtypes.ArrayList([1, -1])
        # bool_col(name="Boolean", data=[True, None])]
        # string_col(name="String", data=["foo", None]),
        # jobj_col(name="JObj", data=[j_array_list, None]),
        input_cols = [
            # byte_col(name="Byte", data=(1, NULL_BYTE)),
            # char_col(name="Char", data=(1, NULL_CHAR)),
            # short_col(name="Short", data=[1, NULL_SHORT]),
            # int_col(name="Int_", data=[1, NULL_INT]),
            # long_col(name="Long_", data=[1, NULL_LONG]),
            # float_col(name="Float_", data=[1.01, np.nan]),
            # double_col(name="Double_", data=[1.01, np.nan]),
            datetime_col(name="Datetime", data=[1, None]),
            # pyobj_col(name="PyObj", data=[CustomClass(1, "1"), None]),
        ]
        test_table = new_table(cols=input_cols)
        df = to_pandas(test_table, dtype_backend=None)
        self.assertEqual(len(df.columns), len(test_table.columns))
        self.assertEqual(df.size, 2 * len(test_table.columns))
        test_table2 = to_table(df)
        self.assert_table_equals(test_table2, test_table)

    def test_to_table_category(self):
        df = pd.DataFrame({"A": ["a", "b", "a", "d"]})
        df["B"] = df["A"].astype("category")
        table = to_table(df)
        df2 = to_pandas(table)
        self.assertTrue(np.array_equal(df2["A"].values, df2["B"].values))

    def test_to_table_nullable(self):
        boolean_array = pd.array([True, False, None], dtype=pd.BooleanDtype())
        int8_array = pd.array([1, 2, None], dtype=pd.Int8Dtype())
        int16_array = pd.array([1, 2, None], dtype=pd.Int16Dtype())
        uint16_array = pd.array([1, 2, None], dtype=pd.UInt16Dtype())
        int32_array = pd.array([1, 2, None], dtype=pd.Int32Dtype())
        int64_array = pd.array([1, 2, None], dtype=pd.Int64Dtype())
        float_array = pd.array([1.1, 2.2, None], dtype=pd.Float32Dtype())
        double_array = pd.array([1.1, 2.2, None], dtype=pd.Float64Dtype())
        string_array = pd.array(["s11", "s22", None], dtype=pd.StringDtype())
        object_array = pd.array([pd.NA, "s22", None], dtype=object)

        df = pd.DataFrame(
            {
                "NullableBoolean": boolean_array,
                "NullableInt8": int8_array,
                "NullableInt16": int16_array,
                "NullableChar": uint16_array,
                "NullableInt32": int32_array,
                "NullableInt64": int64_array,
                "NullableFloat": float_array,
                "NullableDouble": double_array,
                "NullableString": string_array,
                "NullableObject": object_array,
            }
        )

        table = to_table(df)
        self.assertIs(table.columns[0].data_type, dtypes.bool_)
        self.assertIs(table.columns[1].data_type, dtypes.int8)
        self.assertIs(table.columns[2].data_type, dtypes.int16)
        self.assertIs(table.columns[3].data_type, dtypes.char)
        self.assertIs(table.columns[4].data_type, dtypes.int32)
        self.assertIs(table.columns[5].data_type, dtypes.int64)
        self.assertIs(table.columns[6].data_type, dtypes.float32)
        self.assertIs(table.columns[7].data_type, dtypes.double)
        self.assertIs(table.columns[8].data_type, dtypes.string)
        self.assertIs(table.columns[9].data_type, dtypes.string)

        self.assertEqual(table.size, 3)
        table_string = table.to_string()
        self.assertEqual(11, table_string.count("null"))
        self.assertEqual(0, table_string.count("NaN"))

    def test_arrow_backend(self):
        with self.subTest("pyarrow-backend"):
            df = pd.read_csv("tests/data/test_table.csv", dtype_backend="pyarrow")
            dh_table = to_table(df)
            df1 = to_pandas(dh_table, dtype_backend="pyarrow")
            self.assertTrue(df.equals(df1))

        with self.subTest("mixed python, numpy, arrow"):
            df = pandas.DataFrame(
                {
                    "pa_bool": pandas.Series([True, None], dtype="bool[pyarrow]"),
                    "pa_string": pandas.Series(
                        ["text1", None], dtype="string[pyarrow]"
                    ),
                    "pa_list": pandas.Series(
                        [["pandas", "arrow", "data"], None],
                        dtype=pandas.ArrowDtype(pa.list_(pa.string())),
                    ),
                    "pd_timestamp": pandas.Series(
                        pa.array(
                            [pd.Timestamp("2017-01-01T12:01:01", tz="UTC"), None],
                            type=pa.timestamp("ns"),
                        )
                    ),
                    "pd_datetime": pandas.Series(
                        pd.date_range(
                            "2022-01-01T00:00:01",
                            tz="Europe/London",
                            periods=2,
                            freq="3MS",
                        ),
                        dtype=pd.DatetimeTZDtype(unit="ns", tz="UTC"),
                    ),
                    "pa_byte": pandas.Series([1, None], dtype="int8[pyarrow]"),
                    "py_string": pandas.Series(["text1", None], dtype=pd.StringDtype()),
                    "pa_byte1": pandas.Series(np.array([1, 127], dtype=np.int8)),
                }
            )
            dh_table = to_table(df)
            self.assertEqual(dh_table.to_string().count("null"), 5)
            self.assertEqual(dh_table.to_string().count("NA"), 1)

    def test_arrow_backend_nulls(self):
        input_cols = [
            bool_col(name="Boolean", data=(True, False)),
            byte_col(name="Byte", data=(1, NULL_BYTE)),
            char_col(name="Char", data=(1, NULL_CHAR)),
            short_col(name="Short", data=[1, NULL_SHORT]),
            int_col(name="Int_", data=[1, NULL_INT]),
            long_col(name="Long_", data=[1, NULL_LONG]),
            float_col(name="Float_", data=[1.01, np.nan]),
            double_col(name="Double_", data=[1.01, np.nan]),
            datetime_col(name="Datetime", data=[1, None]),
            string_col(name="String", data=["text1", None]),
            # pyobj_col(name="PyObj", data=[CustomClass(1, "1"), None]), #DH arrow export it as strings
        ]
        test_table = new_table(cols=input_cols)
        df = to_pandas(test_table, dtype_backend="pyarrow")
        dh_table = to_table(df)
        self.assert_table_equals(test_table, dh_table)

    def test_np_nullable_backend_nulls(self):
        input_cols = [
            bool_col(name="Boolean", data=(True, False)),
            byte_col(name="Byte", data=(1, NULL_BYTE)),
            char_col(name="Char", data=(1, NULL_CHAR)),
            short_col(name="Short", data=[1, NULL_SHORT]),
            int_col(name="Int_", data=[1, NULL_INT]),
            long_col(name="Long_", data=[1, NULL_LONG]),
            float_col(name="Float_", data=[1.01, np.nan]),
            double_col(name="Double_", data=[1.01, np.nan]),
            datetime_col(name="Datetime", data=[1, None]),
            string_col(name="String", data=["text1", None]),
            # pyobj_col(name="PyObj", data=[CustomClass(1, "1"), None]),  # DH arrow export it as strings
        ]
        test_table = new_table(cols=input_cols)
        df = to_pandas(test_table, dtype_backend="numpy_nullable")
        dh_table = to_table(df)
        self.assert_table_equals(_nan_as_null_where_missing(test_table, df), dh_table)

    def test_to_pandas_with_barrage_encodings(self) -> None:
        # Dictionary columns become category columns. Run-end columns get their unencoded dtype.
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

        for dtype_backend in ["numpy_nullable", "pyarrow"]:
            with self.subTest(dtype_backend=dtype_backend):
                df_plain = to_pandas(source, dtype_backend=dtype_backend)
                df_encoded = to_pandas(encoded, dtype_backend=dtype_backend)

                self.assertIsInstance(df_encoded["Sym"].dtype, pd.CategoricalDtype)
                self.assertIsInstance(df_encoded["Both"].dtype, pd.CategoricalDtype)
                self.assertEqual(df_encoded["Block"].dtype, df_plain["Block"].dtype)
                self.assertTrue(df_encoded.isna().equals(df_plain.isna()))
                for name in ["Sym", "Block", "Both"]:
                    not_null = df_plain[name].notna()
                    self.assertEqual(
                        df_encoded[name][not_null].tolist(),
                        df_plain[name][not_null].tolist(),
                        name,
                    )

    def test_decode_run_end_ordered_dictionary(self) -> None:
        # Decoding run-end over an ordered dictionary keeps the dictionary ordered.
        runs = pc.run_end_encode(pa.array([0, 0, 1], pa.int32()))
        ree = pa.RunEndEncodedArray.from_arrays(
            runs.run_ends,
            pa.DictionaryArray.from_arrays(
                runs.values, pa.array(["a", "b"]), ordered=True
            ),
        )

        decoded = _decode_for_pandas(pa.table({"C": ree}))

        self.assertEqual(
            pa.dictionary(pa.int32(), pa.string(), ordered=True),
            decoded.schema.field("C").type,
        )
        self.assertEqual(["a", "a", "b"], decoded.column("C").to_pylist())

    def test_to_pandas_dictionary_timestamps(self) -> None:
        # Dictionary timestamps keep their time zone in to_pandas.
        source = empty_table(100).update(
            [
                "Dict = i >= 90 ? null : epochNanosToInstant((long) (i / 10) * 1000000000L)",
                "ReeDict = i >= 90 ? null : epochNanosToInstant((long) (i / 10) * 1000000000L)",
            ]
        )
        encoded = with_barrage_encodings(
            source, dict_cols=["Dict"], ree_dict_cols=["ReeDict"]
        )

        for dtype_backend in ["numpy_nullable", "pyarrow"]:
            with self.subTest(dtype_backend=dtype_backend):
                df_plain = to_pandas(source, dtype_backend=dtype_backend)
                df_encoded = to_pandas(encoded, dtype_backend=dtype_backend)

                for name in ["Dict", "ReeDict"]:
                    self.assertEqual(df_plain[name].dtype, df_encoded[name].dtype, name)
                    self.assertTrue(df_plain[name].equals(df_encoded[name]), name)

    def test_numpy_array(self):
        df_dict = {
            "Datetime_s": pd.Series(
                ["2016-01-01T00:00:01", "2018-01-01T00:00:01"],
                dtype=np.dtype("datetime64[s]"),
            ),
            "Datetime_ms": pd.Series(
                ["2016-01-01T00:00:01.001", "2018-01-01T00:00:01.001"],
                dtype=np.dtype("datetime64[ms]"),
            ),
            "Datetime_us": pd.Series(
                ["2016-01-01T00:00:01.000001", "2018-01-01T00:00:01.000001"],
                dtype=np.dtype("datetime64[us]"),
            ),
            "Datetime_ns": pd.Series(
                ["2016-01-01T00:00:01.000000001", "2018-01-01T00:00:01.000000001"],
                dtype=np.dtype("datetime64[ns]"),
            ),
        }
        df = pd.DataFrame(df_dict)
        dh_t = to_table(df)
        for c in dh_t.columns:
            self.assertEqual(c.data_type, dtypes.Instant)

    def test_pandas_category_type(self):
        df = pd.DataFrame(
            {
                "zipcode": {
                    17384: 98125,
                    2680: 98107,
                    722: 98005,
                    18754: 98109,
                    14554: 98155,
                },
                "bathrooms": {
                    17384: 1.5,
                    2680: 0.75,
                    722: 3.25,
                    18754: 1.0,
                    14554: 2.5,
                },
                "sqft_lot": {
                    17384: 1650,
                    2680: 3700,
                    722: 51836,
                    18754: 2640,
                    14554: 9603,
                },
                "bedrooms": {17384: 2, 2680: 2, 722: 4, 18754: 2, 14554: 4},
                "sqft_living": {
                    17384: 1430,
                    2680: 1440,
                    722: 4670,
                    18754: 1130,
                    14554: 3180,
                },
                "floors": {17384: 3.0, 2680: 1.0, 722: 2.0, 18754: 1.0, 14554: 2.0},
            }
        )
        df["zipcode"] = df.zipcode.astype("category")
        df["bathrooms"] = df.bathrooms.astype("category")
        t = to_table(df)
        self.assertEqual(t.columns[0].data_type, dtypes.int64)
        self.assertEqual(t.columns[1].data_type, dtypes.double)

    def test_conv_null(self):
        input_cols = [
            bool_col(name="Boolean", data=(True, NULL_BOOLEAN)),
            byte_col(name="Byte", data=(1, NULL_BYTE)),
            char_col(name="Char", data=(1, NULL_CHAR)),
            short_col(name="Short", data=[1, NULL_SHORT]),
            int_col(name="Int_", data=[1, NULL_INT]),
            long_col(name="Long_", data=[1, NULL_LONG]),
            float_col(name="Float_", data=[np.nan, NULL_FLOAT]),
            double_col(name="Double_", data=[np.nan, NULL_DOUBLE]),
            datetime_col(name="Datetime", data=[1, None]),
        ]
        t = new_table(cols=input_cols)
        df = to_pandas(t, conv_null=True)
        dh_table = to_table(df)
        self.assert_table_equals(_nan_as_null_where_missing(t, df), dh_table)

        dtype_backends = ["numpy_nullable", "pyarrow"]
        for dbe in dtype_backends:
            with self.subTest(dbe):
                df = to_pandas(t, dtype_backend=dbe)
                dh_table = to_table(df)
                self.assert_table_equals(_nan_as_null_where_missing(t, df), dh_table)

    def test_to_table_nullable_float_missing(self) -> None:
        for pd_dtype, dh_dtype in [
            (pd.Float32Dtype(), dtypes.float32),
            (pd.Float64Dtype(), dtypes.double),
        ]:
            with self.subTest(pd_dtype=pd_dtype):
                missing = pd.array([1.5, None, pd.NA], dtype=pd_dtype)
                # An unmasked NaN, which is what pandas 2 makes from an Arrow NaN.
                unmasked_nan = pd.arrays.FloatingArray(
                    np.array([np.nan], dtype=pd_dtype.numpy_dtype), np.array([False])
                )
                df = pd.DataFrame(
                    {
                        "X": pd.concat(
                            [pd.Series(missing), pd.Series(unmasked_nan)],
                            ignore_index=True,
                        )
                    }
                )
                self.assertEqual([False, True, True, False], df["X"].isna().tolist())

                t = to_table(df)
                self.assertEqual(dh_dtype, t.columns[0].data_type)
                self.assertEqual(
                    [False, True, True, False],
                    [row["N"] for row in t.update("N = isNull(X)").iter_dict(cols="N")],
                )
                self.assertEqual(
                    [False, False, False, True],
                    [row["N"] for row in t.update("N = isNaN(X)").iter_dict(cols="N")],
                )

    def test_to_table_nullable_float_follows_isna(self) -> None:
        # pandas 3 treats NaN as NA in nullable float dtypes unless future.distinguish_nan_and_na is on. pandas plans
        # to make that option the default and may later drop it. pandas 2 has no such option. So run under every
        # setting that exists, and derive the expected values from pandas' own isna, never from a fixed list.
        settings: list[bool | None] = [None]
        try:
            pd.get_option("future.distinguish_nan_and_na")
            settings += [False, True]
        except pd.errors.OptionError:
            pass

        source = new_table(
            [
                double_col("D", [1.5, math.nan, NULL_DOUBLE]),
                float_col("F", [1.5, math.nan, NULL_FLOAT]),
            ]
        )
        for setting in settings:
            option = (
                contextlib.nullcontext()
                if setting is None
                else pd.option_context("future.distinguish_nan_and_na", setting)
            )
            with option:
                zero = pd.array([0.0, 1.0], dtype=pd.Float64Dtype())
                dfs = {
                    "list": pd.DataFrame(
                        {
                            "D": pd.array(
                                [1.5, np.nan, None, pd.NA], dtype=pd.Float64Dtype()
                            )
                        }
                    ),
                    "0/0": pd.DataFrame({"D": zero / zero}),
                    "numpy_nullable": to_pandas(source, dtype_backend="numpy_nullable"),
                    "None": to_pandas(source, dtype_backend=None),
                }
                for name, df in dfs.items():
                    with self.subTest(setting=setting, data=name):
                        t = to_table(df)
                        for col in df.columns:
                            checks = t.update(
                                [f"IsNull = isNull({col})", f"IsNaN = isNaN({col})"]
                            )
                            rows = list(checks.iter_dict(cols=[col, "IsNull", "IsNaN"]))
                            for value, missing, row in zip(
                                df[col].to_numpy(dtype=object, na_value=None),
                                df[col].isna(),
                                rows,
                                strict=True,
                            ):
                                self.assertEqual(missing, row["IsNull"])
                                if missing:
                                    continue
                                if math.isnan(value):
                                    self.assertTrue(row["IsNaN"])
                                else:
                                    self.assertFalse(row["IsNaN"])
                                    self.assertEqual(value, row[col])

    def test_to_pandas_string_null(self) -> None:
        t = new_table([string_col("S", ["a", None])])

        df = to_pandas(t, dtype_backend=None)
        self.assertIsInstance(df["S"].dtype, pd.StringDtype)
        self.assertEqual("a", df["S"][0])
        self.assertIs(pd.NA, df["S"][1])
        self.assert_table_equals(t, to_table(df))

        # Without null conversion, the column is a NumPy str array, which has no null.
        with self.assertRaises(DHError) as cm:
            to_pandas(t, dtype_backend=None, conv_null=False)
        self.assertIn("the String data has a null", str(cm.exception))

    def test_to_table_readonly(self):
        source = new_table(
            cols=[
                int_col("Ints", [4, 5, 6]),
                float_col("Floats", [9.9, 8.8, 7.7]),
                double_col("Doubles", [0.1, 0.2, 0.3]),
            ]
        )
        df = to_pandas(source)
        t = to_table(df)
        self.assert_table_equals(source, t)

    def test_infer_objects(self):
        df = pd.DataFrame(
            {
                "A": pd.Series([1, 2, 3], dtype=np.dtype("O")),
                "B": pd.Series(["a", "b", "c"], dtype=np.dtype("O")),
                "C": pd.Series([1.1, 2.2, 3.3], dtype=np.dtype("O")),
                "D": pd.Series([True, False, True], dtype=np.dtype("O")),
                "E": pd.Series(
                    [
                        pd.Timestamp("2021-01-01"),
                        pd.Timestamp("2021-01-02"),
                        pd.Timestamp("2021-01-03"),
                    ],
                    dtype=np.dtype("O"),
                ),
                "F": pd.Series(
                    [
                        np.datetime64("2021-01-01"),
                        np.datetime64("2021-01-02"),
                        np.datetime64("2021-01-03"),
                    ],
                    dtype=np.dtype("O"),
                ),
            }
        )
        self.assertTrue(all(df[col].dtype == object for col in list(df)))
        t = to_table(df)
        self.assertEqual(t.columns[0].data_type, dtypes.int64)
        self.assertEqual(t.columns[1].data_type, dtypes.string)
        self.assertEqual(t.columns[2].data_type, dtypes.double)
        self.assertEqual(t.columns[3].data_type, dtypes.bool_)
        self.assertEqual(t.columns[4].data_type, dtypes.Instant)
        self.assertEqual(t.columns[5].data_type, dtypes.Instant)

        t = to_table(df, infer_objects=False)
        self.assertTrue(
            all([t.columns[i].data_type == dtypes.PyObject for i in range(6)])
        )


if __name__ == "__main__":
    unittest.main()
