#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#
import os
import random
import tempfile
import unittest
from typing import Optional

import numpy as np

import deephaven._udf as _udf
from deephaven import DHError, dtypes, empty_table, new_table, parquet
from deephaven.agg import count_where
from deephaven.column import int_col, long_col
from deephaven.execution_context import make_user_exec_ctx
from deephaven.filters import Filter, and_
from deephaven.table import Table
from deephaven.time import to_j_duration
from tests.test_udf_scalar_args import (
    _J_TYPE_J_ARRAY_TYPE_MAP,
    _J_TYPE_NP_DTYPE_MAP,
    _J_TYPE_NULL_MAP,
)
from tests.testbase import BaseTestCase


class VectorizationTestCase(BaseTestCase):
    def setUp(self):
        super().setUp()
        _udf.test_vectorization = True
        _udf.vectorized_count = 0

    def tearDown(self) -> None:
        _udf.test_vectorization = False
        _udf.vectorized_count = 0
        super().tearDown()

    def test_vectorization_exceptions(self):
        t = empty_table(1)

        def auto_func(p1, p2):
            return p1 + p2

        def no_param_func():
            return random.randint(0, 100)

        with self.assertRaises(DHError) as cm:
            t1 = t.update("X = auto_func(i)")
        self.assertRegex(str(cm.exception), r"missing 1 required positional argument")

        with self.assertRaises(DHError) as cm:
            t1 = t.update("X = (float)no_param_func(i, ii)")
        self.assertIn("Expected no arguments", str(cm.exception))

    def test_column_used_twice(self):
        def py_plus(p1, p2) -> int:
            return p1 + p2

        t = empty_table(1).update("X = py_plus(ii, ii)")

        self.assertEqual(_udf.vectorized_count, 1)

    def test_vectorized_no_arg(self):
        def py_random() -> int:
            return random.randint(0, 100)

        t = empty_table(1).update("X = py_random()")

        self.assertEqual(_udf.vectorized_count, 1)

    def test_vectorized_const_arg(self):
        def py_const(seed) -> int:
            random.seed(seed)
            return random.randint(0, 100)

        expected_count = 0
        t = empty_table(10).update("X = py_const(3)")
        expected_count += 1
        self.assertEqual(_udf.vectorized_count, expected_count)

        seed = 10
        t = empty_table(10).update("X = py_const(seed)")
        expected_count += 1
        self.assertEqual(_udf.vectorized_count, expected_count)

        t = empty_table(10).update("X = py_const(30*1024*1024*1024)")
        self.assertEqual(_udf.vectorized_count, expected_count)

        t = empty_table(10).update("X = py_const(30000000000L)")
        expected_count += 1
        self.assertEqual(_udf.vectorized_count, expected_count)

        t = empty_table(10).update("X = py_const(100.01)")
        expected_count += 1
        self.assertEqual(_udf.vectorized_count, expected_count)

        t = empty_table(10).update("X = py_const(100.01f)")
        expected_count += 1
        self.assertEqual(_udf.vectorized_count, expected_count)

        with self.assertRaises(DHError) as cm:
            t = empty_table(1).update("X = py_const(NULL_INT)")
        self.assertIn("NULL_INT", str(cm.exception))

        def py_const_str(s) -> str:
            return str(random.randint(1, 1000000000)) + "hello " + str(s) + "!"

        t = empty_table(10).update("X = py_const_str(`Deephaven`)")
        expected_count += 1
        self.assertEqual(_udf.vectorized_count, expected_count)

        t = empty_table(10).update("X = py_const_str(null)")
        expected_count += 1
        self.assertEqual(_udf.vectorized_count, expected_count)

        t = empty_table(10).update("X = py_const_str(true)")
        expected_count += 1
        self.assertEqual(_udf.vectorized_count, expected_count)

        t = t.update("Y = py_const_str(X)")
        expected_count += 1
        self.assertEqual(_udf.vectorized_count, expected_count)

    def test_vectorized_time_literal_arg(self):
        def py_dur(x: int, d) -> str:
            return f"{x}:{d}"

        def py_ok(x: int, d) -> bool:
            return x > 1 and d is not None

        dur = to_j_duration("PT1S")
        source = empty_table(3).update("X = i")
        literal = source.update("Y = py_dur(X, 'PT1s')")
        self.assertEqual(_udf.vectorized_count, 1)
        self.assert_table_equals(source.update("Y = py_dur(X, dur)"), literal)
        self.assertEqual(_udf.vectorized_count, 2)
        self.assert_table_equals(source.update("Y = X + `:PT1S`"), literal)

        self.assertEqual(source.where("py_ok(X, 'PT1s')").size, 1)
        self.assertEqual(_udf.vectorized_count, 3)

    def test_multiple_formulas(self):
        def pyfunc(p1, p2, p3) -> int:
            return p1 + p2 + p3

        t = (
            empty_table(1)
            .update("X = i")
            .update(["Y = pyfunc(X, i, 33)", "Z = pyfunc(X, ii, 66)"])
        )
        self.assertEqual(_udf.vectorized_count, 2)
        self.assertIn("33", t.to_string(cols=["Y"]))
        self.assertIn("66", t.to_string(cols=["Z"]))

    def test_multiple_formulas_vectorized(self):
        def pyfunc(p1, p2, p3) -> int:
            return p1 + p2 + p3

        t = (
            empty_table(1)
            .update("X = i")
            .update(["Y = pyfunc(X, i, 33)", "Z = pyfunc(X, ii, 66)"])
        )
        self.assertEqual(_udf.vectorized_count, 2)
        self.assertIn("33", t.to_string(cols=["Y"]))
        self.assertIn("66", t.to_string(cols=["Z"]))

    def test_filters(self):
        def pyfunc_int(p1, p2, p3) -> int:
            return p1 * p2 * p3

        def pyfunc_bool(p1, p2, p3) -> bool:
            return p1 * p2 * p3

        with self.assertRaises(DHError) as cm:
            t = (
                empty_table(10)
                .view(formulas=["I=ii", "J=(ii * 2)"])
                .where("pyfunc_int(I, 3, J)")
            )
        self.assertEqual(_udf.vectorized_count, 0)
        self.assertIn("boolean required", str(cm.exception))

        t = (
            empty_table(10)
            .view(formulas=["I=ii", "J=(ii * 2)"])
            .where("pyfunc_bool(I, 3, J)")
        )
        self.assertEqual(_udf.vectorized_count, 1)
        self.assertGreater(t.size, 1)

    def test_multiple_filters(self):
        def pyfunc_bool(p1, p2, p3) -> bool:
            return p1 * p2 * p3

        conditions = ["pyfunc_bool(I, 3, J)", "pyfunc_bool(i, 10, ii)"]
        filters = Filter.from_(conditions)
        t = empty_table(10).view(formulas=["I=ii", "J=(ii * 2)"]).where(filters)
        self.assertEqual(2, _udf.vectorized_count)

        filter_and = and_(filters)
        t1 = empty_table(10).view(formulas=["I=ii", "J=(ii * 2)"]).where(filter_and)
        self.assertEqual(4, _udf.vectorized_count)
        self.assertEqual(t1.size, t.size)
        self.assertEqual(9, t.size)

    def test_multiple_filters_vectorized(self):
        def pyfunc_bool(p1, p2, p3) -> bool:
            return p1 * p2 * p3

        conditions = ["pyfunc_bool(I, 3, J)", "pyfunc_bool(i, 10, ii)"]
        filters = Filter.from_(conditions)
        t = empty_table(10).view(formulas=["I=ii", "J=(ii * 2)"]).where(filters)
        self.assertEqual(2, _udf.vectorized_count)

        filter_and = and_(filters)
        t1 = empty_table(10).view(formulas=["I=ii", "J=(ii * 2)"]).where(filter_and)
        self.assertEqual(4, _udf.vectorized_count)
        self.assertEqual(t1.size, t.size)
        self.assertEqual(9, t.size)

    def test_filter_before_deferred_rename(self):
        # A Parquet table defers a rename, and a filter on a renamed column moves before the rename, reading the
        # source column under the source column's name. The table coalesces in assert_table_equals, after filtered()
        # returns, so the renamed filter must also keep is_small, a local variable of filtered().
        def filtered(t: Table, column: str) -> Table:
            def is_small(x) -> bool:
                return x < 4

            return t.where(f"is_small({column})")

        with tempfile.TemporaryDirectory() as temp_dir:
            path = os.path.join(temp_dir, "source.parquet")
            parquet.write(
                empty_table(10).update(["A = (int) ii", "B = (int) (10 - ii)"]), path
            )
            mem_table = parquet.read(path).select()
            for renames, column in ((["X = A"], "X"), (["A = B", "B = A"], "A")):
                with self.subTest(renames=renames):
                    expected = filtered(mem_table.rename_columns(renames), column)
                    actual = filtered(
                        parquet.read(path).rename_columns(renames), column
                    )
                    self.assert_table_equals(actual, expected)
        self.assertGreater(_udf.vectorized_count, 0)

    def test_count_where_vectorized_later_filter(self):
        def pyfunc_bool(p1) -> bool:
            return p1 % 2 == 0

        # Without group-by columns, count_where takes its count from the return value of the last filter's filterAnd,
        # which must be the number of values still true: rows 1 and 3 pass both filters.
        t = new_table([int_col("X", [1, 2, -3, 4]), int_col("Y", [1, 2, 3, 4])])
        # agg_by adds the caller's variables to the query scope only for formula aggregations
        with make_user_exec_ctx(freeze_vars=["pyfunc_bool"]):
            counted = t.agg_by(count_where("N", ["X > 0", "pyfunc_bool(Y)"]))
        self.assertGreater(_udf.vectorized_count, 0)
        self.assert_table_equals(new_table([long_col("N", [2])]), counted)

    def test_return_types(self):
        def pyfunc_bool() -> bool:
            return True

        def pyfunc_byte() -> np.int8:
            return 100

        def pyfunc_short() -> np.int16:
            return 100

        def pyfunc_int() -> np.int32:
            return 100

        def pyfunc_long() -> np.int64:
            return 100

        def pyfunc_float() -> np.float32:
            return 100

        def pyfunc_double() -> np.float64:
            return 1000

        def pyfunc_str() -> str:
            return "abc"

        def pyfunc_obj() -> object:
            return [1, 2]

        t = empty_table(1).update("X = pyfunc_bool()")
        self.assertEqual(t.columns[0].data_type, dtypes.bool_)
        t = empty_table(1).update("X = pyfunc_byte()")
        self.assertEqual(t.columns[0].data_type, dtypes.byte)
        t = empty_table(1).update("X = pyfunc_short()")
        self.assertEqual(t.columns[0].data_type, dtypes.short)
        t = empty_table(1).update("X = pyfunc_int()")
        self.assertEqual(t.columns[0].data_type, dtypes.int32)
        t = empty_table(1).update("X = pyfunc_long()")
        self.assertEqual(t.columns[0].data_type, dtypes.long)
        t = empty_table(1).update("X = pyfunc_float()")
        self.assertEqual(t.columns[0].data_type, dtypes.float32)
        t = empty_table(1).update("X = pyfunc_double()")
        self.assertEqual(t.columns[0].data_type, dtypes.double)
        t = empty_table(1).update("X = pyfunc_str()")
        self.assertEqual(t.columns[0].data_type, dtypes.string)
        t = empty_table(1).update("X = pyfunc_obj()")
        self.assertEqual(t.columns[0].data_type, dtypes.PyObject)

    def test_varargs_still_work(self):
        cols = ["A", "B", "C", "D"]

        def my_sum(*args):
            return sum(args)

        source = new_table([int_col(c, [0, 1, 2, 3, 4, 5, 6]) for c in cols])
        result = source.update(f"X = my_sum({','.join(cols)})")
        self.assertEqual(len(cols) + 1, len(result.definition))
        self.assertEqual(_udf.vectorized_count, 0)

    def test_enclosed_by_parentheses(self):
        def sinc(x) -> np.double:
            return np.sinc(x)

        t = empty_table(100).update(["X = 0.1 * i", "SincXS=((sinc(X)))"])
        self.assertEqual(t.columns[1].data_type, dtypes.double)
        self.assertEqual(_udf.vectorized_count, 1)

        def sinc2(x):
            return np.sinc(x)

        t = empty_table(100).update(["X = 0.1 * i", "SincXS=((sinc2(X)))"])
        self.assertEqual(t.columns[1].data_type, dtypes.PyObject)

    def test_optional_annotations(self):
        def pyfunc(p1: np.int32, p2: np.int64, p3: Optional[np.int32]) -> Optional[int]:
            total = p1 + p2 + p3
            return None if total % 3 == 0 else total

        t = (
            empty_table(10)
            .update("X = i")
            .update(["Y = pyfunc(X, i, 13)", "Z = pyfunc(X, ii, 66)"])
        )
        self.assertEqual(_udf.vectorized_count, 2)
        self.assertIn("13", t.to_string(cols=["Y"]))
        self.assertIn("null", t.to_string())
        self.assertEqual(t.columns[1].data_type, dtypes.long)
        self.assertEqual(t.columns[2].data_type, dtypes.long)

    def test_1d_array_args_no_null(self):
        col1_formula = "Col1 = i % 3"
        for j_dtype, np_dtype in _J_TYPE_NP_DTYPE_MAP.items():
            col2_formula = f"Col2 = ({j_dtype})i"
            with self.subTest(j_dtype):
                tbl = (
                    empty_table(10)
                    .update([col1_formula, col2_formula])
                    .group_by("Col1")
                    .update("Col2 = Col2.toArray()")
                )

                func_str = f"""
def test_udf(col1, col2: np.ndarray[{_J_TYPE_NP_DTYPE_MAP[j_dtype]}]) -> np.ndarray[{_J_TYPE_NP_DTYPE_MAP[j_dtype]}]:
    return col2 + 5
                            """
                exec(func_str, globals())

                res = tbl.update("Col3 = test_udf(Col1, Col2)")
                self.assertEqual(res.columns[0].data_type, dtypes.int32)
                self.assertEqual(
                    res.columns[1].data_type, _J_TYPE_J_ARRAY_TYPE_MAP[j_dtype]
                )
                self.assertEqual(
                    res.columns[2].data_type, _J_TYPE_J_ARRAY_TYPE_MAP[j_dtype]
                )

                self.assertEqual(_udf.vectorized_count, 1)
                _udf.vectorized_count = 0

    def test_1d_array_args_null(self):
        col1_formula = "Col1 = i % 3"
        for j_dtype, null_name in _J_TYPE_NULL_MAP.items():
            col2_formula = f"Col2 = i % 3 == 0? {null_name} : ({j_dtype})i"
            with self.subTest(j_dtype):
                tbl = (
                    empty_table(10)
                    .update([col1_formula, col2_formula])
                    .group_by("Col1")
                    .update("Col2 = Col2.toArray()")
                )

                func_str = f"""
def test_udf(col1, col2: np.ndarray[{_J_TYPE_NP_DTYPE_MAP[j_dtype]}]) -> np.ndarray[{_J_TYPE_NP_DTYPE_MAP[j_dtype]}]:
    return col2 + 5
                        """
                exec(func_str, globals())

                res = tbl.update("Col3 = test_udf(Col1, Col2)")
                self.assertEqual(res.columns[0].data_type, dtypes.int32)
                self.assertEqual(
                    res.columns[1].data_type, _J_TYPE_J_ARRAY_TYPE_MAP[j_dtype]
                )
                self.assertEqual(
                    res.columns[2].data_type, _J_TYPE_J_ARRAY_TYPE_MAP[j_dtype]
                )
                self.assertEqual(_udf.vectorized_count, 1)
                _udf.vectorized_count = 0

    def test_1d_str_bool_datetime_array(self):
        with self.subTest("str"):

            def f1(p1: np.ndarray[str]) -> np.bool_:
                return (p1 == "deephaven").any()

            # A NumPy str array has no null, so a null String raises.
            t = (
                empty_table(10)
                .update(["X = i % 3", "Y = i % 2 == 0? `deephaven`: null"])
                .group_by("X")
                .update("Y = Y.toArray()")
            )
            with self.assertRaises(DHError) as cm:
                t.update(["X1 = f1(Y)"])
            self.assertIn("the String data has a null", str(cm.exception))
            _udf.vectorized_count = 0

            t = (
                empty_table(10)
                .update(["X = i % 3", "Y = i % 2 == 0? `deephaven`: `core`"])
                .group_by("X")
                .update("Y = Y.toArray()")
            )
            t1 = t.update(["X1 = f1(Y)"])
            self.assertEqual(t1.columns[2].data_type, dtypes.bool_)
            self.assertEqual(3, t1.to_string().count("true"))
            self.assertEqual(_udf.vectorized_count, 1)
            _udf.vectorized_count = 0

        with self.subTest("datetime"):

            def f2(p1: np.ndarray[np.datetime64]) -> np.bool_:
                return np.isnat(p1).any()

            t = (
                empty_table(10)
                .update(["X = i % 3", "Y = i % 2 == 0? now() : null"])
                .group_by("X")
                .update("Y = Y.toArray()")
            )
            t1 = t.update(["X1 = f2(Y)"])
            self.assertEqual(t1.columns[2].data_type, dtypes.bool_)
            self.assertEqual(3, t1.to_string().count("true"))
            self.assertEqual(_udf.vectorized_count, 1)
            _udf.vectorized_count = 0

        with self.subTest("boolean"):

            def f3(p1: np.ndarray[np.bool_]) -> np.ndarray[np.bool_]:
                return np.invert(p1)

            t = (
                empty_table(10)
                .update(["X = i % 3", "Y = i % 2 == 0? true : false"])
                .group_by("X")
                .update("Y = Y.toArray()")
            )
            t1 = t.update(["X1 = f3(Y)"])
            self.assertEqual(_udf.vectorized_count, 1)
            _udf.vectorized_count = 0

            # A NumPy bool array has no null, so a null Boolean raises.
            t = (
                empty_table(10)
                .update(["X = i % 3", "Y = i % 2 == 0? true : null"])
                .group_by("X")
                .update("Y = Y.toArray()")
            )
            with self.assertRaises(DHError) as cm:
                t.update(["X1 = f3(Y)"])
            self.assertIn("the Boolean data has a null", str(cm.exception))
            _udf.vectorized_count = 0

    def test_no_signature_array(self):
        builtin_max = max

        t = (
            empty_table(10)
            .update(["X = i % 3", "Y = i % 2 == 0? `deephaven`: `rocks`"])
            .group_by("X")
            .update("Y = Y.toArray()")
        )
        t1 = t.update(["X1 = builtin_max(Y)"])
        self.assertEqual(t1.columns[2].data_type, dtypes.JObject)
        self.assertEqual(_udf.vectorized_count, 0)
        _udf.vectorized_count = 0


if __name__ == "__main__":
    unittest.main()
