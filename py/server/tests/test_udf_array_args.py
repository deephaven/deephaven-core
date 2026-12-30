#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#
import unittest
from typing import (  # noqa: F401
    Any,
    Dict,
    List,
    Literal,
    Optional,
    Sequence,
    Set,
    Tuple,
    Union,
)

import numpy as np

from deephaven import DHError, dtypes, empty_table
from deephaven.jcompat import dh_null_to_nan
from deephaven.numpy import to_numpy
from tests.testbase import BaseTestCase

from .test_udf_scalar_args import (
    _J_TYPE_J_ARRAY_TYPE_MAP,  # noqa: F401
    _J_TYPE_NP_DTYPE_MAP,
    _J_TYPE_NULL_MAP,
)


class UdfArrayArgsTest(BaseTestCase):
    def test_no_or_object_typehints(self):
        type_hints = {
            "",
            ": object",
            ": Any",
            ": Optional[Any]",
        }
        x_formula = "X = i % 10"
        for th in type_hints:
            with self.subTest("no null cells"):
                for j_dtype, np_dtype in _J_TYPE_NP_DTYPE_MAP.items():
                    y_formula = f"Y = ({j_dtype})i"
                    with self.subTest(j_dtype):
                        tbl = (
                            empty_table(100)
                            .update([x_formula, y_formula])
                            .group_by("X")
                        )

                        func_str = f"""
def test_udf(x {th}, y {th}) -> bool:
    j_array_type = _J_TYPE_J_ARRAY_TYPE_MAP[{j_dtype!r}].j_type
    return isinstance(x, int) and isinstance(y, j_array_type)
                            """
                        exec(func_str, globals())
                        res = tbl.update("Z = test_udf(X, Y)")
                        self.assertEqual(10, res.to_string().count("true"))

            with self.subTest(
                "with null cells"
            ):  # no auto DH null to np.nan conversion
                for j_dtype, null_name in _J_TYPE_NULL_MAP.items():
                    y_formula = f"Y = i % 3 == 0? {null_name} : ({j_dtype})i"
                    with self.subTest(j_dtype):
                        tbl = (
                            empty_table(100)
                            .update([x_formula, y_formula])
                            .group_by("X")
                        )

                        func_str = f"""
def test_udf(x {th}, y {th}) -> np.bool_:
    j_array_type = _J_TYPE_J_ARRAY_TYPE_MAP[{j_dtype!r}].j_type
    return (isinstance(x, int) and isinstance(y, j_array_type) and np.any(np.array(y) == {null_name}))
                            """
                        exec(f"from deephaven.constants import {null_name}", globals())
                        exec(func_str, globals())
                        res = tbl.update("Z = test_udf(X, Y)")
                        self.assertEqual(10, res.to_string().count("true"))
                        exec(f"del {null_name}", globals())

            with self.subTest("null arrays"):  # arrays are considered nullable
                for j_dtype, null_name in _J_TYPE_NULL_MAP.items():
                    y_formula = f"Y = i % 3 == 0? {null_name} : ({j_dtype})i"
                    with self.subTest(j_dtype):
                        tbl = (
                            empty_table(100)
                            .update([x_formula, y_formula])
                            .group_by("X")
                            .update("Y = X % 2 == 0? null : Y")
                        )

                        func_str = f"""
def test_udf(x {th}, y {th}) -> bool:
    j_array_type = _J_TYPE_J_ARRAY_TYPE_MAP[{j_dtype!r}].j_type
    return y is None
                            """
                        exec(func_str, globals())
                        res = tbl.update("Z = test_udf(X, Y)")
                        self.assertEqual(5, res.to_string().count("true"))

    def test_np_primitive_array(self):
        x_formula = "X = i % 10"
        with self.subTest("no null elements"):
            for j_dtype, np_dtype in _J_TYPE_NP_DTYPE_MAP.items():
                y_formula = f"Y = ({j_dtype})i"
                with self.subTest(j_dtype):
                    tbl = empty_table(100).update([x_formula, y_formula]).group_by("X")

                    func_str = f"""
def test_udf(x, y: np.ndarray[{np_dtype}]) -> np.bool_:
    return (isinstance(x, int) and isinstance(y, np.ndarray) and y.dtype.type == {np_dtype} and np.nanmean(
    y) == np.mean( y))
                            """
                    exec(func_str, globals())
                    res = tbl.update("Z = test_udf(X, Y)")
                    self.assertEqual(10, res.to_string().count("true"))

        with self.subTest("with null elements"):
            for j_dtype, null_name in _J_TYPE_NULL_MAP.items():
                y_formula = f"Y = i % 3 == 0? {null_name} : ({j_dtype})i"
                with self.subTest(j_dtype):
                    tbl = empty_table(100).update([x_formula, y_formula]).group_by("X")

                    func_str = f"""
def test_udf(x, y: np.ndarray[{_J_TYPE_NP_DTYPE_MAP[j_dtype]}]) -> np.bool_:
    return (isinstance(x, int) and isinstance(y, np.ndarray) and y.dtype.type == 
    {_J_TYPE_NP_DTYPE_MAP[j_dtype]} and np.nanmean(y) == np.mean( y))
                            """
                    exec(func_str, globals())

                    res = tbl.update("Z = test_udf(X, Y)")
                    self.assertEqual(10, res.to_string().count("true"))

    def test_np_object_array(self):
        with self.subTest("PyObject"):

            class C:
                pass

            t = empty_table(10).update(["X = i % 3", "Y = C()"])
            self.assertEqual(t.columns[1].data_type, dtypes.PyObject)
            t = t.group_by("X")

            def test_udf(
                x, y: np.ndarray[C]
            ) -> bool:  # not conversion supported typehint
                import jpy

                return isinstance(y, jpy.JType)

            t1 = t.update("Z = test_udf(X, Y)")
            self.assertEqual(3, t1.to_string().count("true"))

        with self.subTest("JObject"):

            def fn(col) -> List:
                return [col]

            t = empty_table(10).update("X = i % 3").update("Y= fn(X + 1)")
            self.assertEqual(t.columns[1].data_type, dtypes.JObject)
            t = t.group_by("X")

            def test_udf(
                x, y: np.ndarray[List]
            ) -> bool:  # not conversion supported typehint
                import jpy

                return isinstance(y, jpy.JType)

            t1 = t.update("Z = test_udf(X, Y)")
            self.assertEqual(3, t1.to_string().count("true"))

    def test_str_bool_datetime_array(self):
        with self.subTest("str"):

            def test_udf(p1: np.ndarray[str], *, p2=None) -> bool:
                return bool(len(p1))

            # A NumPy str array has no null, so a null String raises.
            t = (
                empty_table(10)
                .update(["X = i % 3", "Y = i % 2 == 0? `deephaven`: null"])
                .group_by("X")
            )
            with self.assertRaises(DHError) as cm:
                t.update(["X1 = test_udf(Y)"])
            self.assertIn("the String data has a null", str(cm.exception))

            t = (
                empty_table(10)
                .update(["X = i % 3", "Y = i % 2 == 0? `deephaven`: `core`"])
                .group_by("X")
            )
            t1 = t.update(["X1 = test_udf(Y)"])
            self.assertEqual(t1.columns[2].data_type, dtypes.bool_)
            with self.assertRaises(DHError) as cm:
                t2 = t.update(["X1 = test_udf(null, Y )"])
            self.assertRegex(str(cm.exception), "test_udf: Expected .* got null")

            def test_udf(p1: Union[np.ndarray[str], None], p2=None) -> bool:
                return bool(len(p1)) if p1 is not None else False

            t2 = t.update(["X1 = test_udf(null, Y)"])
            self.assertEqual(3, t2.to_string().count("false"))

            def test_udf(p1: np.ndarray[str] | None, p2=None) -> bool:
                return bool(len(p1)) if p1 is not None else False

            t3 = t.update(["X1 = test_udf(null, Y)"])
            self.assertEqual(3, t3.to_string().count("false"))

        with self.subTest("datetime"):

            def test_udf(p1: np.ndarray[np.datetime64], p2=None) -> bool:
                return bool(len(p1))

            t = (
                empty_table(10)
                .update(["X = i % 3", "Y = i % 2 == 0? now() : null"])
                .group_by("X")
            )
            t1 = t.update(["X1 = test_udf(Y)"])
            self.assertEqual(t1.columns[2].data_type, dtypes.bool_)
            with self.assertRaises(DHError) as cm:
                t2 = t.update(["X1 = test_udf(null, Y )"])
            self.assertRegex(str(cm.exception), "test_udf: Expected .* got null")

            def test_udf(p1: Union[np.ndarray[np.datetime64], None], p2=None) -> bool:
                return bool(len(p1)) if p1 is not None else False

            t2 = t.update(["X1 = test_udf(null, Y)"])
            self.assertEqual(3, t2.to_string().count("false"))

        with self.subTest("boolean"):

            def test_udf(p1: np.ndarray[np.bool_], p2=None) -> bool:
                return bool(len(p1))

            # A NumPy bool array has no null, so a null Boolean raises.
            t = (
                empty_table(10)
                .update(["X = i % 3", "Y = i % 2 == 0? true : null"])
                .group_by("X")
            )
            with self.assertRaises(DHError) as cm:
                t.update(["X1 = test_udf(Y)"])
            self.assertIn("the Boolean data has a null", str(cm.exception))
            t = (
                empty_table(10)
                .update(["X = i % 3", "Y = i % 2 == 0? true : false"])
                .group_by("X")
            )
            t1 = t.update(["X1 = test_udf(Y)"])
            self.assertEqual(t1.columns[2].data_type, dtypes.bool_)
            with self.assertRaises(DHError) as cm:
                t2 = t.update(["X1 = test_udf(null, Y )"])
            self.assertRegex(str(cm.exception), "test_udf: Expected .* got null")

            def test_udf(p1: Optional[np.ndarray[bool]], p2=None) -> bool:
                return bool(len(p1)) if p1 is not None else False

            t2 = t.update(["X1 = test_udf(null, Y)"])
            self.assertEqual(3, t2.to_string(cols="X1").count("false"))

    def test_explicit_bool_str_array(self) -> None:
        # A Java Boolean[] or String[] is itself an Object[]. As the only argument of a call that is not vectorized,
        # it must reach the UDF as one array, as it does in a vectorized call.
        cases = {
            "np.ndarray[np.bool_]": ("BA", "[True, False]"),
            "np.ndarray[np.str_]": ("SA", "['a', 'b']"),
            "np.ndarray[object]": ("NA", "[True, None, False]"),
            "object": ("NA", "[True, None, False]"),
            "Any": ("NS", "['a', None]"),
            "": ("NS", "['a', None]"),
        }
        t = empty_table(1).update(
            [
                "BA = new Boolean[]{true, false}",
                "SA = new String[]{`a`, `b`}",
                "NA = new Boolean[]{true, null, false}",
                "NS = new String[]{`a`, null}",
            ]
        )
        for th, (col, expected) in cases.items():
            with self.subTest(th or "no hint"):
                hint = f": {th}" if th else ""
                exec(
                    f"def f(a{hint}) -> str:\n    return str([v.item() if isinstance(v, np.generic) else v for v in a])",
                    globals(),
                )
                # The first formula is vectorized, the second is not.
                t1 = t.update([f"R = f({col})", f"R2 = `` + f({col})"])
                self.assertEqual(expected, to_numpy(t1, ["R"]).ravel()[0])
                self.assertEqual(expected, to_numpy(t1, ["R2"]).ravel()[0])

        # A null array reaches the UDF as one None argument.
        t = empty_table(1).update(["NBA = (Boolean[]) null", "NSA = (String[]) null"])
        for th in ("object", "Any", ""):
            for col in ("NBA", "NSA"):
                with self.subTest(f"null {col}, {th or 'no hint'}"):
                    hint = f": {th}" if th else ""
                    exec(f"def f(a{hint}) -> str:\n    return repr(a)", globals())
                    t1 = t.update([f"R = f({col})", f"R2 = `` + f({col})"])
                    self.assertEqual("None", to_numpy(t1, ["R"]).ravel()[0])
                    self.assertEqual("None", to_numpy(t1, ["R2"]).ravel()[0])

    def test_unsupported(self):
        unsupported = {
            "Sequence",
            "Sequence[Any]",
            "list[int]",
            "tuple[int]",
            "Set[int]",
            "dict[int, int]",
            "bytes",
            "bytearray",
            "Literal['A', 'B']",
            "np.ndarray",
            "np.ndarray[Any]",
        }
        for th in unsupported:
            with self.subTest(th):
                func_str = f"""
def test_udf(x, y: {th}) -> bool:
    return True
                """
                exec(func_str, globals())

                with self.assertRaises(DHError) as cm:
                    t = (
                        empty_table(1)
                        .update(["X = i", "Y = ii"])
                        .group_by("X")
                        .update(["Z = test_udf(X, Y.toArray())"])
                    )
                self.assertRegex(str(cm.exception), "test_udf: Unsupported type hint")

        with self.subTest("Union with supported type hint"):
            for th in unsupported:
                with self.subTest(th):
                    func_str = f"""
def test_udf(x, y: Union[{th}, np.ndarray[np.int64]]) -> bool:
    return True
                    """
                    exec(func_str, globals())

                    t = (
                        empty_table(1)
                        .update(["X = i", "Y = ii"])
                        .group_by("X")
                        .update(["Z = test_udf(X, Y.toArray())"])
                    )
                    self.assertEqual(t.columns[2].data_type, dtypes.bool_)

    def test_dh_null_conversion(self):
        x_formula = "X = i % 10"
        for j_dtype, null_name in _J_TYPE_NULL_MAP.items():
            y_formula = f"Y = i % 3 == 0? {null_name} : ({j_dtype})i"
            with self.subTest(j_dtype):
                tbl = empty_table(100).update([x_formula, y_formula]).group_by("X")

                func_str = f"""
def test_udf(x, y: np.ndarray[{_J_TYPE_NP_DTYPE_MAP[j_dtype]}]) -> bool:
    z = dh_null_to_nan(y, type_promotion=True)
    check_y = (isinstance(x, int) and isinstance(y, np.ndarray) and y.dtype.type == 
{_J_TYPE_NP_DTYPE_MAP[j_dtype]} and np.nanmean(y) == np.mean( y))
    check_z = np.any(np.isnan(z)) and (z.dtype.type == np.float64 if y.dtype.type not in {{np.float32, np.float64}} 
    else z.dtype == y.dtype)
    return check_y and check_z 
                """
                exec(func_str, globals())

                res = tbl.update("Z = test_udf(X, Y)")
                self.assertEqual(10, res.to_string().count("true"))

                func_str = f"""
def test_udf(x, y: np.ndarray[{_J_TYPE_NP_DTYPE_MAP[j_dtype]}]) -> bool:
    z = dh_null_to_nan(y, type_promotion=False)
    return True
                """
                exec(func_str, globals())
                if j_dtype not in {"float", "double"}:
                    with self.assertRaises(DHError) as cm:
                        res = tbl.update("Z = test_udf(X, Y)")
                    self.assertRegex(
                        str(cm.exception),
                        "failed to convert DH nulls to np.nan .* type_promotion is False",
                    )
                else:
                    res = tbl.update("Z = test_udf(X, Y)")
                    self.assertEqual(10, res.to_string().count("true"))

        with self.subTest("boolean"):

            def test_udf(
                p1: np.ndarray[np.bool_], p2=None, tp: bool = True
            ) -> np.bool_:
                z = dh_null_to_nan(p1, type_promotion=tp)
                return z.dtype.type == np.float64 and np.any(np.isnan(z))

            # A null Boolean raises before the UDF runs, so dh_null_to_nan never sees it.
            t = (
                empty_table(100)
                .update(["X = i % 10", "Y = i % 3 == 0? true : null"])
                .group_by("X")
            )
            with self.assertRaises(DHError) as cm:
                t.update(["X1 = test_udf(Y)"])
            self.assertIn("the Boolean data has a null", str(cm.exception))

            t = empty_table(100).update(["X = i % 10", "Y = i % 3 == 0"]).group_by("X")
            with self.assertRaises(DHError) as cm:
                t.update(["X1 = test_udf(Y, null, false)"])
            self.assertRegex(
                str(cm.exception),
                "failed to convert DH nulls to np.nan .* type_promotion is False",
            )


if __name__ == "__main__":
    unittest.main()
