#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#
import unittest

import numpy as np
import numpy.typing as npt

from deephaven import dtypes, empty_table
from deephaven._udf import _parse_signature
from deephaven.pandas import to_pandas
from tests.testbase import BaseTestCase


class UdfPlatformTypeCodesTestCase(BaseTestCase):
    """UDF type codes must not depend on the platform. On Windows, a C long is 32 bits, so numpy's code for int64 is
    'q' rather than 'l'. np.longlong has code 'q' on every platform, so it stands in for Windows' int64 here."""

    def test_type_codes_by_kind_and_size(self):
        self.assertEqual(np.dtype(np.longlong).char, "q")
        for np_type, code in (
            (np.int8, "b"),
            (np.int16, "h"),
            (np.uint16, "H"),
            (np.int32, "i"),
            (np.int64, "l"),
            (np.longlong, "l"),
            (np.float32, "f"),
            (np.float64, "d"),
            (np.bool_, "?"),
        ):
            with self.subTest(np_type=np_type):
                self.assertEqual(dtypes._np_dtype_code(np.dtype(np_type)), code)
                self.assertEqual(dtypes._code_np_dtype(code), np.dtype(np_type))
        self.assertEqual(dtypes._code_np_dtype("l").itemsize, 8)
        self.assertEqual(dtypes._code_np_dtype("i").itemsize, 4)
        # Unsupported types keep numpy's own code, which differs by platform (uint32 is 'L' on Windows, 'I' on Linux)
        for np_type in (np.uint32, np.float16):
            with self.subTest(np_type=np_type):
                code = dtypes._np_dtype_code(np.dtype(np_type))
                self.assertEqual(code, np.dtype(np_type).char)
                self.assertNotIn(code, {"?", "b", "h", "H", "i", "l", "f", "d"})

    def test_encoded_signatures(self):
        def f_int(x: int) -> int:
            return x

        def f_longlong(x: np.longlong) -> np.longlong:
            return x

        def f_optional_longlong(x: np.longlong | None) -> np.longlong | None:
            return x

        def f_longlong_array(x: npt.NDArray[np.longlong]) -> npt.NDArray[np.longlong]:
            return x

        self.assertEqual(_parse_signature(f_int).encoded, "x:l->l")
        self.assertEqual(_parse_signature(f_longlong).encoded, "x:l->l")
        self.assertEqual(_parse_signature(f_optional_longlong).encoded, "x:lN->l")
        self.assertEqual(_parse_signature(f_longlong_array).encoded, "x:[l->[l")

    def test_longlong_scalar_args_and_return(self):
        def f(x: np.longlong) -> np.longlong:
            return x + 1

        t = empty_table(5).update(["X = (long) i", "Y = f(X)"])
        self.assertEqual(t.columns[1].data_type, dtypes.long)
        self.assertEqual(to_pandas(t)["Y"].tolist(), [1, 2, 3, 4, 5])

    def test_optional_longlong_nulls(self):
        def f(x: np.longlong | None) -> np.longlong | None:
            return None if x is None else x + 1

        t = empty_table(4).update(["X = i % 2 == 0 ? NULL_LONG : (long) i", "Y = f(X)"])
        self.assertEqual(t.columns[1].data_type, dtypes.long)
        self.assertEqual(t.where("isNull(Y)").size, 2)
        self.assertEqual(to_pandas(t.where("!isNull(Y)"))["Y"].tolist(), [2, 4])

    def test_longlong_array_arg(self):
        def f(x: npt.NDArray[np.longlong]) -> int:
            return int(x.sum()) if x.dtype.itemsize == 8 else -1

        t = empty_table(3).update(
            ["X = (long) i * 3000000000L", "Y = f(new long[] {X, X})"]
        )
        self.assertEqual(t.columns[1].data_type, dtypes.long)
        self.assertEqual(to_pandas(t)["Y"].tolist(), [0, 6000000000, 12000000000])

    def test_longlong_array_return(self):
        def f(x) -> npt.NDArray[np.longlong]:
            return np.array([x, x], dtype=np.longlong)

        t = empty_table(3).update(["X = (long) i", "Y = f(X)"])
        self.assertEqual(t.columns[1].data_type, dtypes.long_array)


if __name__ == "__main__":
    unittest.main()
