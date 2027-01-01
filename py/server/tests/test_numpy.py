#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#

import unittest
from dataclasses import dataclass

import numpy as np

from deephaven import DHError, dtypes, new_table
from deephaven.calendar import add_calendar, calendar, remove_calendar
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
from deephaven.constants import MAX_LONG, NULL_LONG
from deephaven.jcompat import j_array_list
from deephaven.numpy import to_np_busdaycalendar, to_numpy, to_table
from tests.testbase import BaseTestCase, java_resource_path


@dataclass
class CustomClass:
    f1: int
    f2: str


class NumpyTestCase(BaseTestCase):
    def setUp(self):
        super().setUp()
        j_array_list1 = j_array_list([1, -1])
        j_array_list2 = j_array_list([2, -2])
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
            string_col(name="String", data=["foo", "bar"]),
            datetime_col(name="Datetime", data=[1, -1]),
            pyobj_col(name="PyObj", data=[CustomClass(1, "1"), CustomClass(-1, "-1")]),
            pyobj_col(name="PyObj1", data=[[1, 2, 3], CustomClass(-1, "-1")]),
            pyobj_col(name="PyObj2", data=[False, "False"]),
            jobj_col(name="JObj", data=[j_array_list1, j_array_list2]),
        ]
        self.test_table = new_table(cols=input_cols)

        self.np_array_dict = {
            "Boolean": np.array([True, False]),
            "Byte": np.array([1, -1], dtype=np.int8),
            "Char": np.array("-1", dtype=np.int16),
            "Short": np.array([1, -1], dtype=np.int16),
            "Int": np.array([1, -1], dtype=np.int32),
            "Long": np.array([1, NULL_LONG], dtype=np.int64),
            "NPLong": np.array([1, -1], dtype=np.int8),
            "Float": np.array([1.01, -1.01], dtype=np.float32),
            "Double": np.array([1.01, -1.01]),
            "String": np.array(["foo", "bar"], dtype=np.str_),
            "Datetime": np.array([1, -1], dtype=np.dtype("datetime64[ns]")),
            "PyObj": np.array([CustomClass(1, "1"), CustomClass(-1, "-1")]),
            "PyObj1": np.array([[1, 2, 3], CustomClass(-1, "-1")], dtype=np.object_),
            "PyObj2": np.array([False, "False"], dtype=np.object_),
            "JObj": np.array([j_array_list1, j_array_list2]),
        }

    def tearDown(self) -> None:
        self.test_table = None
        super().tearDown()

    def test_to_numpy(self):
        for col_name in self.test_table.definition:
            with self.subTest(f"test single column to numpy- {col_name}"):
                np_array = to_numpy(self.test_table, [col_name])
                self.assertEqual((2, 1), np_array.shape)
                np.array_equal(np_array, self.np_array_dict[col_name])

        try:
            to_numpy(self.test_table, self.test_table.column_names)
        except DHError as e:
            self.assertIn("same data type", e.root_cause)

        with self.subTest("test multi-columns to numpy"):
            input_cols = [
                float_col(name="Float", data=[1.01, -1.01]),
                float_col(name="Float1", data=[11.011, -11.011]),
                float_col(name="Float2", data=[111.0111, -111.0111]),
                float_col(name="Float3", data=[1111.01111, -1111.01111]),
                float_col(name="Float4", data=[11111.011111, -11111.011111]),
            ]
            tmp_table = new_table(cols=input_cols)
            np_array = to_numpy(tmp_table, tmp_table.column_names)
            self.assertEqual((2, 5), np_array.shape)

    def test_to_numpy_bool_str_null_raises(self) -> None:
        t = new_table(
            [bool_col("B", [True, None, False]), string_col("S", ["a", None, "None"])]
        )
        # NumPy bool and str arrays have no null. A null must not read as True or 'None'.
        for col, type_name in [("B", "Boolean"), ("S", "String")]:
            with self.subTest(col=col):
                with self.assertRaises(DHError) as cm:
                    to_numpy(t, [col])
                self.assertIn(f"the {type_name} data has a null", str(cm.exception))
                self.assertIn(f"column {col}", str(cm.exception))

        # With several columns, the error names the column that holds the null.
        two = new_table([string_col("A", ["ok"]), string_col("S2", [None])])
        with self.assertRaises(DHError) as cm:
            to_numpy(two, ["A", "S2"])
        self.assertIn("column S2", str(cm.exception))

        no_nulls = t.where("!isNull(B)")
        self.assertEqual([[True], [False]], to_numpy(no_nulls, ["B"]).tolist())
        self.assertEqual([["a"], ["None"]], to_numpy(no_nulls, ["S"]).tolist())

    def test_to_numpy_remap(self):
        for col_name in self.test_table.definition:
            with self.subTest(f"test single column to numpy - {col_name}"):
                np_array = to_numpy(self.test_table, [col_name])
                self.assertEqual((2, 1), np_array.shape)

        try:
            to_numpy(self.test_table, self.test_table.column_names)
        except DHError as e:
            self.assertIn("same data type", e.root_cause)

        with self.subTest("test multi-columns to numpy"):
            input_cols = [
                long_col(name="Long", data=[101, -101]),
                long_col(name="Long1", data=[11011, -11011]),
                long_col(name="Long2", data=[NULL_LONG, -1110111]),
                long_col(name="Long3", data=[111101111, -111101111]),
                long_col(name="Long4", data=[11111011111, MAX_LONG]),
            ]
            tmp_table = new_table(cols=input_cols)
            tmp_table = tmp_table.update(
                formulas=[
                    "Long2 = isNull(Long2) ? Double.NaN : Long2",
                    "Long4 = (double)Long4",
                ]
            )
            np_array = to_numpy(tmp_table, ["Long2", "Long4"])
            self.assertEqual((2, 2), np_array.shape)
            self.assertEqual(np_array.dtype, float)
            tmp_table2 = to_table(np_array, ["Long2", "Long4"])
            self.assert_table_equals(tmp_table2, tmp_table.select(["Long2", "Long4"]))

    def test_to_table(self):
        for col in self.test_table.columns:
            with self.subTest(f"test single column to numpy- {col.name}"):
                np_array = to_numpy(self.test_table, [col.name])
                test_table = to_table(np_array, [col.name])
                self.assertEqual(test_table.size, self.test_table.size)
                if col.data_type == dtypes.JObject:
                    # to_table treats any non-primitive/string data as Python object
                    self.assertEqual(test_table.columns[0].data_type, dtypes.PyObject)
                else:
                    self.assertEqual(test_table.columns[0].data_type, col.data_type)

        with self.subTest("test multi-columns to numpy"):
            input_cols = [
                float_col(name="Float", data=[1.01, -1.01]),
                float_col(name="Float1", data=[11.011, -11.011]),
                float_col(name="Float2", data=[111.0111, -111.0111]),
                float_col(name="Float3", data=[1111.01111, -1111.01111]),
                float_col(name="Float4", data=[11111.011111, -11111.011111]),
            ]
            tmp_table = new_table(cols=input_cols)
            np_array = to_numpy(tmp_table, tmp_table.column_names)
            tmp_table2 = to_table(np_array, tmp_table.column_names)
            self.assert_table_equals(tmp_table2, tmp_table)

            with self.assertRaises(DHError) as cm:
                tmp_table3 = to_table(np_array[:, [0, 1, 3]], tmp_table.column_names)
            self.assertIn("doesn't match", cm.exception.root_cause)

        for empty_cols in ([], None):
            with self.subTest(f"test empty column names - {empty_cols!r}"):
                with self.assertRaises(DHError) as cm:
                    to_table(np_array, empty_cols)
                self.assertIn("non-empty sequence", cm.exception.root_cause)

    def test_to_np_busdaycalendar(self):
        with self.assertRaises(DHError) as cm:
            to_np_busdaycalendar("test")

        add_calendar(java_resource_path("/NUMPY_TEST.calendar"))
        jcal = calendar("NUMPY_TEST")

        # Include partial days

        npcal = to_np_busdaycalendar(jcal, include_partial=True)

        # Check weekdays vs weekends for a normal week
        days = [
            "2023-11-06",
            "2023-11-07",
            "2023-11-08",
            "2023-11-09",
            "2023-11-10",
            "2023-11-11",
            "2023-11-12",
        ]
        target = np.array([1, 1, 0, 1, 1, 0, 0])
        actual = np.is_busday([np.datetime64(d, "D") for d in days], busdaycal=npcal)
        self.assertTrue(np.array_equal(actual, target))

        # Check holidays
        days = ["2015-01-01", "2015-04-06", "2015-05-25"]
        target = np.array([0, 0, 0])
        actual = np.is_busday([np.datetime64(d, "D") for d in days], busdaycal=npcal)
        self.assertTrue(np.array_equal(actual, target))

        # Exclude partial days

        npcal = to_np_busdaycalendar(jcal, include_partial=False)

        # Check weekdays vs weekends for a normal week
        days = [
            "2023-11-06",
            "2023-11-07",
            "2023-11-08",
            "2023-11-09",
            "2023-11-10",
            "2023-11-11",
            "2023-11-12",
        ]
        target = np.array([1, 1, 0, 1, 1, 0, 0])
        actual = np.is_busday([np.datetime64(d, "D") for d in days], busdaycal=npcal)
        self.assertTrue(np.array_equal(actual, target))

        # Check holidays
        days = ["2015-01-01", "2015-04-06", "2015-05-25"]
        target = np.array([0, 0, 1])
        actual = np.is_busday([np.datetime64(d, "D") for d in days], busdaycal=npcal)
        self.assertTrue(np.array_equal(actual, target))

        remove_calendar("NUMPY_TEST")

    def test_to_np_busdaycalendar_empty(self):
        with self.assertRaises(DHError) as cm:
            to_np_busdaycalendar("test")

        add_calendar(java_resource_path("/EMPTY.calendar"))
        jcal = calendar("EMPTY")

        # Include partial days

        with self.assertRaises(DHError) as cm:
            npcal = to_np_busdaycalendar(jcal, include_partial=True)

        self.assertTrue(
            "Cannot construct a numpy.busdaycal with a weekmask of all zeros"
            in cm.exception.root_cause
        )

        remove_calendar("EMPTY")


if __name__ == "__main__":
    unittest.main()
