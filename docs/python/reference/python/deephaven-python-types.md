---
title: Data types in the Deephaven Python dtypes module
---

The [`deephaven.dtypes`](/core/pydoc/code/deephaven.dtypes.html) module defines [`DType`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.DType) values for the common data types that the Deephaven engine supports. Each [`DType`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.DType) represents a Java type. For any other Java class, [`from_jtype`](#from_jtype) creates a [`DType`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.DType).

Use a [`DType`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.DType) to:

- Set a column's type when creating a table. For a [static table](../../conceptual/table-types.md#static-tables), pass the [`DType`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.DType) to an [`InputColumn`](../table-operations/create/inputColumn.md) for [`new_table`](../table-operations/create/newTable.md). For a [live table](../../conceptual/table-types.md#table-type-summary), use it in the column definitions for [`input_table`](../table-operations/create/input-table.md), [`table_publisher`](../table-operations/create/TablePublisher.md), or [`DynamicTableWriter`](../table-operations/create/DynamicTableWriter.md). To set column types when reading a CSV file, pass a `dict` of column names and [`DType`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.DType)s as the `col_types` argument of [`read_csv`](../data-import-export/CSV/readCsv.md).
- Declare a parameter or return type in a [Python function's type hints](../../how-to-guides/python-functions.md#type-hints), such as `-> dht.Instant` or `-> dht.Instant | None`. Parameter hints support the primitive types, `bool_`, `string`, and `Instant`. Return hints support the same types, but a `char` return hint fails when every argument in the function call is a column name or a constant, as in `my_function(X)`. With a return hint such as `-> dht.BigDecimal`, the function runs, but its column has the [`PyObject`](../../how-to-guides/pyobjects.md) type.
- Create a Java object by calling the [`DType`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.DType) as a constructor. See [Call a `DType`](#call-a-dtype).
- Create a Java array with the [`array`](#array) function.

## Import `deephaven.dtypes`

Deephaven recommends importing this module as follows:

```python syntax
from deephaven import dtypes as dht
```

## Values

The `deephaven.dtypes` module defines the following [`DType`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.DType) values. Names in the same row are aliases for the same [`DType`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.DType).

| Name               | Aliases  | Java type                                                                |
| ------------------ | -------- | ------------------------------------------------------------------------ |
| `bool_`            |          | `java.lang.Boolean`                                                      |
| `byte`             | `int8`   | `byte`                                                                   |
| `short`            | `int16`  | `short`                                                                  |
| `char`             |          | `char`                                                                   |
| `int32`            |          | `int`                                                                    |
| `int64`            | `long`   | `long`                                                                   |
| `float32`          | `single` | `float`                                                                  |
| `float64`          | `double` | `double`                                                                 |
| `string`           |          | `java.lang.String`                                                       |
| `Character`        |          | `java.lang.Character`                                                    |
| `BigInteger`       |          | `java.math.BigInteger`                                                   |
| `BigDecimal`       |          | `java.math.BigDecimal`                                                   |
| `StringSet`        |          | `io.deephaven.stringset.StringSet`                                       |
| `Instant`          |          | `java.time.Instant`                                                      |
| `LocalDate`        |          | `java.time.LocalDate`                                                    |
| `LocalTime`        |          | `java.time.LocalTime`                                                    |
| `ZonedDateTime`    |          | `java.time.ZonedDateTime`                                                |
| `Duration`         |          | `java.time.Duration`                                                     |
| `Period`           |          | `java.time.Period`                                                       |
| `TimeZone`         |          | `java.time.ZoneId`                                                       |
| `BusinessCalendar` |          | `io.deephaven.time.calendar.BusinessCalendar`                            |
| `PyObject`         |          | [`org.jpy.PyObject`](../../how-to-guides/pyobjects.md) (a Python object) |
| `JObject`          |          | `java.lang.Object`                                                       |

The primitive [`DType`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.DType) values are `byte`, `short`, `char`, `int32`, `int64`, `float32`, and `float64`, plus their aliases. Each represents a [Java primitive type](../../how-to-guides/data-types.md#primitive-types). `bool_` represents the Java object type `java.lang.Boolean`, so it is not primitive.

The following [`DType`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.DType) values represent Java arrays:

| Name            | Aliases        | Java type                   |
| --------------- | -------------- | --------------------------- |
| `bool_array`    |                | `boolean[]`                 |
| `byte_array`    | `int8_array`   | `byte[]`                    |
| `short_array`   | `int16_array`  | `short[]`                   |
| `char_array`    |                | `char[]`                    |
| `int32_array`   |                | `int[]`                     |
| `int64_array`   | `long_array`   | `long[]`                    |
| `float32_array` | `single_array` | `float[]`                   |
| `float64_array` | `double_array` | `double[]`                  |
| `string_array`  |                | `java.lang.String[]`        |
| `boolean_array` |                | `java.lang.Boolean[]`       |
| `instant_array` |                | `java.time.Instant[]`       |
| `zdt_array`     |                | `java.time.ZonedDateTime[]` |

## Call a `DType`

Calling a [`DType`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.DType) calls a public constructor of the Java class it represents: `dht.BigDecimal("3.14159")` creates a `java.math.BigDecimal`. If the class has no public constructor that accepts the arguments, as with `Instant` or `TimeZone`, the call raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError). Calling a [primitive `DType`](#values), such as `int32`, also raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError).

## Functions

The `deephaven.dtypes` module defines the following functions.

### `array`

```python syntax
array(
    dtype: DType,
    seq: Sequence | np.ndarray | None,
    remap: Callable[[Any], Any] | None = None,
) -> jpy.JType | None
```

[`array`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.array) creates a Java array whose elements have the given [`DType`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.DType), from a Python sequence such as a list, tuple, NumPy array, or pandas Series. For example, `dht.array(dht.int32, [1, 2, 3])` creates a Java `int[]`, the type that `int32_array` represents.

- `remap` is an optional function that converts each value before [`array`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.array) stores it, such as a function that [`null_remap`](#null_remap) returns.
- [`array`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.array) does not check whether each value fits in the target type, so casting to a narrower type can lose precision or change values.
- For `dht.Instant`, the sequence can hold date-time strings, `datetime.datetime`, `pandas.Timestamp`, or `numpy.datetime64` values, or integers in nanoseconds since the epoch.
- For `dht.char`, a Python string becomes an array of its characters; any `remap` argument is then ignored.
- Returns `None` if `seq` is `None`.

### `from_jtype`

```python syntax
from_jtype(j_class: Any) -> DType | None
```

[`from_jtype`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.from_jtype) returns the [`DType`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.DType) for a Java class. Pass the class object, such as [`jpy.get_type("java.util.UUID").jclass`](../../how-to-guides/use-jpy.md#use-jpyget_type). If no [`DType`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.DType) exists for the class yet, [`from_jtype`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.from_jtype) creates one, and later calls for the same class return it. Returns `None` if the class is `None`.

### `from_np_dtype`

```python syntax
from_np_dtype(np_dtype: np.dtype | pd.api.extensions.ExtensionDtype) -> DType
```

[`from_np_dtype`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.from_np_dtype) returns the [`DType`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.DType) that matches a NumPy dtype or a pandas nullable dtype. Returns `PyObject` if no [`DType`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.DType) matches.

### `null_remap`

```python syntax
null_remap(dtype: DType) -> Callable[[Any], Any]
```

[`null_remap`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.null_remap) returns a function that converts Python `None` to the Deephaven [null value](../query-language/types/nulls.md) of `dtype` and returns any other value unchanged. Pass the function as the `remap` argument of [`array`](#array). [`InputColumn`](../table-operations/create/inputColumn.md) applies this remap automatically for primitive [`DType`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.DType)s, so `None` in its `input_data` becomes a null.

- `dtype` must be a [primitive `DType`](#values). Any other [`DType`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.DType), including `bool_`, raises a `TypeError`.
- A `bool_` array needs no remap. Pass `None` directly, and [`array`](#array) stores it as a Java `null`.

## Example usage

The following example creates five one-row tables. Each table has one column for each [`DType`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.DType) in its column-definition dictionary. The `one_row_table` function passes each [`DType`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.DType) to an [`InputColumn`](../table-operations/create/inputColumn.md), and [`new_table`](../table-operations/create/newTable.md) builds the table from those columns. Each column's type in the output is the Java type that its [`DType`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.DType) represents.

`t2` also [calls `dht.BigDecimal` as a constructor](#call-a-dtype) to create a `java.math.BigDecimal` value, and `t4` and `t5` use [`array`](#array) to create the Java arrays that fill the array columns. `t3_meta` uses [`meta_table`](../table-operations/metadata/meta_table.md) to show the column types of `t3`.

```python order=t1,t2,t3,t3_meta,t4,t5
from deephaven import new_table
from deephaven import dtypes as dht
from deephaven.time import dh_now, to_j_instant, to_j_period
from deephaven.column import InputColumn

col_defs_1 = {
    "Boolean": dht.bool_,
    "Byte": dht.byte,
    "Short": dht.short,
    "Int32": dht.int32,
    "Int64": dht.long,
}
col_defs_2 = {
    "Single": dht.single,
    "Double": dht.double,
    "String": dht.string,
    "BigDecimal": dht.BigDecimal,
}
col_defs_3 = {
    "Instant": dht.Instant,
    "Period": dht.Period,
    "PyObject": dht.PyObject,
    "JObject": dht.JObject,
}
col_defs_4 = {
    "ByteArray": dht.byte_array,
    "ShortArray": dht.short_array,
    "IntArray": dht.int32_array,
    "LongArray": dht.long_array,
}
col_defs_5 = {
    "SingleArray": dht.single_array,
    "DoubleArray": dht.double_array,
    "StringArray": dht.string_array,
    "InstantArray": dht.instant_array,
}


# Create a one-row table with one column for each entry in col_defs
def one_row_table(col_defs, *values):
    return new_table(
        [
            InputColumn(name, dtype, input_data=[value])
            for (name, dtype), value in zip(col_defs.items(), values)
        ]
    )


t1 = one_row_table(col_defs_1, True, 1, 2, 3, 4)

t2 = one_row_table(col_defs_2, 3.1, 2.9, "Hello World!", dht.BigDecimal("3.14159"))

t3 = one_row_table(col_defs_3, dh_now(), to_j_period("P1W"), 3, "a")

t3_meta = t3.meta_table

t4 = one_row_table(
    col_defs_4,
    dht.array(dht.byte, [1, 2, 3]),
    dht.array(dht.short, [1, 2, 3]),
    dht.array(dht.int32, [1, 2, 3]),
    dht.array(dht.long, [1, 2, 3]),
)

t5 = one_row_table(
    col_defs_5,
    dht.array(dht.single, [1.1, 2.2]),
    dht.array(dht.double, [1.1, 2.2]),
    dht.array(dht.string, ["a", "b"]),
    dht.array(
        dht.Instant,
        [
            to_j_instant("2021-01-01T00:00:00 ET"),
            to_j_instant("2022-01-01T00:00:00 ET"),
        ],
    ),
)
```

## Related documentation

- [Table types](../../conceptual/table-types.md)
- [Data types in Deephaven and Python](../../how-to-guides/data-types.md)
- [Create static tables](../../how-to-guides/new-and-empty-table.md)
- [Handle PyObjects in tables](../../how-to-guides/pyobjects.md)
- [Python functions in query strings](../../how-to-guides/python-functions.md)
- [Query language built-in constants](../../how-to-guides/built-in-constants.md)
- [Use jpy](../../how-to-guides/use-jpy.md)
- [Write data to an in-memory, real-time table](../../how-to-guides/table-publisher.md)
- [`DynamicTableWriter`](../table-operations/create/DynamicTableWriter.md)
- [`input_table`](../table-operations/create/input-table.md)
- [`InputColumn`](../table-operations/create/inputColumn.md)
- [`meta_table`](../table-operations/metadata/meta_table.md)
- [`new_table`](../table-operations/create/newTable.md)
- [`read_csv`](../data-import-export/CSV/readCsv.md)
- [`table_publisher`](../table-operations/create/TablePublisher.md)
- [Nulls](../query-language/types/nulls.md)
- [`dh_now`](../time/datetime/dh_now.md)
- [`to_j_instant`](../time/datetime/to_j_instant.md)
- [`to_j_period`](../time/datetime/to_j_period.md)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [`deephaven.dtypes` Pydoc](/core/pydoc/code/deephaven.dtypes.html)
