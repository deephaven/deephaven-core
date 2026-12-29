---
title: Special variables and constants
---

The query language provides special variables that give a [query string](../../../how-to-guides/query-string-overview.md) access to the position and key of each row. It also provides constants for special values, such as nulls and infinities.

## Special variables

- `i` is the row position, as a primitive `int`.
- `ii` is the row position, as a primitive `long`.
- `k` is the row key, as a primitive `long`. The engine uses [row keys](../../../conceptual/table-update-model.md#describing-table-updates) internally to identify rows.

Row positions start at 0.

> [!NOTE]
> An `int` holds values only up to 2^31-1 (2,147,483,647), while a `long` holds values up to 2^63-1. A formula that uses `i` throws an error in a table with more rows than an `int` can count. Use `ii` unless another function requires an `int`.

> [!WARNING]
> `k` does not correspond to a row position. Use it only in limited circumstances, such as debugging or advanced query operations.

### Values from other rows

`i` and `ii` are often combined with the [`_` and `[]`](../types/arrays.md) operators to retrieve values from earlier or later rows. `Column_` is the column array variable for `Column`, and `Column_[ii-1]` is the value of `Column` one row before the current row. A position before the first row or after the last row gives a [null](../types/nulls.md) value.

### Refreshing table restrictions

By default, the engine validates the use of these variables and of column array variables in formulas and filters on [refreshing tables](../../../conceptual/table-types.md). Unsafe usage throws an `IllegalArgumentException`:

```text
IllegalArgumentException: Formula '<formula>' uses i, ii, k, or column array variables,
and is not safe to refresh. Note that some usages, such as on an append-only table are safe.
To allow unsafe refreshing formulas, set the system property
AbstractFormulaColumn.allowUnsafeRefreshingFormulas=true.
```

The following table summarizes when each usage is safe:

| Usage                                                                                    | Safe on                                                                                                                                                                                                                                                                                       | Throws error on                                                    |
| ---------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------ |
| `i`, `ii`                                                                                | [static](../../../conceptual/table-types.md#static-tables), [append-only](../../../conceptual/table-types.md#specialization-1-append-only), flat [add-only](../../../conceptual/table-types.md#specialization-2-add-only), [blink](../../../conceptual/table-types.md#specialization-3-blink) | other refreshing tables, such as add-only tables that are not flat |
| `k`                                                                                      | [static](../../../conceptual/table-types.md#static-tables), [add-only](../../../conceptual/table-types.md#specialization-2-add-only) (including append-only), [blink](../../../conceptual/table-types.md#specialization-3-blink)                                                              | other refreshing tables                                            |
| Constant offset (`Column_[i]`, `Column_[ii-1]`)                                          | all tables                                                                                                                                                                                                                                                                                    | —                                                                  |
| Any other column array usage (`Column_[(i)-1]`, `sqrt(Column_[ii-1])`, `Column_.size()`) | [static](../../../conceptual/table-types.md#static-tables), [blink](../../../conceptual/table-types.md#specialization-3-blink)                                                                                                                                                                | other refreshing tables, including append-only                     |

- A static table does not change.
- An append-only table only adds rows at the end.
- An add-only table only adds rows, at any position. A flat add-only table is one whose row keys match its row positions (0, 1, 2, and so on). The engine treats it as append-only.
- A blink table keeps only the rows from the current update cycle.

> [!NOTE]
> The engine recognizes a constant offset only when the index is `i` or `ii` alone, or `i` or `ii` followed by `+` or `-` and an integer literal, such as `Column_[ii-1]`. Equivalent expressions in another form, such as `Column_[(i)-1]` or an offset stored in a variable, throw an error on refreshing tables other than blink tables.
>
> The same applies to a constant offset inside a function call, a cast, or a unary operator, such as `sqrt(Column_[ii-1])`. To use such a value, read it into its own column first, and then use that column in the function, cast, or operator.

> [!WARNING]
> Setting the system property `AbstractFormulaColumn.allowUnsafeRefreshingFormulas` to `true` turns the validation off. Results on refreshing tables can then be wrong after rows are added, removed, modified, or shifted.

For refreshing tables that need more complex positional access, see [Alternatives for refreshing tables](../../../how-to-guides/built-in-variables.md#alternatives-for-refreshing-tables).

### Examples

The following example uses [`update`](../../table-operations/select/update.md) to create one column from each special variable. The [`meta`](../../table-operations/metadata/meta.md) table shows that `I` is an `int` column, while `II` and `K` are `long` columns:

```groovy order=result,meta
result = emptyTable(10).update("I = i", "II = ii", "K = k")

meta = result.meta()
```

The following example uses `i` with the [`_` and `[]`](../types/arrays.md) operators to read values from the rows before and after the current row. Every index is a constant offset, so the same formulas also work on refreshing tables:

```groovy order=source,result
source = emptyTable(10).update("X = i")

result = source.update("A = X_[i-1]", "B = X_[i+1]", "C = X_[i+2]", "D = (X_[i-1] + X_[i+1]) / 2")
```

## Deephaven global constants

The [`io.deephaven.util.QueryConstants`](/core/javadoc/io/deephaven/util/QueryConstants.html) class defines the global constants. They are available in Groovy scripts and in query strings with no import. See [Query language built-in constants](../../../how-to-guides/built-in-constants.md).

- `MAX_BYTE`: The maximum value of type `byte`.
- `MAX_CHAR`: The maximum non-null value of type `char`.
- `MAX_DOUBLE`: The maximum value of type `double`, which is positive infinity.
- `MAX_FINITE_DOUBLE`: The maximum finite value of type `double`.
- `MAX_FINITE_FLOAT`: The maximum finite value of type `float`.
- `MAX_FLOAT`: The maximum value of type `float`, which is positive infinity.
- `MAX_INT`: The maximum value of type `int`.
- `MAX_LONG`: The maximum value of type `long`.
- `MAX_SHORT`: The maximum value of type `short`.
- `MIN_BYTE`: The minimum non-null value of type `byte`.
- `MIN_CHAR`: The minimum value of type `char`.
- `MIN_DOUBLE`: The minimum value of type `double`, which is negative infinity.
- `MIN_FINITE_DOUBLE`: The minimum finite non-null value of type `double`.
- `MIN_FINITE_FLOAT`: The minimum finite non-null value of type `float`.
- `MIN_FLOAT`: The minimum value of type `float`, which is negative infinity.
- `MIN_INT`: The minimum non-null value of type `int`.
- `MIN_LONG`: The minimum non-null value of type `long`.
- `MIN_POS_DOUBLE`: The minimum positive value of type `double`.
- `MIN_POS_FLOAT`: The minimum positive value of type `float`.
- `MIN_SHORT`: The minimum non-null value of type `short`.
- `NAN_DOUBLE`: The not-a-number (NaN) value of type `double`.
- `NAN_FLOAT`: The not-a-number (NaN) value of type `float`.
- `NEG_INFINITY_DOUBLE`: The negative infinity value of type `double`.
- `NEG_INFINITY_FLOAT`: The negative infinity value of type `float`.
- `NULL_BOOLEAN`: The null value of type `Boolean`.
- `NULL_BYTE`: The null value of type `byte`.
- `NULL_BYTE_BOXED`: The null value of type `byte`, as a `Byte` object.
- `NULL_CHAR`: The null value of type `char`.
- `NULL_CHAR_BOXED`: The null value of type `char`, as a `Character` object.
- `NULL_DOUBLE`: The null value of type `double`.
- `NULL_DOUBLE_BOXED`: The null value of type `double`, as a `Double` object.
- `NULL_FLOAT`: The null value of type `float`.
- `NULL_FLOAT_BOXED`: The null value of type `float`, as a `Float` object.
- `NULL_INT`: The null value of type `int`.
- `NULL_INT_BOXED`: The null value of type `int`, as an `Integer` object.
- `NULL_LONG`: The null value of type `long`.
- `NULL_LONG_BOXED`: The null value of type `long`, as a `Long` object.
- `NULL_SHORT`: The null value of type `short`.
- `NULL_SHORT_BOXED`: The null value of type `short`, as a `Short` object.
- `POS_INFINITY_DOUBLE`: The positive infinity value of type `double`.
- `POS_INFINITY_FLOAT`: The positive infinity value of type `float`.

## Related documentation

- [Deephaven's table types](../../../conceptual/table-types.md)
- [Table update model](../../../conceptual/table-update-model.md)
- [Built-in query language constants](../../../how-to-guides/built-in-constants.md)
- [Built-in query language functions](../../../how-to-guides/built-in-functions.md)
- [Built-in query language variables](../../../how-to-guides/built-in-variables.md)
- [Filters](../../../how-to-guides/filters.md)
- [Formulas](../../../how-to-guides/formulas.md)
- [Operators](../../../how-to-guides/operators.md)
- [Query strings](../../../how-to-guides/query-string-overview.md)
- [Arrays](../types/arrays.md)
- [Nulls](../types/nulls.md)
- [Auto-imported functions](../query-library/auto-imported/index.md)
- [Query language functions](../query-library/query-language-function-reference.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`meta`](../../table-operations/metadata/meta.md)
- [`update`](../../table-operations/select/update.md)
- [`QueryConstants` Javadoc](/core/javadoc/io/deephaven/util/QueryConstants.html)
