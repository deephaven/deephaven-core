---
title: Fill
---

`Fill` creates an [`UpdateByOperation`](./updateBy.md#parameters) that forward fills null values, for use in an [`updateBy`](./updateBy.md) table operation. The operation replaces each [null value](../../query-language/types/nulls.md) with the most recent non-null value from an earlier row. It never uses values from later rows. [`NaN`](../../query-language/types/NaNs.md) is not null, so a `NaN` value is carried forward like any other value. When [`updateBy`](./updateBy.md) is given key columns through its `byColumns` argument, the operation fills each group of rows that share the same key-column values separately. On a [ticking table](../../../conceptual/table-types.md), the filled values stay current as rows are added, modified, or removed.

## Syntax

```
Fill(pairs...)
```

## Parameters

<ParamTable>
<Param name="pairs" type="String...">

The column(s) to forward fill. Each string is either a column name, whose filled values replace that column, or a `NewCol = Col` expression that writes the filled values to a new column. If no columns are given, the operation fills every column except the key columns. Key columns are the columns passed to the `byColumns` argument of [`updateBy`](./updateBy.md).

</Param>
</ParamTable>

## Returns

An [`UpdateByOperation`](./updateBy.md#parameters) to be used in an [`updateBy`](./updateBy.md) table operation.

## Examples

### Forward fill all columns of a table

The following example passes no columns to `Fill`, so the [`UpdateByOperation`](./updateBy.md#parameters) fills every column in the `source` table. The example passes no key columns to [`updateBy`](./updateBy.md), so all rows form a single group. The first row's `X` and `Y` values have no earlier non-null value, so they stay null.

```groovy order=source,result
source = emptyTable(10).update(
    "Letter = (i % 2 == 0) ? `A` : `B`",
    "X = (i % 3 == 0) ? NULL_INT : i",
    "Y = (i % 3 == 1) ? i : NULL_INT"
)

result = source.updateBy(Fill())
```

### Forward fill all non-key columns

The following example uses the same `source` table as [Forward fill all columns of a table](#forward-fill-all-columns-of-a-table), but passes `Letter` as the key column. The operation fills every column except `Letter`, and fills each `Letter` group separately. For example, the null `X` value in the seventh row (`Letter` is `A`) is filled with `4` from the previous `A` row, not with `5` from the row directly above it.

```groovy order=source,result
source = emptyTable(10).update(
    "Letter = (i % 2 == 0) ? `A` : `B`",
    "X = (i % 3 == 0) ? NULL_INT : i",
    "Y = (i % 3 == 1) ? i : NULL_INT"
)

result = source.updateBy(Fill(), "Letter")
```

### Forward fill one column with multiple key columns

The following example adds a boolean `Truth` column to the `source` table and passes `Letter` and `Truth` as the key columns. Each unique combination of `Letter` and `Truth` values defines a group. This example forward fills only the `X` column, so the nulls in `Y` stay unchanged. For example, the null `X` value in the seventh row is filled with `2` from the third row, the previous row where `Letter` is `A` and `Truth` is `false`.

```groovy order=source,result
source = emptyTable(10).update(
    "Letter = (i % 2 == 0) ? `A` : `B`",
    "Truth = (i % 4 < 2)",
    "X = (i % 3 == 0) ? NULL_INT : i",
    "Y = (i % 3 == 1) ? i : NULL_INT"
)

result = source.updateBy(Fill("X"), "Letter", "Truth")
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to use `updateBy`](../../../how-to-guides/rolling-aggregations.md)
- [Forward fill with `updateBy`](../../../how-to-guides/rolling-aggregations.md#forward-fill)
- [Create an empty table](../../../how-to-guides/new-and-empty-table.md#emptytable)
- [How to handle null, infinity, and not-a-number values](../../../how-to-guides/null-inf-nan.md)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [`emptyTable`](../create/emptyTable.md)
- [NaNs](../../query-language/types/NaNs.md)
- [Nulls](../../query-language/types/nulls.md)
- [`update`](../select/update.md)
- [`updateBy`](./updateBy.md)
- [Javadoc](/core/javadoc/io/deephaven/api/updateby/UpdateByOperation.html#Fill(java.lang.String...))
