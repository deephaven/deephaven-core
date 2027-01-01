---
title: where_not_in
---

The `where_not_in` method returns a new table containing the rows of the source table whose values in the matched columns **do not** appear together in any single row of the filter table. The source table is the table that `where_not_in` is called on. The filter table is the table passed as `filter_table`. The result updates when the source table changes or when the set of values in the filter table changes.

## Syntax

```python syntax
table.where_not_in(filter_table: Table, cols: str | Sequence[str]) -> Table
```

## Parameters

<ParamTable>
<Param name="filter_table" type="Table">

The filter table, which contains the set of values to filter on.

</Param>
<Param name="cols" type="str | Sequence[str]">

The columns to match between the two tables, as a single [string](../../query-language/types/strings.md) or a sequence of strings.

- `"X"` matches on the same column name.
- `"X = Y"` matches columns with different names. `X` is the source table column, and `Y` is the filter table column.

With a single matched column, `where_not_in` matches values the same way as the [`not in`](../../query-language/match-filters/not-in.md) match filter, except for `BigDecimal` values. `where_not_in` matches two `BigDecimal` values only if they have the same scale, so `5.0` does not match `5.00`.

When `cols` names more than one column, `where_not_in` excludes a source row only if its values for all of the matched columns appear together in a single row of the filter table.

Each pair of matched columns must have the same data type. An [`Instant`](../../query-language/types/date-time.md#instant) column can also match a `long` column that holds nanoseconds since the epoch.

</Param>
</ParamTable>

## Returns

A new table containing the rows of the source table whose values in the matched columns **do not** appear together in any single row of the filter table.

## When to use `where_not_in`

Use `where_not_in` when the values to exclude come from another table, especially one that can change. Use the [`not in`](../../query-language/match-filters/not-in.md) match filter when the values to exclude are a fixed list written in a [`where`](./where.md) filter string.

A changing filter table has a cost, so `where_not_in` works best when the filter table changes infrequently. Each time the set of values in the filter table changes, `where_not_in` re-evaluates the source rows whose result can change:

- When values are added, it re-evaluates the source rows that are in the result.
- When values are removed, it re-evaluates the source rows that are not in the result.
- When values are added and removed in the same update, it re-evaluates every source row.

A [data index](../../../how-to-guides/data-indexes.md) on the source table's match columns can speed up this re-evaluation when each key value appears in many source rows.

If the filter table is a [blink table](../../../conceptual/table-types.md#specialization-3-blink), values never leave the set, so `where_not_in` excludes every value the filter table has held.

## Examples

The following example keeps only the rows of `source` whose `Color` value does not appear in the `Colors` column of `filter_table`.

```python order=source,filter_table,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven.constants import NULL_INT

source = new_table(
    [
        string_col("Letter", ["A", "C", "F", "B", "E", "D", "A"]),
        int_col("Number", [NULL_INT, 2, 1, NULL_INT, 4, 5, 3]),
        string_col(
            "Color", ["red", "blue", "orange", "purple", "yellow", "pink", "blue"]
        ),
        int_col("Code", [12, 13, 11, 10, 16, 14, NULL_INT]),
    ]
)

filter_table = new_table([string_col("Colors", ["blue", "red", "purple", "white"])])

result = source.where_not_in(filter_table=filter_table, cols=["Color = Colors"])
```

The following example matches on two columns. `where_not_in` excludes a row of `source` only if its `Color` and `Code` values appear together in a single row of `filter_table`. Only the `red`/`12` row matches a filter row on both columns, so the result contains every other source row. The result keeps the `purple` row, whose `Code` is `10`, because `purple` and `10` appear in different rows of `filter_table`.

```python order=source,filter_table,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven.constants import NULL_INT

source = new_table(
    [
        string_col("Letter", ["A", "C", "F", "B", "E", "D", "A"]),
        int_col("Number", [NULL_INT, 2, 1, NULL_INT, 4, 5, 3]),
        string_col(
            "Color", ["red", "blue", "orange", "purple", "yellow", "pink", "blue"]
        ),
        int_col("Code", [12, 13, 11, 10, 16, 14, NULL_INT]),
    ]
)

filter_table = new_table(
    [
        string_col("Colors", ["blue", "red", "purple", "white"]),
        int_col("Codes", [10, 12, 14, 16]),
    ]
)

result = source.where_not_in(
    filter_table=filter_table, cols=["Color = Colors", "Code = Codes"]
)
```

The following example filters a [ticking](../../../conceptual/table-update-model.md) source table, created with [`time_table`](../create/timeTable.md), against a static filter table. The source cycles its `Color` value through `red`, `blue`, and `green` by using the [`ii`](../../query-language/variables/special-variables.md) row index. As new rows tick into `source`, `result` drops the rows whose `Color` is `red` or `blue` and keeps the `green` rows.

```python ticking-table order=null
from deephaven import new_table, time_table
from deephaven.column import string_col

source = time_table("PT1s").update(
    ["Color = ii % 3 == 0 ? `red` : ii % 3 == 1 ? `blue` : `green`"]
)
filter_table = new_table([string_col("Colors", ["red", "blue"])])

result = source.where_not_in(filter_table=filter_table, cols=["Color = Colors"])
```

## Related documentation

- [Incremental update model](../../../conceptual/table-update-model.md)
- [Table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [Data indexes](../../../how-to-guides/data-indexes.md)
- [Filter table data](../../../how-to-guides/use-filters.md)
- [Date-time types](../../query-language/types/date-time.md)
- [`int_col`](../create/intCol.md)
- [`new_table`](../create/newTable.md)
- [`not in`](../../query-language/match-filters/not-in.md)
- [Nulls](../../query-language/types/nulls.md)
- [Special variables and constants](../../query-language/variables/special-variables.md)
- [`string_col`](../create/stringCol.md)
- [Strings](../../query-language/types/strings.md)
- [`time_table`](../create/timeTable.md)
- [`update`](../select/update.md)
- [`where`](./where.md)
- [`where_in`](./where-in.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.where_not_in)
