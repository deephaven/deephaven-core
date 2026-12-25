---
title: ungroup
---

`ungroup` is the opposite of the [`group_by`](./groupBy.md) method. It expands columns containing either Java [arrays](../../query-language/types/arrays.md) or Deephaven [vectors](../../../conceptual/arrays-vs-vectors.md) into one row per element.

> [!CAUTION]
> `ungroup` cannot expand a row whose expanded columns hold [arrays](../../query-language/types/arrays.md) of different lengths, and results in an error. To expand such columns, call `ungroup` once for each column. Each call produces its own result table. See [Ungroup arrays of different lengths](../../../how-to-guides/grouping-data.md#ungroup-arrays-of-different-lengths).

## Syntax

```python syntax
table.ungroup(cols: str | Sequence[str] | None = None) -> Table
```

## Parameters

<ParamTable>
<Param name="cols" type="str | Sequence[str] | None" optional>

The [array](../../query-language/types/arrays.md) or [vector](../../../conceptual/arrays-vs-vectors.md) column(s) to expand. Naming a column that is not an [array](../../query-language/types/arrays.md) or [vector](../../../conceptual/arrays-vs-vectors.md) column results in an error.

- `None` (default) or `[]` expands all [array](../../query-language/types/arrays.md) and [vector](../../../conceptual/arrays-vs-vectors.md) columns from the source table.
- `"X"` or `["X"]` expands column `X`.
- `["X", "Y"]` expands columns `X` and `Y`.

</Param>
</ParamTable>

## Returns

A new table with one row for each element position in the expanded [array](../../query-language/types/arrays.md) or [vector](../../../conceptual/arrays-vs-vectors.md) columns. The *n*th row created from a source row holds the *n*th element of every expanded column. `ungroup` repeats the values of each column it does not expand on every row created from the original row. A source row whose expanded [arrays](../../query-language/types/arrays.md) are all null or empty produces no rows.

When the source table is refreshing, the result updates as rows are added, removed, or modified.

## Examples

In this example, [`group_by`](./groupBy.md) groups the rows by `X`, the key column (sometimes called a grouping column or group-by column) named in `by`, and collects the values of each non-key column into a [vector](../../../conceptual/arrays-vs-vectors.md). `ungroup` reverses this operation and expands all [vector](../../../conceptual/arrays-vs-vectors.md) columns into separate rows. The result has the same rows as `source`, ordered by group rather than in their original order.

```python order=source,array_table,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "N", "O", "N", "P", "M", "O", "P", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

array_table = source.group_by(by=["X"])

result = array_table.ungroup()
```

In this example, [`group_by`](./groupBy.md) groups the values of each non-key column into a [vector](../../../conceptual/arrays-vs-vectors.md) for each value of `X`. `ungroup` expands only the `Y` [vector](../../../conceptual/arrays-vs-vectors.md), so each element of `Y` becomes a new row. `Number` remains a [vector](../../../conceptual/arrays-vs-vectors.md), repeated in each row created from its group.

```python order=source,array_table,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "N", "O", "N", "P", "M", "O", "P", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

array_table = source.group_by(by=["X"])

result = array_table.ungroup(cols=["Y"])
```

## Related documentation

- [Arrays vs vectors](../../../conceptual/arrays-vs-vectors.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to group and ungroup data](../../../how-to-guides/grouping-data.md)
- [How to perform single aggregations](../../../how-to-guides/dedicated-aggregations.md)
- [Arrays](../../query-language/types/arrays.md)
- [`group_by`](./groupBy.md)
- [`int_col`](../create/intCol.md)
- [`new_table`](../create/newTable.md)
- [`string_col`](../create/stringCol.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.ungroup)
