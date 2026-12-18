---
title: select_distinct
---

The `select_distinct` method creates a new table that contains one row for each unique combination of values in a set of key columns.

If the source table is [refreshing](../../../conceptual/table-types.md), the result updates with it: a new combination adds a row, and a combination's row is removed when the last source row with that combination is removed. If the source is a [blink](../../../conceptual/table-types.md#specialization-3-blink) table, rows that leave the source do not remove combinations, so the result holds every combination from the rows the source holds when `select_distinct` is called and from every later update.

## When to use

Use `select_distinct` to list the unique combinations of key values. To also count the rows that have each combination, use [`count_by`](../group-and-aggregate/countBy.md) instead.

## Syntax

```python syntax
select_distinct(formulas: str | Sequence[str] | None = None) -> Table
```

## Parameters

<ParamTable>
<Param name="formulas" type="str | Sequence[str] | None" optional>

The key columns. Each entry is a column name, such as `"A"`, or a [formula](../../../how-to-guides/formulas.md) that computes a new column, such as `"Length = A.length()"`. If omitted, the method uses all columns.

</Param>
</ParamTable>

## Returns

A new table that contains only the key columns, with one row for each distinct combination of their values.

## Examples

The following example returns the distinct values of column `A`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("A", ["apple", "apple", "orange", "orange", "plum", "grape"]),
        int_col("B", [1, 1, 2, 2, 3, 3]),
    ]
)

result = source.select_distinct(formulas=["A"])
```

The following example returns the distinct combinations of values in columns `A` and `B`. Because `source` has no other columns, calling `select_distinct` with no arguments returns the same result.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("A", ["apple", "apple", "orange", "orange", "plum", "grape"]),
        int_col("B", [1, 2, 2, 2, 3, 3]),
    ]
)

result = source.select_distinct(formulas=["A", "B"])
```

`apple` appears with two different values of `B`, so the result has a row for each pair.

The following example uses a [formula](../../../how-to-guides/formulas.md) to compute the length of each string in column `A`, and then returns the distinct lengths. `"apple"` and `"grape"` both have five characters, so the result has three rows.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("A", ["apple", "apple", "orange", "orange", "plum", "grape"]),
        int_col("B", [1, 1, 2, 2, 3, 3]),
    ]
)

result = source.select_distinct(formulas=["Length = A.length()"])
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Table types](../../../conceptual/table-types.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#new_table)
- [Formulas](../../../how-to-guides/formulas.md)
- [`count_by`](../group-and-aggregate/countBy.md)
- [`int_col`](../create/intCol.md)
- [`new_table`](../create/newTable.md)
- [`string_col`](../create/stringCol.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.select_distinct)
