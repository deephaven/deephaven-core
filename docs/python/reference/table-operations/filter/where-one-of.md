---
title: where_one_of
---

The `where_one_of` method returns a new table containing only the rows from the source table that match at least one of the given filters. The result is the same as combining the filters with [`or_`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.or_) and passing the result to [`where`](./where.md), or as joining them with `||` in one query string (see [disjunctive filters](../../../how-to-guides/filters.md#disjunctive)). [`where`](./where.md), by contrast, keeps only the rows that match every filter.

## Syntax

```python syntax
table.where_one_of(filters: str | Filter | Sequence[str] | Sequence[Filter] | None = None) -> Table
```

## Parameters

<ParamTable>
<Param name="filters" type="str | Filter | Sequence[str] | Sequence[Filter] | None" optional>

The filters to apply, as [query-string filter expressions](../../../how-to-guides/filters.md) or [`Filter`](/core/pydoc/code/deephaven.filters.html) objects. If `filters` is `None` or empty, the method raises an error, so pass at least one filter.

</Param>
</ParamTable>

## Returns

A new table containing the rows that match at least one filter. If the source table is refreshing, the result updates as rows are added, modified, or removed.

## Examples

The following example keeps only the rows where `Letter` is `A` or `Color` is `blue`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col

source = new_table(
    [
        string_col("Letter", ["A", "C", "F", "B", "E", "D", "A"]),
        string_col(
            "Color", ["red", "blue", "orange", "purple", "yellow", "pink", "blue"]
        ),
    ]
)

result = source.where_one_of(filters=["Letter = `A`", "Color = `blue`"])
```

The result has three rows. `A`/`red` matches only the first filter, `C`/`blue` matches only the second, and `A`/`blue` matches both.

## Related documentation

- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [Filter table data](../../../how-to-guides/use-filters.md)
- [Filters](../../../how-to-guides/filters.md)
- [`new_table`](../create/newTable.md)
- [`string_col`](../create/stringCol.md)
- [`equals`](../../query-language/match-filters/equals.md)
- [`where`](./where.md)
- [`where_in`](./where-in.md)
- [`where_not_in`](./where-not-in.md)
- [`Filter` Pydoc](/core/pydoc/code/deephaven.filters.html)
- [`or_` Pydoc](/core/pydoc/code/deephaven.filters.html#deephaven.filters.or_)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.where_one_of)
