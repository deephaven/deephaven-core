---
title: not equals
---

The not equals (`!=`) [match filter](../../../how-to-guides/use-filters.md#match-filters) keeps rows whose column value does **not** equal the specified value.

## Syntax

```syntax
columnName != value
```

- `columnName` - the column to filter on.
- `value` - the value to compare with the column. This can be a literal, a [query-scope](../../../how-to-guides/query-scope.md) variable, another column, or an expression. [String](../types/strings.md) literals are enclosed in backticks, and string comparisons are case-sensitive.

A null column value does not equal any non-null value, so `!=` keeps those rows. To remove them, add the filter `columnName != null`. In a `float` or `double` column, every row passes `columnName != NaN`, because a [NaN](../types/NaNs.md) does not equal anything, including another NaN.

## Examples

The examples on this page filter the following table:

```python test-set=1 order=source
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
        int_col("Code", [12, 14, 11, NULL_INT, 16, 14, NULL_INT]),
    ]
)
```

The following example returns rows where `Color` is _not_ `blue`:

```python test-set=1 order=result
result = source.where(filters=["Color != `blue`"])
```

The following example returns rows where `Color` is _not_ `blue` and `Code` is _not_ 14. [`where`](../../table-operations/filter/where.md) keeps only rows that match every filter:

```python test-set=1 order=result
result = source.where(filters=["Color != `blue`", "Code != 14"])
```

The following example returns rows where `Color` is _not_ `blue` _or_ `Code` is _not_ 14. [`where_one_of`](../../table-operations/filter/where-one-of.md) keeps rows that match at least one of its filters:

```python test-set=1 order=result
result = source.where_one_of(filters=["Color != `blue`", "Code != 14"])
```

## Related documentation

- [Built-in query language constants](../../../how-to-guides/built-in-constants.md)
- [Built-in query language functions](../../../how-to-guides/built-in-functions.md)
- [Built-in query language variables](../../../how-to-guides/built-in-variables.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#new_table)
- [Filter table data](../../../how-to-guides/use-filters.md)
- [Null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [Query scope](../../../how-to-guides/query-scope.md)
- [equals (`=`)](./equals.md)
- [`in`](./in.md)
- [`not in`](./not-in.md)
- [`icase in`](./icase-in.md)
- [`icase not in`](./icase-not-in.md)
- [NaNs](../types/NaNs.md)
- [Nulls](../types/nulls.md)
- [Strings](../types/strings.md)
- [`int_col`](../../table-operations/create/intCol.md)
- [`new_table`](../../table-operations/create/newTable.md)
- [`string_col`](../../table-operations/create/stringCol.md)
- [`where_in`](../../table-operations/filter/where-in.md)
- [`where_not_in`](../../table-operations/filter/where-not-in.md)
- [`where_one_of`](../../table-operations/filter/where-one-of.md)
- [`where`](../../table-operations/filter/where.md)
- [`deephaven.constants` Pydoc](/core/pydoc/code/deephaven.constants.html)
