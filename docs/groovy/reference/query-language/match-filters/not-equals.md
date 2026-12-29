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

```groovy test-set=1 order=source
source = newTable(
    stringCol("Letter", "A", "C", "F", "B", "E", "D", "A"),
    intCol("Number", NULL_INT, 2, 1, NULL_INT, 4, 5, 3),
    stringCol("Color", "red", "blue", "orange", "purple", "yellow", "pink", "blue"),
    intCol("Code", 12, 14, 11, NULL_INT, 16, 14, NULL_INT),
)
```

The following example returns rows where `Color` is _not_ `blue`:

```groovy test-set=1 order=result
result = source.where("Color != `blue`")
```

The following example returns rows where `Color` is _not_ `blue` and `Code` is _not_ 14. [`where`](../../table-operations/filter/where.md) keeps only rows that match every filter:

```groovy test-set=1 order=result
result = source.where("Color != `blue`", "Code != 14")
```

The following example returns rows where `Color` is _not_ `blue` _or_ `Code` is _not_ 14. [`Filter.from`](/core/javadoc/io/deephaven/api/filter/Filter.html#from(java.lang.String...)) turns each string into a filter, and [`Filter.or`](/core/javadoc/io/deephaven/api/filter/Filter.html#or(java.util.Collection)) keeps rows that match at least one of them:

```groovy test-set=1 order=result
import io.deephaven.api.filter.Filter

result = source.where(Filter.or(Filter.from("Color != `blue`", "Code != 14")))
```

## Related documentation

- [Built-in query language constants](../../../how-to-guides/built-in-constants.md)
- [Built-in query language functions](../../../how-to-guides/built-in-functions.md)
- [Built-in query language variables](../../../how-to-guides/built-in-variables.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#newtable)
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
- [`intCol`](../../table-operations/create/intCol.md)
- [`newTable`](../../table-operations/create/newTable.md)
- [`stringCol`](../../table-operations/create/stringCol.md)
- [`where`](../../table-operations/filter/where.md)
- [`whereIn`](../../table-operations/filter/where-in.md)
- [`whereNotIn`](../../table-operations/filter/where-not-in.md)
- [`Filter` Javadoc](/core/javadoc/io/deephaven/api/filter/Filter.html)
