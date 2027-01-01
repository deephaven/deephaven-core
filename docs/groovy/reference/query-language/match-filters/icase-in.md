---
title: icase in
---

The `icase in` [match filter](../../../how-to-guides/use-filters.md#match-filters) keeps rows whose column value equals at least one of the specified values, ignoring the capitalization of strings.

## Syntax

```syntax
columnName icase in valueList
```

- `columnName` - the column to filter on.
- `valueList` - the values to match. This supports:
  - A comma-separated list of values: `A icase in X, Y, Z`. The filter keeps rows where the value in column `A` equals `X`, `Y`, or `Z`, ignoring capitalization.
  - A Java array: `A icase in X`, where `X` is a [query-scope](../../../how-to-guides/query-scope.md) variable. The filter keeps rows where `A` equals at least one element of the array, ignoring capitalization.
  - A `java.util.Collection`: `A icase in X`, where `X` is a [query-scope](../../../how-to-guides/query-scope.md) variable. The filter keeps rows where `A` equals at least one element of the collection, ignoring capitalization.
  - Any other single value: `A icase in X`. The filter keeps rows where `A` equals `X`, ignoring capitalization.

Each value in a comma-separated list is a literal or a query-scope variable, not a column or an expression. [String](../types/strings.md) literals are enclosed in backticks.

`icase in` ignores capitalization only for `String` columns. For any other column type, it behaves like [`in`](./in.md).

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

The following example returns rows where `Color` is in a comma-separated list of values, ignoring capitalization:

```groovy test-set=1 order=result
result = source.where("Color icase in `Blue`, `Orange`")
```

The following example returns rows where `Color` is `blue` _or_ `Letter` is `a`, ignoring capitalization. [`Filter.from`](/core/javadoc/io/deephaven/api/filter/Filter.html#from(java.lang.String...)) turns each string into a filter, and [`Filter.or`](/core/javadoc/io/deephaven/api/filter/Filter.html#or(java.util.Collection)) keeps rows that match at least one of them:

```groovy test-set=1 order=result
import io.deephaven.api.filter.Filter

result = source.where(Filter.or(Filter.from("Color icase in `Blue`", "Letter icase in `a`")))
```

The following example returns rows where `Color` is in a Groovy list, ignoring capitalization. A Groovy list is a `java.util.Collection`:

```groovy test-set=1 order=result
myList = ["Pink", "purple", "BLUE"]

result = source.where("Color icase in myList")
```

## Related documentation

- [Built-in query language constants](../../../how-to-guides/built-in-constants.md)
- [Built-in query language functions](../../../how-to-guides/built-in-functions.md)
- [Built-in query language variables](../../../how-to-guides/built-in-variables.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#newtable)
- [Filter table data](../../../how-to-guides/use-filters.md)
- [Query scope](../../../how-to-guides/query-scope.md)
- [equals (`=`)](./equals.md)
- [not equals (`!=`)](./not-equals.md)
- [`in`](./in.md)
- [`not in`](./not-in.md)
- [`icase not in`](./icase-not-in.md)
- [Strings](../types/strings.md)
- [`intCol`](../../table-operations/create/intCol.md)
- [`newTable`](../../table-operations/create/newTable.md)
- [`stringCol`](../../table-operations/create/stringCol.md)
- [`where`](../../table-operations/filter/where.md)
- [`whereIn`](../../table-operations/filter/where-in.md)
- [`whereNotIn`](../../table-operations/filter/where-not-in.md)
- [`Filter` Javadoc](/core/javadoc/io/deephaven/api/filter/Filter.html)
