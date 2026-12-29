---
title: not in
---

The `not in` [match filter](../../../how-to-guides/use-filters.md#match-filters) keeps rows whose column value does **not** equal any of the specified values.

## Syntax

```syntax
columnName not in valueList
```

- `columnName` - the column to filter on.
- `valueList` - the values to exclude. This supports:
  - A comma-separated list of values: `A not in X, Y, Z`. The filter keeps rows where the value in column `A` does not equal `X`, `Y`, or `Z`.
  - A Java array: `A not in X`, where `X` is a [query-scope](../../../how-to-guides/query-scope.md) variable. The filter keeps rows where `A` does not equal any element of the array.
  - A `java.util.Collection`: `A not in X`, where `X` is a [query-scope](../../../how-to-guides/query-scope.md) variable. The filter keeps rows where `A` does not equal any element of the collection.
  - Any other single value: `A not in X`. The filter keeps rows where `A` does not equal `X`.

Each value in a comma-separated list is a literal or a query-scope variable, not a column or an expression. [String](../types/strings.md) literals are enclosed in backticks.

String comparisons are case-sensitive. To ignore capitalization, use [`icase not in`](./icase-not-in.md). Rows with [null](../types/nulls.md) in the column pass the filter unless the value list contains `null`. Unlike [`!=`](./not-equals.md), `not in` can exclude [NaN](../types/NaNs.md) values, as in `A not in NaN`.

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

The following example returns rows where `Color` is _not_ in a comma-separated list of values:

```groovy test-set=1 order=result
result = source.where("Color not in `blue`, `orange`")
```

The following example returns rows where `Number` is _not_ in a Java array. `as int[]` makes the Groovy list a Java array:

```groovy test-set=1 order=result
array = [2, 4, 6] as int[]

result = source.where("Number not in array")
```

The following example returns rows where `Number` is _not_ in one array _or_ `Code` is in another. [`Filter.from`](/core/javadoc/io/deephaven/api/filter/Filter.html#from(java.lang.String...)) turns each string into a filter, and [`Filter.or`](/core/javadoc/io/deephaven/api/filter/Filter.html#or(java.util.Collection)) keeps rows that match at least one of them:

```groovy test-set=1 order=result
import io.deephaven.api.filter.Filter

numberArray = [2, 4, 6] as int[]
codeArray = [10, 12, 14] as int[]

result = source.where(Filter.or(Filter.from("Number not in numberArray", "Code in codeArray")))
```

The following example returns rows where `Color` is _not_ in a Groovy list. A Groovy list is a `java.util.Collection`:

```groovy test-set=1 order=result
myList = ["pink", "purple", "blue"]

result = source.where("Color not in myList")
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
- [not equals (`!=`)](./not-equals.md)
- [`in`](./in.md)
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
