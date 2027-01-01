---
title: wouldMatch
---

The `wouldMatch` method evaluates each row of a table against one or more [filters](../../../how-to-guides/filters.md) and returns a new table with one additional Boolean column per filter, indicating whether each row would match that filter. It is similar to [`where`](./where.md), except that instead of keeping only the rows that match, it keeps every row and records the result of each filter in a new column.

## Syntax

```groovy syntax
table.wouldMatch(expressions...)
table.wouldMatch(matchers...)
```

## Parameters

<ParamTable>
<Param name="expressions" type="String...">

One or more strings, each of which assigns the result of a [filter](../../../how-to-guides/filters.md) to a new column, in the form `NewColumnName = filter`. For example:

- `NewColumnName = ExistingColumnName == 3`
- `XMoreThan5 = X > 5`

The filter is the same kind of string that [`where`](./where.md) accepts, except that it cannot use the [virtual row variables](../../../how-to-guides/built-in-variables.md) `i`, `ii`, and `k` or [column arrays](../../../how-to-guides/work-with-arrays.md#using-the-underscore-operator) such as `Number_`. For such filters, `wouldMatch` throws an exception.

If a result column name already exists in the source table, the method throws an exception.

</Param>
<Param name="matchers" type="WouldMatchPair...">

One or more [`WouldMatchPair`](/core/javadoc/io/deephaven/engine/table/WouldMatchPair.html) objects. Each one pairs the name of the result column with either a [`Filter`](/core/javadoc/io/deephaven/api/filter/Filter.html) or a filter string. The filter restrictions and the column-name rule for `expressions` apply to `matchers` too.

</Param>
</ParamTable>

## Returns

A new table that contains all columns of the source table plus one Boolean column for each expression or matcher. Each column's value indicates whether that row matches the corresponding [filter](../../../how-to-guides/filters.md). On a refreshing table, the result columns update as rows are added, removed, or modified.

## When to use `wouldMatch`

Use `wouldMatch` instead of [`where`](./where.md) when later operations need the [filter](../../../how-to-guides/filters.md) results as data, for example to count the matches for each filter or to compare filters row by row. Compared with an [`update`](../select/update.md) formula that computes the same Boolean, `wouldMatch` stores only the set of matching rows for each filter and accepts [`Filter`](/core/javadoc/io/deephaven/api/filter/Filter.html) objects.

Choose the argument type by how each filter is written:

- Pass strings when each filter fits in a single filter string.
- Pass [`WouldMatchPair`](/core/javadoc/io/deephaven/engine/table/WouldMatchPair.html) objects when a filter is a [`Filter`](/core/javadoc/io/deephaven/api/filter/Filter.html) object built in code, such as one combined with [`Filter.or`](/core/javadoc/io/deephaven/api/filter/Filter.html#or(java.util.Collection)).

One call takes either strings or [`WouldMatchPair`](/core/javadoc/io/deephaven/engine/table/WouldMatchPair.html) objects, not a mix. To use a string filter in the same call as a [`Filter`](/core/javadoc/io/deephaven/api/filter/Filter.html) object, wrap the string in a [`WouldMatchPair`](/core/javadoc/io/deephaven/engine/table/WouldMatchPair.html) too.

## Examples

The following example adds a `Matches` column that is `true` for rows where `Number` is even.

```groovy order=source,result
source = newTable(
    stringCol("Letter", "A", "B", "C", "D", "E", "A", "B", "C", "D", "E"),
    intCol("Number", 1, 2, 3, 4, 5, 6, 7, 8, 9, 10)
)

result = source.wouldMatch("Matches = (Number % 2) == 0")
```

The following example passes two expressions, so the result has two new Boolean columns: `IsEven` and `IsB`. `IsB` compares `Letter` with the string `B`. Inside a [query string](../../../how-to-guides/query-string-overview.md), [string literals](../../../how-to-guides/string-char-literals.md) go in backticks.

```groovy order=source,result
source = newTable(
    stringCol("Letter", "A", "B", "C", "D", "E", "A", "B", "C", "D", "E"),
    intCol("Number", 1, 2, 3, 4, 5, 6, 7, 8, 9, 10)
)

result = source.wouldMatch("IsEven = (Number % 2) == 0", "IsB = Letter == `B`")
```

The following example uses the [`WouldMatchPair`](/core/javadoc/io/deephaven/engine/table/WouldMatchPair.html) overload because one of its filters is a [`Filter`](/core/javadoc/io/deephaven/api/filter/Filter.html) object. The first pair wraps a filter string. The second pair uses [`Filter.from`](/core/javadoc/io/deephaven/api/filter/Filter.html#from(java.lang.String...)) to parse two filter strings and [`Filter.or`](/core/javadoc/io/deephaven/api/filter/Filter.html#or(java.util.Collection)) to combine them, so `IsOutside` is `true` where `Number` is less than 3 or greater than 8.

[`WouldMatchPair`](/core/javadoc/io/deephaven/engine/table/WouldMatchPair.html) is in the `io.deephaven.engine.table` package, so the example imports it. [`Filter`](/core/javadoc/io/deephaven/api/filter/Filter.html) is in `io.deephaven.api.filter`, which the Groovy console [imports automatically](../../groovy/groovy-auto-imports.md).

```groovy order=source,result
import io.deephaven.engine.table.WouldMatchPair

source = newTable(
    stringCol("Letter", "A", "B", "C", "D", "E", "A", "B", "C", "D", "E"),
    intCol("Number", 1, 2, 3, 4, 5, 6, 7, 8, 9, 10)
)

result = source.wouldMatch(
    new WouldMatchPair("IsEven", "(Number % 2) == 0"),
    new WouldMatchPair("IsOutside", Filter.or(Filter.from("Number < 3", "Number > 8")))
)
```

## Related documentation

- [Built-in query language variables](../../../how-to-guides/built-in-variables.md)
- [Create static tables](../../../how-to-guides/new-and-empty-table.md#newtable)
- [Filters](../../../how-to-guides/filters.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [String and char literals in query strings](../../../how-to-guides/string-char-literals.md)
- [Arrays](../../../how-to-guides/work-with-arrays.md)
- [Automatic Groovy imports](../../groovy/groovy-auto-imports.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`stringCol`](../create/stringCol.md)
- [`update`](../select/update.md)
- [`where`](./where.md)
- [`Filter` Javadoc](/core/javadoc/io/deephaven/api/filter/Filter.html)
- [`WouldMatchPair` Javadoc](/core/javadoc/io/deephaven/engine/table/WouldMatchPair.html)
- [`wouldMatch` Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html#wouldMatch(java.lang.String...))
