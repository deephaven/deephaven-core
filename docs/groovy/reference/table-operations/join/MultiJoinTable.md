---
title: MultiJoinTable
---

A `MultiJoinTable` holds the result of a [multi-join](./multi-join.md). [`MultiJoinFactory.of`](./multi-join.md) returns a `MultiJoinTable`, and its `table` method gives access to the joined table.

## Methods

```groovy syntax
MultiJoinTable.keyColumns()
MultiJoinTable.table()
```

## Parameters

The methods of `MultiJoinTable` take no parameters.

## Returns

- `MultiJoinTable.keyColumns()` returns the names of the key columns as a collection of strings.
- `MultiJoinTable.table()` returns the joined table. It has one row for each unique key in any of the input tables.

## Examples

The following example joins three tables on the `Letter` column. It then gets the joined table with `table` and prints the key column names with `keyColumns`.

```groovy order=:log,result,t1,t2,t3
import io.deephaven.engine.table.MultiJoinFactory

t1 = newTable(stringCol("Letter", "A", "B", "C", "D"), intCol("N1", 1, 2, 3, 4))
t2 = newTable(stringCol("Letter", "C", "B", "D", "E"), intCol("N2", 6, 7, 8, 9))
t3 = newTable(stringCol("Letter", "D", "C", "A", "B"), intCol("N3", 9, 8, 7, 6))

multiJoinTable = MultiJoinFactory.of("Letter", t1, t2, t3)

result = multiJoinTable.table()

println multiJoinTable.keyColumns()
```

`result` has one row for each letter in any of the three tables, with the matching values from `N1`, `N2`, and `N3`. A value is [null](../../query-language/types/nulls.md) when the table it comes from has no row for that letter. For example, `N2` is null for `A`, and `N1` and `N3` are null for `E`.

## Related documentation

- [How to join three or more tables](../../../how-to-guides/joins-exact-relational.md#join-three-or-more-tables)
- [`newTable`](../create/newTable.md)
- [Multi-join](./multi-join.md)
- [`MultiJoinInput`](./MultiJoinInput.md)
- [Null values](../../query-language/types/nulls.md)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/MultiJoinTable.html)
