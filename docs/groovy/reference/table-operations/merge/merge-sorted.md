---
title: mergeSorted
---

`mergeSorted` combines tables that are each already sorted on a key column into one table sorted on that column, by interleaving their rows. It throws an error if any source table is [ticking](../../../conceptual/table-update-model.md). `mergeSorted` typically does less work than using [`merge`](./merge.md) followed by [`sort`](../sort/sort.md).

## Syntax

```groovy syntax
mergeSorted(String keyColumn, Table... tables)
mergeSorted(String keyColumn, Collection<Table> tables)
```

## Parameters

<ParamTable>
<Param name="keyColumn" type="String">

The key column. Every source table must already be sorted by it, and `mergeSorted` interleaves rows by its values. It cannot be an array column, such as `int[]`. To combine tables in the order of an array column, use [`merge`](./merge.md) followed by [`sort`](../sort/sort.md).

</Param>
<Param name="tables" type="Table... | Collection<Table>">

Source tables to be merged, passed as separate arguments or as a `Collection`.

- The tables to be merged must include the same columns of the same type.
- Each table must already be sorted in ascending order by `keyColumn`. Otherwise, the order of the result is undefined.
- Every input must be a non-null table. A `null` input throws an `UnsupportedOperationException`.
- The key column must not contain null values. A null can throw a `NullPointerException`, even in a sorted table.

</Param>
</ParamTable>

## Returns

A new table that holds the rows of every source table, sorted by the key column.

## Examples

The following example combines `source1` and `source2`, which are each already sorted by the `Letter` column, into one table sorted by `Letter`.

```groovy order=source1,source2,result
source1 = newTable(stringCol("Letter", "A", "D", "E"), intCol("Number", 3, 4, 7))
source2 = newTable(stringCol("Letter", "B", "C", "D"), intCol("Number", 1, 2, 5))

result = mergeSorted("Letter", source1, source2)
```

The following example combines three tables that are each already sorted by the `Number` column.

```groovy order=source1,source2,source3,result
source1 = newTable(stringCol("Letter", "A", "C", "G"), intCol("Number", 1, 6, 9))
source2 = newTable(stringCol("Letter", "B", "D", "G"), intCol("Number", 3, 5, 8))
source3 = newTable(stringCol("Letter", "D", "E", "F"), intCol("Number", 2, 4, 7))

result = mergeSorted("Number", source1, source2, source3)
```

## Related documentation

- [Incremental update model](../../../conceptual/table-update-model.md)
- [Create static tables](../../../how-to-guides/new-and-empty-table.md#newtable)
- [Merge tables](../../../how-to-guides/merge-tables.md)
- [Exact and relational joins](../../../how-to-guides/joins-exact-relational.md)
- [Inexact, time-series, and range joins](../../../how-to-guides/joins-timeseries-range.md)
- [`intCol`](../create/intCol.md)
- [`merge`](./merge.md)
- [`newTable`](../create/newTable.md)
- [`sort`](../sort/sort.md)
- [`stringCol`](../create/stringCol.md)
- [`TableTools.mergeSorted` Javadoc](/core/javadoc/io/deephaven/engine/util/TableTools.html#mergeSorted(java.lang.String,io.deephaven.engine.table.Table...))
