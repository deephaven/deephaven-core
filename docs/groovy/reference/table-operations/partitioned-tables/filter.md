---
title: filter
---

`filter` returns a new [partitioned table](../../../how-to-guides/partitioned-tables.md) that keeps only the constituent tables whose rows in the [underlying table](./table.md) match the filters. A constituent table is one of the tables that a partitioned table holds.

It works like [`where`](../filter/where.md) applied to the partitioned table's underlying [`table`](./table.md), which has one row for each constituent. A constituent is kept or dropped as a whole. To filter the rows inside each constituent, use [`where`](../filter/where.md) with a [`proxy`](./proxy.md) or in a [`transform`](./transform.md).

## Syntax

```groovy syntax
filter(filters)
```

## Parameters

<ParamTable>
<Param name="filters" type="Collection<? extends Filter>">

The [`Filter`](/core/javadoc/io/deephaven/api/filter/Filter.html) objects to apply. A constituent must match all of them to be kept. [`Filter.from`](/core/javadoc/io/deephaven/api/filter/Filter.html#from(java.lang.String...)) converts filter strings to a collection of filters.

Filters can use the columns of the underlying [`table`](./table.md), such as the key columns. They cannot use columns that exist only inside the constituent tables. A filter that uses the constituent column, which [`constituentColumnName`](./constituentColumnName.md) names, throws an `IllegalArgumentException`.

</Param>
</ParamTable>

## Returns

A new [`PartitionedTable`](/core/javadoc/io/deephaven/engine/table/PartitionedTable.html) that contains the matching constituent tables.

## Examples

The following example partitions `source` by `IntCol`, then keeps only the constituents whose key is greater than 2. `result` and `resultFiltered` are the underlying tables before and after the filter.

```groovy order=resultFiltered,result,source
source = emptyTable(5).update('IntCol = i', 'StrCol = `value`')
partitionedTable = source.partitionBy('IntCol')

filt = Filter.from('IntCol > 2')

result = partitionedTable.table()
resultFiltered = partitionedTable.filter(filt).table()
```

## Related documentation

- [Create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [`constituentColumnName`](./constituentColumnName.md)
- [`emptyTable`](../create/emptyTable.md)
- [`partitionBy`](../group-and-aggregate/partitionBy.md)
- [`proxy`](./proxy.md)
- [`table`](./table.md)
- [`transform`](./transform.md)
- [`update`](../select/update.md)
- [`where`](../filter/where.md)
- [`Filter` Javadoc](/core/javadoc/io/deephaven/api/filter/Filter.html)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/PartitionedTable.html#filter(java.util.Collection))
