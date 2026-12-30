---
title: filter
---

`filter` returns a new [partitioned table](../../../how-to-guides/partitioned-tables.md) that keeps only the constituent tables whose rows in the [underlying table](./metadata-methods.md#table) match the filters. A constituent table is one of the tables that a partitioned table holds.

It works like [`where`](../filter/where.md) applied to the partitioned table's underlying [`table`](./metadata-methods.md#table), which has one row for each constituent. A constituent is kept or dropped as a whole. To filter the rows inside each constituent, use [`where`](../filter/where.md) with a [`proxy`](./proxy.md) or in a [`transform`](./transform.md).

## Syntax

```python syntax
filter(
    filters: str | Filter | Sequence[str] | Sequence[Filter]
) -> PartitionedTable
```

## Parameters

<ParamTable>
<Param name="filters" type="str | Filter | Sequence[str] | Sequence[Filter]">

The filter(s) to apply, as strings or [`Filter`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.Filter) objects. A constituent must match all of them to be kept.

Filters can use the columns of the underlying [`table`](./metadata-methods.md#table), such as the key columns. They cannot use columns that exist only inside the constituent tables, or the [constituent column](./metadata-methods.md#constituent_column) itself. A filter that does raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError).

</Param>
</ParamTable>

## Returns

A new [`PartitionedTable`](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTable) that contains the matching constituent tables.

## Example

The following example partitions `source` by `IntCol`, then keeps only the constituents whose key is greater than 2. `result` and `result_filtered` are the underlying tables before and after the filter.

```python order=result_filtered,result,source
from deephaven import empty_table

source = empty_table(5).update(["IntCol = i", "StrCol = `value`"])
partitioned_table = source.partition_by(["IntCol"])

result = partitioned_table.table
result_filtered = partitioned_table.filter("IntCol > 2").table
```

## Related documentation

- [Create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [`empty_table`](../create/emptyTable.md)
- [`partition_by`](../group-and-aggregate/partitionBy.md)
- [`PartitionedTable` metadata properties](./metadata-methods.md)
- [`proxy`](./proxy.md)
- [`transform`](./transform.md)
- [`update`](../select/update.md)
- [`where`](../filter/where.md)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [`Filter` Pydoc](/core/pydoc/code/deephaven.filters.html#deephaven.filters.Filter)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTable.filter)
