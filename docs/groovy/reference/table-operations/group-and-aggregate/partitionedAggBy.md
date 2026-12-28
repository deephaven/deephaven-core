---
title: partitionedAggBy
---

`partitionedAggBy` is a convenience method that performs an [`aggBy`](./aggBy.md) operation on the source table and wraps the result in a [`PartitionedTable`](/core/javadoc/io/deephaven/engine/table/PartitionedTable.html). The [partitioned table](../../../how-to-guides/partitioned-tables.md)'s underlying table has one row per group, with these columns:

- The key columns
- One column for each aggregation result
- A constituent column, whose cells are tables that hold each group's rows

A partition aggregation, created by [`AggPartition`](./AggPartition.md), produces the constituent column. If `aggregations` does not include one, `partitionedAggBy` adds one named `__CONSTITUENT__`. To name the constituent column or leave the key columns out of the constituent tables, include an [`AggPartition`](./AggPartition.md) in `aggregations`.

Use `partitionedAggBy` instead of [`partitionBy`](./partitionBy.md) when each group's row in the [partitioned table](../../../how-to-guides/partitioned-tables.md) should also carry aggregated values, such as a per-group [median](./AggMed.md), alongside its constituent table.

> [!NOTE]
> `partitionedAggBy` raises an error on a [blink table](../../../conceptual/table-types.md#specialization-3-blink). See [Unsupported operations](../../../conceptual/table-types.md#unsupported-operations) for the full list of operations blink tables do not support.

## Syntax

```groovy syntax
partitionedAggBy(aggregations, preserveEmpty, initialGroups, keyColumnNames...)
```

## Parameters

<ParamTable>
<Param name="aggregations" type="Collection<? extends Aggregation>">

The aggregation(s) to apply to the source table.

</Param>
<Param name="preserveEmpty" type="boolean">

Whether to keep result rows for groups that are initially empty or become empty as a result of updates. Each aggregation operator defines its own value for empty groups.

</Param>
<Param name="initialGroups" type="Table">

A table whose distinct combinations of values in the `keyColumnNames` columns define an initial set of aggregation groups. All other columns are ignored.

- With `preserveEmpty == true`, every group in this table appears in the result table, even when no rows in the source table match it.
- With `preserveEmpty == false`, this table sets the encounter order of its groups, which is the order in which groups are first seen. Groups from this table that match rows in the source table come first in the result, in the order they first appear in this table. The result omits groups with no matching rows.

When `initialGroups` is not `null`, `keyColumnNames` must name at least one key column, and `initialGroups` must contain each key column with a type compatible with the source table's column.

Deephaven does not track changes to `initialGroups`. If `initialGroups` is a [refreshing](../../../conceptual/table-types.md) table, `partitionedAggBy` uses only its contents at the time of the call.

If `initialGroups` is `null`, the result is the same as for a table with no rows.

</Param>
<Param name="keyColumnNames" type="String...">

The names of the key columns to aggregate by. With no key columns, the whole table is one group, so the underlying table has at most one row. It has no rows when the source table is empty and `preserveEmpty` is `false`.

</Param>
</ParamTable>

## Returns

A [`PartitionedTable`](/core/javadoc/io/deephaven/engine/table/PartitionedTable.html).

## Examples

In the following example, `partitionedAggBy` computes the [median](./AggMed.md) `SquareFeet` for each `StreetName` and wraps the result in a [partitioned table](../../../how-to-guides/partitioned-tables.md):

- The call passes `false` for `preserveEmpty` and `null` for `initialGroups`, so the underlying table has one row for each `StreetName` value in `source`.
- The [partitioned table](../../../how-to-guides/partitioned-tables.md)'s underlying [`table`](../partitioned-tables/table.md), `resultTable`, holds each street's [median](./AggMed.md) in the `Size` column and that street's constituent table in the `__CONSTITUENT__` column.
- Each constituent table holds that street's rows from `source`.
- [`constituentFor`](../partitioned-tables/constituentFor.md) retrieves the constituent table for `Test Drive` and assigns it to `testDrive`.

```groovy order=resultTable,testDrive,source test-set=1
import static io.deephaven.api.agg.Aggregation.AggMed

source = newTable(
    stringCol(
        "HomeType",
        "Colonial",
        "Contemporary",
        "Contemporary",
        "Condo",
        "Colonial",
        "Apartment",
    ),
    intCol("HouseNumber", 1, 3, 4, 15, 4, 9),
    stringCol(
        "StreetName",
        "Test Drive",
        "Community Circle",
        "Test Drive",
        "Deephaven Road",
        "Community Circle",
        "Deephaven Road",
    ),
    intCol("SquareFeet", 2251, 1914, 4266, 1280, 3433, 981),
    intCol("Price", 450000, 400000, 1250000, 300000, 600000, 275000),
)

result = source.partitionedAggBy([AggMed("Size = SquareFeet")], false, null, "StreetName")

resultTable = result.table()
testDrive = result.constituentFor("Test Drive")
```

The following example passes an `initialGroups` table that lists `Deephaven Road`, `Test Drive`, and `Main Street`. `source` has no rows for `Main Street`. The example calls `partitionedAggBy` twice — once with `preserveEmpty` set to `true` and once with it set to `false`. It assigns the underlying [`table`](../partitioned-tables/table.md) of the first result to `preservedTable` and of the second to `droppedTable`:

- In `preservedTable`, all three initial groups appear first, in the order `initialGroups` lists them, followed by `Community Circle`. `Main Street` has a null `Size` and an empty constituent table.
- In `droppedTable`, `Main Street` does not appear. `Deephaven Road` and `Test Drive` still come first, ahead of `Community Circle`.

```groovy order=preservedTable,droppedTable,initialGroups test-set=1
initialGroups = newTable(
    stringCol("StreetName", "Deephaven Road", "Test Drive", "Main Street")
)

preserved = source.partitionedAggBy([AggMed("Size = SquareFeet")], true, initialGroups, "StreetName")
dropped = source.partitionedAggBy([AggMed("Size = SquareFeet")], false, initialGroups, "StreetName")

preservedTable = preserved.table()
droppedTable = dropped.table()
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to perform dedicated aggregations](../../../how-to-guides/dedicated-aggregations.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [How to create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [`AggMed`](./AggMed.md)
- [`AggPartition`](./AggPartition.md)
- [`aggBy`](./aggBy.md)
- [`constituentFor`](../partitioned-tables/constituentFor.md)
- [`newTable`](../create/newTable.md)
- [`partitionBy`](./partitionBy.md)
- [`table`](../partitioned-tables/table.md)
- [`partitionedAggBy` Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html#partitionedAggBy(java.util.Collection,boolean,io.deephaven.engine.table.Table,java.lang.String...))
- [`PartitionedTable` Javadoc](/core/javadoc/io/deephaven/engine/table/PartitionedTable.html)
