---
title: partitioned_agg_by
---

`partitioned_agg_by` is a convenience method that performs an [`agg_by`](./aggBy.md) operation on the source table and wraps the result in a [`PartitionedTable`](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTable). The [partitioned table](../../../how-to-guides/partitioned-tables.md)'s underlying table has one row per group, with these columns:

- The key columns
- One column for each aggregation result
- A constituent column, whose cells are tables that hold each group's rows

A partition aggregation, created by [`agg.partition`](./AggPartition.md), produces the constituent column. If `aggs` does not include one, `partitioned_agg_by` adds one named `__CONSTITUENT__`. To name the constituent column or leave the key columns out of the constituent tables, include an [`agg.partition`](./AggPartition.md) in `aggs`.

Use `partitioned_agg_by` instead of [`partition_by`](./partitionBy.md) when each group's row in the [partitioned table](../../../how-to-guides/partitioned-tables.md) should also carry aggregated values, such as a per-group [median](./AggMed.md), alongside its constituent table.

> [!NOTE]
> `partitioned_agg_by` raises an error on a [blink table](../../../conceptual/table-types.md#specialization-3-blink). See [Unsupported operations](../../../conceptual/table-types.md#unsupported-operations) for the full list of operations blink tables do not support.

## Syntax

```python syntax
partitioned_agg_by(
    aggs: Aggregation | Sequence[Aggregation],
    by: str | Sequence[str] | None = None,
    preserve_empty: bool = False,
    initial_groups: Table | None = None,
) -> PartitionedTable
```

## Parameters

<ParamTable>
<Param name="aggs" type="Aggregation | Sequence[Aggregation]">

The aggregation(s) to apply to the source table.

</Param>
<Param name="by" type="str | Sequence[str] | None" optional>

The names of the key columns to aggregate by. The default is `None`, which aggregates the whole table as one group, so the underlying table has at most one row. It has no rows when the source table is empty and `preserve_empty` is `False`.

</Param>
<Param name="preserve_empty" type="bool" optional>

Whether to keep result rows for groups that are initially empty or become empty as a result of updates.
Each aggregation operator defines its own value for empty groups. The default is `False`.

</Param>
<Param name="initial_groups" type="Table | None" optional>

A table whose distinct combinations of values in the key column(s) define an initial set of aggregation groups.
All other columns are ignored.

- With `preserve_empty=True`, every group in this table appears in the result table, even when no rows in the source table match it.
- With `preserve_empty=False`, this table sets the encounter order of its groups, which is the order in which groups are first seen. Groups from this table that match rows in the source table come first in the result, in the order they first appear in this table. The result omits groups with no matching rows.

When `initial_groups` is not `None`, `by` must name at least one key column, and `initial_groups` must contain each key column with a type compatible with the source table's column.

Deephaven does not track changes to this table. If this table is [refreshing](../../../conceptual/table-types.md), `partitioned_agg_by` uses only its contents at the time of the call.

The default is `None`, which produces the same result as a table with no rows.

</Param>
</ParamTable>

## Returns

A [`PartitionedTable`](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTable).

## Examples

In the following example, `partitioned_agg_by` computes the [median](./AggMed.md) `SquareFeet` for each `StreetName` and wraps the result in a [partitioned table](../../../how-to-guides/partitioned-tables.md):

- The [partitioned table](../../../how-to-guides/partitioned-tables.md)'s underlying [`table`](../partitioned-tables/metadata-methods.md#table), `result_table`, holds one row per street, with the [median](./AggMed.md) in the `Size` column and that street's constituent table in the `__CONSTITUENT__` column.
- Each constituent table holds that street's rows from `source`.
- [`get_constituent`](../partitioned-tables/get-constituent.md) retrieves the constituent table for `Test Drive` and assigns it to `test_drive`.

```python order=result_table,test_drive,source test-set=1
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col(
            "HomeType",
            [
                "Colonial",
                "Contemporary",
                "Contemporary",
                "Condo",
                "Colonial",
                "Apartment",
            ],
        ),
        int_col("HouseNumber", [1, 3, 4, 15, 4, 9]),
        string_col(
            "StreetName",
            [
                "Test Drive",
                "Community Circle",
                "Test Drive",
                "Deephaven Road",
                "Community Circle",
                "Deephaven Road",
            ],
        ),
        int_col("SquareFeet", [2251, 1914, 4266, 1280, 3433, 981]),
        int_col("Price", [450000, 400000, 1250000, 300000, 600000, 275000]),
    ]
)

result = source.partitioned_agg_by(
    aggs=[agg.median(cols=["Size = SquareFeet"])], by=["StreetName"]
)

result_table = result.table
test_drive = result.get_constituent("Test Drive")
```

The following example passes an `initial_groups` table that lists `Deephaven Road`, `Test Drive`, and `Main Street`. `source` has no rows for `Main Street`. The example calls `partitioned_agg_by` twice — once with `preserve_empty=True` and once with `preserve_empty=False`. It assigns the underlying [`table`](../partitioned-tables/metadata-methods.md#table) of the first result to `preserved_table` and of the second to `dropped_table`:

- In `preserved_table`, all three initial groups appear first, in the order `initial_groups` lists them, followed by `Community Circle`. `Main Street` has a null `Size` and an empty constituent table.
- In `dropped_table`, `Main Street` does not appear. `Deephaven Road` and `Test Drive` still come first, ahead of `Community Circle`.

```python order=preserved_table,dropped_table,initial_groups test-set=1
initial_groups = new_table(
    [string_col("StreetName", ["Deephaven Road", "Test Drive", "Main Street"])]
)

preserved = source.partitioned_agg_by(
    aggs=[agg.median(cols=["Size = SquareFeet"])],
    by=["StreetName"],
    preserve_empty=True,
    initial_groups=initial_groups,
)

dropped = source.partitioned_agg_by(
    aggs=[agg.median(cols=["Size = SquareFeet"])],
    by=["StreetName"],
    preserve_empty=False,
    initial_groups=initial_groups,
)

preserved_table = preserved.table
dropped_table = dropped.table
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to perform dedicated aggregations](../../../how-to-guides/dedicated-aggregations.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [How to create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [`agg_by`](./aggBy.md)
- [`agg.median`](./AggMed.md)
- [`agg.partition`](./AggPartition.md)
- [`get_constituent`](../partitioned-tables/get-constituent.md)
- [`new_table`](../create/newTable.md)
- [`partition_by`](./partitionBy.md)
- [Partitioned table metadata methods](../partitioned-tables/metadata-methods.md)
- [`partitioned_agg_by` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.partitioned_agg_by)
- [`PartitionedTable` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTable)
