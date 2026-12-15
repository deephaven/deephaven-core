---
title: TailInitializationFilter
---

`TailInitializationFilter` reduces the input size for downstream operations. When it creates its result, it keeps only the most recent rows of an [add-only](../../../conceptual/table-types.md#specialization-2-add-only) source table. `most_recent` keeps the rows within a time window, and `most_recent_rows` keeps a fixed number of rows. The trimming happens only once: every row added to the source afterward appears in the result.

## When to use

Use `TailInitializationFilter` when a query restarts mid-day against a large [add-only](../../../conceptual/table-types.md#specialization-2-add-only) table and only recent rows matter at startup.

It also helps when a large dataset periodically appends a complete new copy of its data and a downstream [`last_by`](../group-and-aggregate/lastBy.md) keeps only the latest copy. If every copy lands in the same [partition](#how-the-filter-chooses-rows) and the retained window covers the latest copy, the initial [`last_by`](../group-and-aggregate/lastBy.md) skips the older copies that fall outside the window. Their rows would not appear in its result anyway.

If each copy is written to its own file or location, each copy is a separate partition. The filter then keeps the most recent rows of every copy, so it skips none of them.

## How the filter chooses rows

The filter keeps the most recent rows of each partition of the source table. Some tables, such as [Parquet-backed tables](../../../how-to-guides/data-import-export/parquet-import.md), store each column in separate regions, one region per underlying file or location. Each method divides the table into partitions as follows:

- `most_recent` treats each region as one partition when the timestamp column is stored in regions.
- `most_recent_rows` treats each region as one partition when any column in the table is stored in regions.
- Otherwise, both methods treat each contiguous range of row keys as one partition.

`most_recent` requires each partition to be sorted by timestamp, with the newest timestamp at the end. For each partition, it subtracts `period` from the newest timestamp and uses a binary search to find the rows at or after that threshold.

`most_recent_rows` takes no timestamp column and does not require sorted timestamps. It keeps the trailing rows of each partition by row position.

Apply the filter directly to the source table. When the filter divides the table by contiguous ranges of row keys, an earlier operation that removes rows, such as [`where`](./where.md), splits those ranges into smaller ones. Each smaller range then counts as its own partition, so the filter keeps more rows than intended.

## Syntax

```python syntax
from deephaven.table import TailInitializationFilter

result = TailInitializationFilter.most_recent(table, ts_col, period)
result = TailInitializationFilter.most_recent_rows(table, row_count)
```

## Parameters

### `most_recent`

<ParamTable>
<Param name="table" type="Table">

The [add-only](../../../conceptual/table-types.md#specialization-2-add-only) source table to filter. Each partition must be sorted ascending by `ts_col`.

</Param>
<Param name="ts_col" type="str">

The name of the timestamp column used to determine recency. The column must be an `Instant` column. Passing a column of another type, such as epoch nanoseconds stored as a `long`, raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError).

</Param>
<Param name="period" type="DurationLike">

The look-behind window, measured from the newest timestamp in each partition. Accepts a duration string (for example, `"PT10S"`), an integer number of nanoseconds, a `datetime.timedelta`, or another [duration-like](../../time/datetime/to_j_duration.md) value. A period of `0` keeps only the rows that share the newest timestamp in each partition. A negative period keeps no rows.

</Param>
</ParamTable>

### `most_recent_rows`

<ParamTable>
<Param name="table" type="Table">

The [add-only](../../../conceptual/table-types.md#specialization-2-add-only) source table to filter.

</Param>
<Param name="row_count" type="int">

The number of most recent rows to keep per partition. Must not be negative.

</Param>
</ParamTable>

## Returns

A new [`Table`](/core/pydoc/code/deephaven.table.html#deephaven.table.Table) that contains each partition's most recent rows as of initialization. If the source table is refreshing, the result is also refreshing, and after initialization:

- Every row added to the source appears in the result.
- Rows already in the result stay in it unchanged.
- Rows excluded at initialization never return.

The result is therefore not a rolling window. It is itself [add-only](../../../conceptual/table-types.md#specialization-2-add-only).

## Errors

Both methods raise a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) when the source table is not [add-only](../../../conceptual/table-types.md#specialization-2-add-only). A static table always counts as [add-only](../../../conceptual/table-types.md#specialization-2-add-only).

`most_recent_rows` also raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) when `row_count` is negative.

`most_recent` also raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) when `ts_col` is not an `Instant` column.

`most_recent` also raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) when `ts_col` names a column the table does not have, or when `period` is `None` or cannot be converted to a duration.

`most_recent` does not check every row. It checks only the first and last timestamps of each partition and the timestamp at each midpoint the binary search visits. It raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) when:

- One of those timestamps is null.
- Those timestamps are out of order.

A null or out-of-order timestamp elsewhere in the partition may go undetected, and the result is then undefined. These checks do not apply to `most_recent_rows`.

## Examples

### Filter by time period

This example keeps the rows from the last 10 seconds of the source table's timeline. The source table is static, so it counts as [add-only](../../../conceptual/table-types.md#specialization-2-add-only). Its rows form one contiguous range of row keys, so the table has a single partition.

```python order=result,source
from deephaven import empty_table
from deephaven.table import TailInitializationFilter

source = empty_table(20).update(
    ["Timestamp = '2026-01-01T00:00:00 UTC' + ii * SECOND", "Value = ii"]
)

result = TailInitializationFilter.most_recent(source, "Timestamp", "PT10S")
```

`source` contains 20 rows, one per second from second 0 through second 19. The newest timestamp is second 19. A 10-second window keeps every row at or after second 9, so `result` contains 11 rows.

### Filter by a `timedelta`

`period` also accepts a `datetime.timedelta`, which is convenient when Python code computes the window. This example keeps the rows from the last 5 seconds:

```python order=result,source
from datetime import timedelta
from deephaven import empty_table
from deephaven.table import TailInitializationFilter

source = empty_table(20).update(
    ["Timestamp = '2026-01-01T00:00:00 UTC' + ii * SECOND", "Value = ii"]
)

result = TailInitializationFilter.most_recent(source, "Timestamp", timedelta(seconds=5))
```

The newest timestamp is second 19, so a 5-second window keeps rows from second 14 onward. `result` contains 6 rows.

### Filter by row count

`most_recent_rows` keeps a fixed number of rows from the end of each partition instead of using a time window:

```python order=result,source
from deephaven import empty_table
from deephaven.table import TailInitializationFilter

source = empty_table(20).update(
    ["Timestamp = '2026-01-01T00:00:00 UTC' + ii * SECOND", "Value = ii"]
)
row_count = 10

result = TailInitializationFilter.most_recent_rows(source, row_count)
```

`result` contains the last 10 rows of `source`, seconds 10 through 19.

### Partitions after a `where`

This example shows why the filter belongs directly on the source table. [`where`](./where.md) removes the rows of `source` whose `Value` is a multiple of 5, which splits its single range of row keys into four smaller ranges. `most_recent_rows` then treats each range as its own partition:

```python order=result_filtered,result,filtered,source
from deephaven import empty_table
from deephaven.table import TailInitializationFilter

source = empty_table(20).update(
    ["Timestamp = '2026-01-01T00:00:00 UTC' + ii * SECOND", "Value = ii"]
)
filtered = source.where("Value % 5 != 0")

result = TailInitializationFilter.most_recent_rows(source, 2)
result_filtered = TailInitializationFilter.most_recent_rows(filtered, 2)
```

[`where`](./where.md) keeps the original row keys, so `filtered` has four ranges: 1-4, 6-9, 11-14, and 16-19. `result` contains the last 2 rows of `source`, seconds 18 and 19. `result_filtered` keeps the last 2 rows of each range, so it contains 8 rows: seconds 3, 4, 8, 9, 13, 14, 18, and 19.

## Related documentation

- [Deephaven's table types](../../../conceptual/table-types.md)
- [Filters](../../../how-to-guides/filters.md)
- [Read Parquet files into Deephaven tables](../../../how-to-guides/data-import-export/parquet-import.md)
- [`empty_table`](../create/emptyTable.md)
- [`last_by`](../group-and-aggregate/lastBy.md)
- [`to_j_duration`](../../time/datetime/to_j_duration.md)
- [`update`](../select/update.md)
- [`where`](./where.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.TailInitializationFilter)
