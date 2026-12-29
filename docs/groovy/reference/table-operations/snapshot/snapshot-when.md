---
title: snapshotWhen
---

The `snapshotWhen` method produces an in-memory copy of a source table. It takes a new snapshot each time a second table, called the trigger table, updates. By default, each new snapshot replaces the previous one. With the [`HISTORY`](#snapshotwhenoptions) flag, `snapshotWhen` appends each snapshot to the result instead. The result also includes stamp columns from the trigger table. By default, these are all of the trigger table's columns.

> [!NOTE]
> The trigger table is often a [time table](../../../how-to-guides/time-table.md), a special type of table that adds new rows at a regular, user-defined interval.

> [!CAUTION]
> With the [`HISTORY`](#snapshotwhenoptions) flag, `snapshotWhen` stores a full copy of the source table for every row in the trigger table, including rows the trigger table already holds when the result is created. Large source tables, or trigger tables that add rows quickly, can therefore use a lot of memory.

## Syntax

```groovy syntax
result = source.snapshotWhen(trigger)
result = source.snapshotWhen(trigger, features...)
result = source.snapshotWhen(trigger, features, stampColumns...)
result = source.snapshotWhen(trigger, options)
```

A [`PartitionedTable.Proxy`](../partitioned-tables/proxy.md) has `snapshotWhen` methods with the same parameters. It accepts a table or another proxy as the trigger table and returns a [`PartitionedTable.Proxy`](../partitioned-tables/proxy.md).

## Parameters

<ParamTable>
<Param name="trigger" type="Table">

The table that triggers the snapshot. Each update to this table triggers a new snapshot, so it should be a [ticking table](../../../conceptual/table-types.md).

</Param>
<Param name="features" type="SnapshotWhenOptions.Flag... or Collection<SnapshotWhenOptions.Flag>">

Zero or more of the [`SnapshotWhenOptions.Flag`](/core/javadoc/io/deephaven/api/snapshot/SnapshotWhenOptions.Flag.html) values `INITIAL`, `INCREMENTAL`, and `HISTORY`. Pass the flags as varargs, or as a `Collection` together with `stampColumns`. See [`SnapshotWhenOptions`](#snapshotwhenoptions) for what each flag does.

</Param>
<Param name="stampColumns" type="String...">

Zero or more columns from the trigger table to add to the result. Each stamp column contains that column's value from the trigger table's last row when the snapshot is taken, or `NULL` if the trigger table is empty. With the `HISTORY` flag, each snapshot instead holds the values from the trigger row that produced it.

A stamp column can be a rename, such as `"TriggerTimestamp = Timestamp"`. With no stamp columns, `snapshotWhen` adds every column from the trigger table to the result.

</Param>
<Param name="options" type="SnapshotWhenOptions">

A [`SnapshotWhenOptions`](/core/javadoc/io/deephaven/api/snapshot/SnapshotWhenOptions.html) object that sets the snapshot behavior and the stamp columns. See [`SnapshotWhenOptions`](#snapshotwhenoptions) for what each option does.

</Param>
</ParamTable>

> [!CAUTION]
> The trigger table's stamp columns appear in the result table. If the source table has a column with the same name as a stamp column, `snapshotWhen` throws an exception. To avoid the conflict, rename the stamp column in the trigger table with [`renameColumns`](../select/rename-columns.md), or rename it in the stamp columns. For example, the stamp column `"TriggerTimestamp = Timestamp"` adds the trigger table's `Timestamp` column as `TriggerTimestamp`.

## Returns

A new table that captures a snapshot of the source table whenever the trigger table updates.

## `SnapshotWhenOptions`

The `snapshotWhen` method's `options` parameter takes a [`SnapshotWhenOptions`](/core/javadoc/io/deephaven/api/snapshot/SnapshotWhenOptions.html) object. The usual way to create one is [`SnapshotWhenOptions.of`](/core/javadoc/io/deephaven/api/snapshot/SnapshotWhenOptions.html#of(boolean,boolean,boolean,java.lang.String...)):

```groovy syntax
import io.deephaven.api.snapshot.SnapshotWhenOptions

myOpts = SnapshotWhenOptions.of(initial, incremental, history, stampColumns...)
```

- `initial` (`boolean`): Determines whether `snapshotWhen` takes an initial snapshot when it creates the result table. When `false`, the result table stays empty until the trigger table first updates, unless `history` is `true`.
- `incremental` (`boolean`): Determines which rows get the latest stamp values at each snapshot.
  - `false`: every row in the result gets the latest stamp values each time the trigger table updates. With `history` set to `true`, see `history` instead.
  - `true`: only rows added to or modified in the source table since the last snapshot get the latest stamp values. Other rows keep the stamp values they already had. Rows removed from the source table are removed from the result, and each snapshot sends only these changes downstream.
- `history` (`boolean`): Determines whether the result keeps history. When `false`, the result keeps only the latest snapshot. When `true`, the result appends a full copy of the source table, with the stamp columns, for each trigger row:
  - One copy for each row the trigger table holds when the result is created.
  - One copy for each row the trigger table adds later.
- `stampColumns` (`String...`): Zero or more stamp columns, with the same meaning as the `stampColumns` parameter.

[`SnapshotWhenOptions.of`](/core/javadoc/io/deephaven/api/snapshot/SnapshotWhenOptions.html) also accepts [`SnapshotWhenOptions.Flag`](/core/javadoc/io/deephaven/api/snapshot/SnapshotWhenOptions.Flag.html) values. Each flag turns on the option of the same name:

- `INITIAL` sets `initial`.
- `INCREMENTAL` sets `incremental`.
- `HISTORY` sets `history`.

Two overloads of `SnapshotWhenOptions.of` take flags:

- [`of(Flag...)`](/core/javadoc/io/deephaven/api/snapshot/SnapshotWhenOptions.html#of(io.deephaven.api.snapshot.SnapshotWhenOptions.Flag...)) takes flags only.
- [`of(Iterable<Flag>, String...)`](/core/javadoc/io/deephaven/api/snapshot/SnapshotWhenOptions.html#of(java.lang.Iterable,java.lang.String...)) takes a collection of flags and the stamp columns.

A flag you leave out is off. For example, `snapshotWhen(trigger)` with no flags is the same as `snapshotWhen(trigger, SnapshotWhenOptions.of(false, false, false))`.

> [!NOTE]
> When `history` is `true` or the `HISTORY` flag is set:
>
> - The trigger table must be [append-only](../../../conceptual/table-types.md#specialization-1-append-only): it must add rows only after its last row. If it modifies, removes, or shifts rows, or adds rows anywhere else, the result fails and stops updating.
> - `incremental` and `initial` must be `false`. Combining `HISTORY` with `INCREMENTAL` or `INITIAL` throws an error.

## Examples

In the following example, the `source` table adds a row every second and the `trigger` table adds a row every five seconds. The `result` table updates each time `trigger` adds a row, about every five seconds. The example [renames](../select/rename-columns.md) the `Timestamp` column in `trigger` to `TriggerTimestamp` because `source` also has a `Timestamp` column.

```groovy ticking-table order=null
source = timeTable("PT1S").updateView("X = i")
trigger = timeTable("PT5S").renameColumns("TriggerTimestamp = Timestamp").updateView("Y = i")
result = source.snapshotWhen(trigger)
```

![The above `source`, `trigger`, and `result` tables](../../../assets/reference/table-operations/snapshot-when-1.gif)

Notice three things:

1. The example passes no stamp columns, so `result` includes every column from `trigger`.
2. The `INCREMENTAL` flag is not set, so `snapshotWhen` updates the _entire_ `TriggerTimestamp` column in `result` each time the trigger table updates. The column always contains the latest value from the `TriggerTimestamp` column in `trigger`.
3. The `HISTORY` flag is not set, so `result` holds only the latest snapshot of `source`. Each snapshot replaces the previous one instead of being appended.

In the following example, `Y` is the only stamp column. Thus, the `Timestamp` column in the `trigger` table is omitted from the `result` table, which avoids a name conflict error. This is an alternative to [renaming](../select/rename-columns.md) the column in the trigger table.

```groovy ticking-table order=null
import io.deephaven.api.snapshot.SnapshotWhenOptions

myOpts = SnapshotWhenOptions.of(false, false, false, "Y")

source = timeTable("PT1S").updateView("X = i")
trigger = timeTable("PT5S").updateView("Y = Math.sin(0.1 * i)")
result = source.snapshotWhen(trigger, myOpts)
```

![The above `source`, `trigger`, and `result` tables](../../../assets/reference/table-operations/snapshot-when-2.gif)

In the following example, the `INCREMENTAL` flag is set. Thus, only the rows of `source` that were added or modified since the last snapshot get the latest `Y` value. Earlier rows keep the `Y` value from the snapshot that captured them. Contrast this with the previous example, where every row in `result` shows the latest `Y` value.

```groovy ticking-table order=null
import io.deephaven.api.snapshot.SnapshotWhenOptions

source = timeTable("PT1S").updateView("X = i")
trigger = timeTable("PT5S").updateView("Y = Math.sin(0.1 * i)")
result = source.snapshotWhen(trigger, [SnapshotWhenOptions.Flag.INCREMENTAL], "Y")
```

![The above `source`, `trigger`, and `result` tables](../../../assets/reference/table-operations/snapshot-when-4.gif)

In the following example, the `HISTORY` flag is set. Therefore, `snapshotWhen` appends a copy of _every_ row in `source` to `result` each time `trigger` adds a row, regardless of whether `source` has changed.

```groovy ticking-table order=null
import io.deephaven.api.snapshot.SnapshotWhenOptions

source = timeTable("PT1S").updateView("X = i")
trigger = timeTable("PT5S").updateView("Y = Math.sin(0.1 * i)")
result = source.snapshotWhen(trigger, [SnapshotWhenOptions.Flag.HISTORY], "Y")
```

![The above `source`, `trigger`, and `result` tables](../../../assets/reference/table-operations/snapshot-when-3.gif)

Each block of rows in `result` is one snapshot of `source`, and every row in a block has the `Y` value of the trigger row that produced it. With the `HISTORY` flag, the stamp columns come before the source columns.

## Related documentation

- [Deephaven's table types](../../../conceptual/table-types.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#newtable)
- [Capture the history of a ticking table](../../../how-to-guides/capture-table-history.md)
- [Create a time table](../../../how-to-guides/time-table.md)
- [How to reduce the update frequency of ticking tables](../../../how-to-guides/performance/reduce-update-frequency.md)
- [`proxy`](../partitioned-tables/proxy.md)
- [`renameColumns`](../select/rename-columns.md)
- [`snapshot`](./snapshot.md)
- [`timeTable`](../create/timeTable.md)
- [`update`](../select/update.md)
- [`updateView`](../select/update-view.md)
- [`TableOperations.snapshotWhen` Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#snapshotWhen(TABLE,io.deephaven.api.snapshot.SnapshotWhenOptions))
- [`SnapshotWhenOptions` Javadoc](/core/javadoc/io/deephaven/api/snapshot/SnapshotWhenOptions.html)
- [`SnapshotWhenOptions.Flag` Javadoc](/core/javadoc/io/deephaven/api/snapshot/SnapshotWhenOptions.Flag.html)
