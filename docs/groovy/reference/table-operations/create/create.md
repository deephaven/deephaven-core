---
title: FunctionGeneratedTableFactory
---

The [`FunctionGeneratedTableFactory`](/core/javadoc/io/deephaven/engine/table/impl/util/FunctionGeneratedTableFactory.html)'s `create` method is useful for creating tables that depend on one or more [ticking tables](../../../conceptual/table-types.md), or that refresh at a regular interval.
The method creates a [function-generated table](../../../how-to-guides/function-generated-tables.md) by running the user-defined `tableGenerator` function. This function runs once when the table is created, and then again whenever any of the `sourceTables` ticks or `refreshIntervalMs` milliseconds elapse. A [`FunctionGeneratedTableSpec`](/core/javadoc/io/deephaven/engine/table/impl/util/FunctionGeneratedTableSpec.html) can set either trigger and add options such as [blink table](../../../conceptual/table-types.md#specialization-3-blink) output.

## When to use

Use `create` to bring data from outside Deephaven — such as a file, a database, or a web API — into a ticking table. It also suits results that are easiest to produce by running Groovy code that builds a whole table, such as a closure that rebuilds a table on a timer or from ticking inputs.

Every refresh that produces a table replaces the entire result (see [Returns](#returns)), so the cost grows with the size of the result, not with the size of the change. To transform a table, prefer regular [table operations](../../../conceptual/table-operations-overview.md), many of which update their results incrementally. For small results, the full replacement costs little, and `create` can take less development effort than composing [table operations](../../../conceptual/table-operations-overview.md).

## Syntax

```groovy syntax
create(tableGenerator, refreshIntervalMs)
create(tableGenerator, sourceTables...)
create(spec)
```

## Parameters

<ParamTable>
<Param name="tableGenerator" type="Supplier<Table>">

A function that returns the table whose data the result table presents. By default, the result copies that data, but the `copyData` option of `spec` can make it delegate to the generated table instead. It must return a table with the same column names and types on every invocation.

If the `tableGenerator` throws an exception on the first invocation, `create` throws it. On a later refresh, the result table fails with that error and stops updating.

When a console script calls `create`, the `tableGenerator` runs under a fallback [execution context](../../../conceptual/execution-context.md). That context keeps the console's [update graph](../../../conceptual/dag.md#update-graph-cycles), operation initializer, and query compiler, but not its query library or [query scope](../../../how-to-guides/query-scope.md). Formula operations such as [`update`](../select/update.md) fail without them, so the `tableGenerator` must open the console's [execution context](../../../conceptual/execution-context.md) before it runs them. See [Examples](#examples).

</Param>
<Param name="refreshIntervalMs" type="int">

The interval, in milliseconds, at which the result table re-runs the `tableGenerator` function. The result table checks the interval once per [update cycle](../../../conceptual/table-update-model.md), so the `tableGenerator` runs on the first cycle after the interval elapses, and never more than once per cycle. A value of zero or less means no refresh: the `tableGenerator` runs once and the result is static.

</Param>
<Param name="sourceTables" type="Table...">

If the `tableGenerator` reads from one or more [ticking tables](../../../conceptual/table-types.md), pass those tables here. The `tableGenerator` then re-runs once in each [update cycle](../../../conceptual/table-update-model.md) in which any of these tables ticks. Every source table must be a [ticking table](../../../conceptual/table-types.md). Passing a static table throws an `IllegalArgumentException`. Passing no source tables gives a static result.

> [!NOTE]
> The `tableGenerator` can read data from the `sourceTables`. Running more [table operations](../../../conceptual/table-operations-overview.md) on them needs care. Deephaven can [memoize](../../../conceptual/query-table-configuration.md#memoization) table operations, so an operation can return a table that an earlier identical call created. That table is not in `sourceTables`, so the engine does not wait for it before running the `tableGenerator`. The `tableGenerator` can then read the table before it finishes updating in the same cycle, which is a race condition. The engine does not detect this race condition, so it can produce wrong results without an error.
>
> To avoid the race condition, do one of the following:
>
> - Pass every [ticking table](../../../conceptual/table-types.md) that the `tableGenerator` reads as one of the `sourceTables`.
> - Derive any other tables inside the `tableGenerator` on every run, and create them under a [`LivenessScope`](../../engine/LivenessScope.md). This works only if nothing else holds the result of an identical operation. If something does, pass that table as one of the `sourceTables` instead.

</Param>
<Param name="spec" type="FunctionGeneratedTableSpec">

A [`FunctionGeneratedTableSpec`](/core/javadoc/io/deephaven/engine/table/impl/util/FunctionGeneratedTableSpec.html) describing how the table is generated and refreshed. Build it with the `FunctionGeneratedTableSpec.builder` method and the options listed in [`FunctionGeneratedTableSpec` options](#functiongeneratedtablespec-options).

</Param>
</ParamTable>

### `FunctionGeneratedTableSpec` options

The [`FunctionGeneratedTableSpec` builder](/core/javadoc/io/deephaven/engine/table/impl/util/FunctionGeneratedTableSpec.Builder.html) accepts the following options. For details, see [Control the result with `FunctionGeneratedTableSpec`](../../../how-to-guides/function-generated-tables.md#control-the-result-with-functiongeneratedtablespec).

- [`tableSupplier`](/core/javadoc/io/deephaven/engine/table/impl/util/FunctionGeneratedTableSpec.Builder.html): Takes the `tableGenerator`. Set exactly one of `tableSupplier` and `retainingLastTableSupplier`, or `build` throws an `IllegalArgumentException`.
- [`retainingLastTableSupplier`](/core/javadoc/io/deephaven/engine/table/impl/util/FunctionGeneratedTableSpec.Builder.html): Takes a `Supplier<Optional<Table>>` in place of the `tableGenerator`. The supplier can return an empty `Optional` to skip a refresh. When it skips, a non-blink result keeps its previous rows and sends no update, and a blink result becomes empty. If it skips on the first invocation, the spec must supply a `tableDefinition`.
- [`refreshInterval`](/core/javadoc/io/deephaven/engine/table/impl/util/FunctionGeneratedTableSpec.Builder.html): Sets a `Duration` at which the `tableGenerator` re-runs, like `refreshIntervalMs`. The interval must be between one millisecond and `Integer.MAX_VALUE` milliseconds, so `build` throws an `IllegalArgumentException` for a zero or negative interval instead of producing a static result. `refreshInterval` cannot be combined with `addDependencies`.
- [`addDependencies`](/core/javadoc/io/deephaven/engine/table/impl/util/FunctionGeneratedTableSpec.Builder.html) (or `addAllDependencies`, which takes an `Iterable` of tables): Adds [ticking tables](../../../conceptual/table-types.md) that trigger a re-run when they tick, like `sourceTables`. As with `sourceTables`, a static table throws an `IllegalArgumentException`. It cannot be combined with `refreshInterval`.
- [`tableDefinition`](/core/javadoc/io/deephaven/engine/table/impl/util/FunctionGeneratedTableSpec.Builder.html): Sets the result's columns, their types, and their order. When it is set, every generated table must be compatible with it.
- [`copyData`](/core/javadoc/io/deephaven/engine/table/impl/util/FunctionGeneratedTableSpec.Builder.html): Sets whether the result copies the generated data. Defaults to `true`.
  - With `copyData(true)`, `create` copies the data into the result's own [`ColumnSource`s](../../../conceptual/table-update-model.md#describing-table-updates), and the result uses a flat, contiguous [`RowSet`](../../../conceptual/table-update-model.md#describing-table-updates).
  - With `copyData(false)`, the result uses the generated table's [`ColumnSource`s](../../../conceptual/table-update-model.md#describing-table-updates) and [`RowSet`](../../../conceptual/table-update-model.md#describing-table-updates) directly. If the generated table is a [ticking table](../../../conceptual/table-types.md), each of its [`ColumnSource`s](../../../conceptual/table-update-model.md#describing-table-updates) must be immutable, meaning its values never change after they are written.
  - If the first generated table breaks that rule, `create` throws an `IllegalArgumentException`. If a later one breaks it, the result table fails with that error.

  See [Copy data or delegate to the generated table](../../../how-to-guides/function-generated-tables.md#copy-data-or-delegate-to-the-generated-table).
- [`blinkTable`](/core/javadoc/io/deephaven/engine/table/impl/util/FunctionGeneratedTableSpec.Builder.html): Makes the result a [blink table](../../../conceptual/table-types.md#specialization-3-blink) when set to `true`. A [blink table](../../../conceptual/table-types.md#specialization-3-blink) keeps only the rows generated during the current [update cycle](../../../conceptual/table-update-model.md). A blink result requires `refreshInterval` or dependencies. Without either, `build` throws an `IllegalArgumentException`.

## Returns

A table generated by the `tableGenerator` function. The result ticks only when the call supplies one of these refresh triggers:

- One or more `sourceTables`.
- A positive `refreshIntervalMs`.
- A `spec` with dependencies (`addDependencies` or `addAllDependencies`) or a `refreshInterval`.

Without a trigger, the `tableGenerator` runs once and the result is static.

Each generated table replaces the result in full. Each [table update](../../../conceptual/table-update-model.md):

- Removes all previous rows and adds all newly generated rows.
- Contains no modified rows and no shifts, even when the generated data is unchanged.

When both the previous result and the new table are empty, the result sends no update.

## Examples

Each example captures the console's [execution context](../../../conceptual/execution-context.md) with `defaultCtx = ExecutionContext.getContext()` and opens it inside the `tableGenerator` before running [table operations](../../../conceptual/table-operations-overview.md), as described under [Parameters](#parameters).

The following example defines a `tableGenerator` function and re-runs it about every 2000 ms.

```groovy ticking-table order=null
import io.deephaven.engine.context.ExecutionContext
import io.deephaven.util.SafeCloseable
import io.deephaven.engine.table.impl.util.FunctionGeneratedTableFactory

// capture the current execution context
defaultCtx = ExecutionContext.getContext()

// define tableGenerator function
tableGenerator = { ->
    try (SafeCloseable ignored = defaultCtx.open()) {
        return emptyTable(5).update("X = randomInt(0, 10)", "Y = randomDouble(0.0, 100.0)")
    }
}

// create a function-generated table that re-runs tableGenerator about every 2000 ms
result = FunctionGeneratedTableFactory.create(tableGenerator, 2000)
```

If the `tableGenerator` function reads from one or more [ticking tables](../../../conceptual/table-types.md), pass those tables as `sourceTables` so that the `tableGenerator` re-runs when they tick. In the following example, the `tableGenerator` creates one row for each row of the [time table](../../../how-to-guides/time-table.md) `timeTable1`. Each time `timeTable1` ticks, the `tableGenerator` re-runs and replaces the result with a newly generated table that has as many rows as `timeTable1`.

```groovy ticking-table order=null
import io.deephaven.engine.context.ExecutionContext
import io.deephaven.util.SafeCloseable
import io.deephaven.engine.table.impl.util.FunctionGeneratedTableFactory

defaultCtx = ExecutionContext.getContext()

timeTable1 = timeTable("PT1S")

tableGenerator = { ->
    try (SafeCloseable ignored = defaultCtx.open()) {
        return emptyTable(timeTable1.size()).update("X = randomInt(0, 10)", "Y = randomDouble(0.0, 100.0)")
    }
}

result = FunctionGeneratedTableFactory.create(tableGenerator, timeTable1)
```

The following example passes a [`FunctionGeneratedTableSpec`](/core/javadoc/io/deephaven/engine/table/impl/util/FunctionGeneratedTableSpec.html) that re-runs the `tableGenerator` about every 2 seconds and presents the result as a [blink table](../../../conceptual/table-types.md#specialization-3-blink). The result holds only the rows generated in the current [update cycle](../../../conceptual/table-update-model.md), so it is empty between refreshes. For a worked example of each spec option, see [Control the result with `FunctionGeneratedTableSpec`](../../../how-to-guides/function-generated-tables.md#control-the-result-with-functiongeneratedtablespec).

```groovy ticking-table order=null
import io.deephaven.engine.context.ExecutionContext
import io.deephaven.util.SafeCloseable
import io.deephaven.engine.table.impl.util.FunctionGeneratedTableFactory
import io.deephaven.engine.table.impl.util.FunctionGeneratedTableSpec
import java.time.Duration

defaultCtx = ExecutionContext.getContext()

tableGenerator = { ->
    try (SafeCloseable ignored = defaultCtx.open()) {
        return emptyTable(5).update("X = randomInt(0, 10)", "Y = randomDouble(0.0, 100.0)")
    }
}

spec = FunctionGeneratedTableSpec.builder()
    .tableSupplier(tableGenerator)
    .refreshInterval(Duration.ofSeconds(2))
    .blinkTable(true)
    .build()

result = FunctionGeneratedTableFactory.create(spec)
```

## Related documentation

- [Deephaven's live directed acyclic graph (DAG)](../../../conceptual/dag.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [Execution Context](../../../conceptual/execution-context.md)
- [Incremental update model](../../../conceptual/table-update-model.md)
- [Query table configuration](../../../conceptual/query-table-configuration.md)
- [Table operations overview](../../../conceptual/table-operations-overview.md)
- [Create a time table](../../../how-to-guides/time-table.md)
- [Generate tables with Groovy functions](../../../how-to-guides/function-generated-tables.md)
- [Query scope](../../../how-to-guides/query-scope.md)
- [`emptyTable`](./emptyTable.md)
- [`LivenessScope`](../../engine/LivenessScope.md)
- [`timeTable`](./timeTable.md)
- [`update`](../select/update.md)
- [`FunctionGeneratedTableFactory` Javadoc](/core/javadoc/io/deephaven/engine/table/impl/util/FunctionGeneratedTableFactory.html)
- [`FunctionGeneratedTableSpec` Javadoc](/core/javadoc/io/deephaven/engine/table/impl/util/FunctionGeneratedTableSpec.html)
- [`FunctionGeneratedTableSpec.Builder` Javadoc](/core/javadoc/io/deephaven/engine/table/impl/util/FunctionGeneratedTableSpec.Builder.html)
