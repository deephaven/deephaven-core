---
title: Selectable
---

A [`Selectable`](/core/javadoc/io/deephaven/api/Selectable.html) is a column definition: a formula such as `NewColumn = ExistingColumn * 2`, optionally with concurrency controls attached. [`select`](../../table-operations/select/select.md) and [`update`](../../table-operations/select/update.md) accept it in place of a [formula string](../../../how-to-guides/formulas.md), and so do [`view`](../../table-operations/select/view.md), [`updateView`](../../table-operations/select/update-view.md), and [`lazyUpdate`](../../table-operations/select/lazy-update.md), with the [restrictions](#table-operations-that-accept-a-selectable) below.

## When to use a Selectable

Most formulas need no `Selectable` object. A [formula string](../../../how-to-guides/formulas.md) is enough unless the formula depends on row order, changes state that is not thread-safe, or must wait for another column's side effects. In those cases, create a `Selectable` and add the control that fits:

- [`withSerial`](./ConcurrencyControl.md#withserial): the column never runs concurrently with itself, and it evaluates its rows one at a time in row set order. [On a ticking table](./ConcurrencyControl.md#withserial), each update processes modified rows before added rows. Use it for an unsynchronized counter or for file writes.
- [Barriers](./Barrier.md): one column finishes before another starts. A Barrier does not stop a column's own rows from running in [parallel](../../../conceptual/query-engine/parallelization.md).

When one column writes shared state that another reads, declare a Barrier on the writer and respect it on the reader. Also mark the writer serial unless its updates are thread-safe.

## Create a Selectable

[`Selectable.parse`](/core/javadoc/io/deephaven/api/Selectable.html) takes one complete column assignment, such as `"Y = X * 2"`. [`Selectable.of`](/core/javadoc/io/deephaven/api/Selectable.html) takes the column name and the expression separately. [`Selectable.from`](/core/javadoc/io/deephaven/api/Selectable.html) creates several from multiple strings.

### From a formula string

```groovy order=source,result
import io.deephaven.api.Selectable

source = emptyTable(5).update("ExistingColumn = i")

col = Selectable.parse("NewColumn = ExistingColumn * 2")
result = source.update([col])
```

### From a column name and expression

[`Selectable.of`](/core/javadoc/io/deephaven/api/Selectable.html) takes a [`ColumnName`](/core/javadoc/io/deephaven/api/ColumnName.html) and an [`Expression`](/core/javadoc/io/deephaven/api/expression/Expression.html), such as a [`RawString`](/core/javadoc/io/deephaven/api/RawString.html). Use it when your code holds the two separately.

```groovy order=source,result
import io.deephaven.api.Selectable
import io.deephaven.api.ColumnName
import io.deephaven.api.RawString

source = emptyTable(5).update("ExistingColumn = i")

col = Selectable.of(ColumnName.of("NewColumn"), RawString.of("ExistingColumn * 2"))
result = source.update([col])
```

> [!WARNING]
> Deephaven compiles the expression as query code, and neither [`Selectable.of`](/core/javadoc/io/deephaven/api/Selectable.html) nor [`Selectable.parse`](/core/javadoc/io/deephaven/api/Selectable.html) checks it. Do not build expressions from untrusted input. Validate or allowlist any external value first.

## Methods

A `Selectable` inherits three methods from [`ConcurrencyControl`](./ConcurrencyControl.md).

### `withSerial`

[`withSerial`](./ConcurrencyControl.md#withserial) returns a serial `Selectable`. Without it, Deephaven can split the rows of a large column across cores. [Parallel processing with `select` and `update`](../../../conceptual/query-table-configuration.md#parallel-processing-with-select-and-update) describes when.

The following example shows the syntax. A 10-row table is too small to be split, so the output would be the same without [`withSerial`](./ConcurrencyControl.md#withserial).

```groovy order=result
import io.deephaven.api.Selectable
import java.util.concurrent.atomic.AtomicInteger

counter = new AtomicInteger(0)

col = Selectable.parse("ID = counter.getAndIncrement()").withSerial()
result = emptyTable(10).update([col])
```

### `withDeclaredBarriers` and `withRespectedBarriers`

A [Barrier](./Barrier.md) is an object shared between columns. Any Java object can be a Barrier. Columns match it by identity, so pass the same instance to both. A `new Object()` guarantees that unrelated Barriers never share an instance:

```groovy syntax
barrier = new Object()
```

[`withDeclaredBarriers`](./ConcurrencyControl.md#withdeclaredbarriers) marks the column that goes first, and [`withRespectedBarriers`](./ConcurrencyControl.md#withrespectedbarriers) marks a column that waits for it. One column declares a given Barrier, and any number can respect it. All of them belong to the same [`select`](../../table-operations/select/select.md) or [`update`](../../table-operations/select/update.md) call, with the declaring column first. For complete examples, see [Barrier](./Barrier.md).

## Table operations that accept a Selectable

[`select`](../../table-operations/select/select.md), [`update`](../../table-operations/select/update.md), [`view`](../../table-operations/select/view.md), [`updateView`](../../table-operations/select/update-view.md), and [`lazyUpdate`](../../table-operations/select/lazy-update.md) accept `Selectable` objects to define columns. [`selectDistinct`](../../table-operations/select/select-distinct.md) also accepts them, to define key columns, and follows the same rules as `view` and `updateView` in the table below.

| Method                                                                   | [`select`](../../table-operations/select/select.md) and [`update`](../../table-operations/select/update.md) | [`view`](../../table-operations/select/view.md) and [`updateView`](../../table-operations/select/update-view.md) | [`lazyUpdate`](../../table-operations/select/lazy-update.md) |
| ------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------ |
| [`withSerial`](./ConcurrencyControl.md#withserial)                       | Honored                                                                                                     | Error by default                                                                                                 | No effect                                                    |
| [`withDeclaredBarriers`](./ConcurrencyControl.md#withdeclaredbarriers)   | Honored                                                                                                     | No effect                                                                                                        | No effect                                                    |
| [`withRespectedBarriers`](./ConcurrencyControl.md#withrespectedbarriers) | Honored                                                                                                     | Error                                                                                                            | No effect                                                    |

The error for [`withSerial`](./ConcurrencyControl.md#withserial) applies while [`QueryTable.statelessSelectByDefault`](../../../conceptual/query-table-configuration.md#stateless-by-default) is `true`, the default. Barrier rules are still checked in all five operations: declare each Barrier once, never on a constant column, and before it is respected.

## Related documentation

- [Parallelization](../../../conceptual/query-engine/parallelization.md)
- [Query table configuration](../../../conceptual/query-table-configuration.md)
- [Formulas](../../../how-to-guides/formulas.md)
- [ConcurrencyControl](./ConcurrencyControl.md)
- [Barrier](./Barrier.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`select`](../../table-operations/select/select.md)
- [`selectDistinct`](../../table-operations/select/select-distinct.md)
- [`update`](../../table-operations/select/update.md)
- [`view`](../../table-operations/select/view.md)
- [`updateView`](../../table-operations/select/update-view.md)
- [`lazyUpdate`](../../table-operations/select/lazy-update.md)
- [Selectable Javadoc](/core/javadoc/io/deephaven/api/Selectable.html)
- [ColumnName Javadoc](/core/javadoc/io/deephaven/api/ColumnName.html)
- [RawString Javadoc](/core/javadoc/io/deephaven/api/RawString.html)
