---
title: isFailed
---

The `isFailed` method returns a boolean value that is `true` if the table is in a failure state or `false` if the table is healthy.

A [refreshing](../../../conceptual/table-types.md#standard-streaming-tables) table enters a failure state when an error occurs while it processes an update, such as an exception thrown by a formula. The failure propagates to the tables derived from it. A failed table no longer updates.

## Syntax

```groovy syntax
source.isFailed()
```

## Parameters

This method takes no arguments.

## Returns

A boolean value that is `true` if the table is in a failure state or `false` if the table is healthy.

## Example

This example creates a [time table](../create/timeTable.md) and uses [`update`](../select/update.md) to derive a table from it. A formula in the derived table fails with a `NullPointerException` when the third row arrives. Because the table fails only after that row arrives, a `Timer` waits five seconds before it prints the failure status of both tables.

```groovy skip-test
import java.util.Timer

tt = timeTable("PT1S")
failingTable = tt.update("X = ii", "Y = ii > 1 ? null : `a` + Long.toString(X)", "Lower = Y.toLowerCase()")

def statusTimer = new Timer(true)
statusTimer.runAfter(5000) {
    println tt.isFailed()
    println failingTable.isFailed()
}
```

After five seconds, this prints `false` for `tt` and `true` for `failingTable`. On the third row, `Y` is null, so evaluating `Lower` fails. Only `failingTable` enters a failure state. The source table `tt` is unaffected.

## Related documentation

- [Table types](../../../conceptual/table-types.md)
- [Access table metadata](../../../how-to-guides/metadata.md#isfailed)
- [`timeTable`](../create/timeTable.md)
- [`update`](../select/update.md)
- [Python `is_failed`](/core/docs/reference/table-operations/metadata/is_failed/)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html#isFailed())
