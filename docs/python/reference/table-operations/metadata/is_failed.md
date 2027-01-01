---
title: is_failed
---

The `is_failed` property returns a boolean value that is `True` if the table is in a failure state, or `False` if the table is healthy.

A [refreshing](../../../conceptual/table-types.md#standard-streaming-tables) table enters a failure state when an error occurs while it processes an update, such as an exception thrown by a formula. The failure propagates to the tables derived from it. A failed table no longer updates.

## Syntax

```python syntax
source.is_failed -> bool
```

## Parameters

This property takes no arguments. Access it without parentheses.

## Returns

A boolean value that is `True` if the table is in a failure state or `False` if the table is healthy.

## Example

The following example creates a [time table](../create/timeTable.md) and uses [`update`](../select/update.md) to derive a table from it. A formula in the derived table fails with a `NullPointerException` when the third row arrives. Because the table fails only after that row arrives, a [`threading.Timer`](https://docs.python.org/3/library/threading.html#timer-objects) waits five seconds before it prints the failure status of both tables.

```python skip-test
from deephaven import time_table
from threading import Timer

tt = time_table("PT1S")
failing_table = tt.update(
    [
        "X = ii",
        "Y = ii > 1 ? null : `a` + Long.toString(X)",
        "Lower = Y.toLowerCase()",
    ]
)


def print_status():
    print(tt.is_failed)
    print(failing_table.is_failed)


Timer(5, print_status).start()
```

After five seconds, this prints `False` for `tt` and `True` for `failing_table`. On the third row, `Y` is null, so evaluating `Lower` fails. Only `failing_table` enters a failure state. The source table `tt` is unaffected.

## Related documentation

- [Table types](../../../conceptual/table-types.md)
- [Access table metadata](../../../how-to-guides/metadata.md#is_failed)
- [`time_table`](../create/timeTable.md)
- [`update`](../select/update.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.is_failed)
