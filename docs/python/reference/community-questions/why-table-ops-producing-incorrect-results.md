---
title: Why are my table operations producing incorrect results?
---

_My query uses table operations that produce incorrect results. What's going on?_

The most common reason is a non-deterministic formula, such as one that returns a random number or the current time, in a column created with [`view`](../table-operations/select/view.md) or [`update_view`](../table-operations/select/update-view.md).

[`view`](../table-operations/select/view.md) and [`update_view`](../table-operations/select/update-view.md) create _formula columns_. A formula column stores its formula rather than its results, and Deephaven runs the formula each time something reads a value. If the formula is non-deterministic, two reads of the same cell can return different values.

In the following example, `Difference` should always be `1`. It isn't, because each read of `X` generates a new random number:

```python order=result
from deephaven import empty_table

source = empty_table(10).update_view("X = randomInt(0, 10)")
result = source.update(["Y = X + 1", "Difference = Y - X"])
```

To fix this, create the column with [`update`](../table-operations/select/update.md) or [`select`](../table-operations/select/select.md). They calculate each value once and store it in memory, so every later read returns the same value:

```python order=result
from deephaven import empty_table

source = empty_table(10).update("X = randomInt(0, 10)")
result = source.update(["Y = X + 1", "Difference = Y - X"])
```

For help choosing between these operations, see [Store new columns in memory or calculate them on demand](../../how-to-guides/use-select-view-update.md#store-new-columns-in-memory-or-calculate-them-on-demand).

> [!NOTE]
> These FAQ pages contain answers to questions about Deephaven Community Core that our users have asked in our [Community Slack](/slack). If you have a question that is not in our documentation, [join our Community](/slack) and we'll be happy to help!
