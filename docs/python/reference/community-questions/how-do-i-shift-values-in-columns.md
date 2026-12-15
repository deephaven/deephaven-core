---
title: How do I shift values in columns?
---

Use the special variables [`i` or `ii`](../query-language/variables/special-variables.md) with the [`_` array suffix and a constant offset](../../how-to-guides/work-with-arrays.md#using-the-underscore-operator), such as `Col_[ii - 1]` (previous row) or `Col_[ii + 1]` (next row). The engine handles this simple constant-offset form on both [static](../../conceptual/table-types.md#static-tables) and [ticking](../../conceptual/table-types.md#standard-streaming-tables) tables. More complex index expressions, such as `Col_[(ii) - 1]`, are only safe on static and blink tables; for those on refreshing tables, use [`update_by`](../table-operations/update-by-operations/updateBy.md) with [`rolling_group_tick`](../table-operations/update-by-operations/rolling-group-tick.md) or see [Alternatives for refreshing tables](../../how-to-guides/built-in-variables.md#alternatives-for-refreshing-tables).

For example:

```python order=source,result
from deephaven import empty_table

source = empty_table(5).update("Col = ii")
result = source.update(["ColPrev = Col_[ii - 1]", "ColNext = Col_[ii + 1]"])
```

The first row of `ColPrev` and the last row of `ColNext` are null because there is no row before the first or after the last.

> [!NOTE]
> These FAQ pages contain answers to questions about Deephaven Community Core that our users have asked in our [Community Slack](/slack). If you have a question that is not in our documentation, [join our Community](/slack) and we'll be happy to help!
