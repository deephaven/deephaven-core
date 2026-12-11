---
title: Why do I have to drop the blink attribute and re-add it to create a partitioned blink table?
---

<em>I can create a partitioned blink table, but why do I have to drop the blink attribute and re-add it to do so?</em>

<p></p>

Aggregations on [blink tables](../../conceptual/table-types.md#specialization-3-blink) behave as though every row ever processed is still available. For example, [`lastBy`](../table-operations/group-and-aggregate/lastBy.md) returns the last row for each group considering all rows ever processed since the operation was created, not just the current update cycle. Some operations cannot deliver this guarantee. [`groupBy`](../table-operations/group-and-aggregate/groupBy.md) and [`partitionBy`](../table-operations/group-and-aggregate/partitionBy.md) are therefore not allowed on blink tables, and neither are [rollup tables](../table-operations/create/rollup.md) that include constituent rows (`includeConstituents = true`). A [`partitionBy`](../table-operations/group-and-aggregate/partitionBy.md) result holds one constituent table per key.

To get around these restrictions, you can use [`removeBlink`](../table-operations/create/remove-blink.md) to opt out of the full-history aggregation behavior. Then, you can use [`partitionBy`](../table-operations/group-and-aggregate/partitionBy.md) to get a result with constituent tables that will blink in and out of existence. The [`transform`](../table-operations/partitioned-tables/transform.md) call then adds the blink attribute back to each constituent, so downstream operations treat each constituent as a blink table.

```groovy order=null
import io.deephaven.engine.table.impl.TimeTable
import io.deephaven.engine.table.Table

builder = new TimeTable.Builder().period("PT0.1s").blinkTable(true)

tBlink = builder.build().update("X = ii", "Group = ii % 2 == 0 ? `A` : `B`")

partitionedBlinkTable = tBlink
    .removeBlink()
    .partitionBy("Group")
    .transform(t -> t.withAttributes(Map.of(Table.BLINK_TABLE_ATTRIBUTE, true)))
```

![t_blink](../../assets/reference/t_blink.png)

> [!NOTE]
> These FAQ pages contain answers to questions about Deephaven Community Core that our users have asked in our [Community Slack](/slack). If you have a question that is not in our documentation, [join our Community](/slack) and we'll be happy to help!
