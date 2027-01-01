---
title: How do I create a partitioned blink table?
---

<em>I can create a partitioned blink table, but why do I have to drop the blink attribute and re-add it to do so?</em>

<p></p>

Aggregations on [blink tables](../../conceptual/table-types.md#specialization-3-blink) behave as though every row ever processed is still available. For example, [`last_by`](../table-operations/group-and-aggregate/lastBy.md) returns the last row for each group considering all rows ever processed since the operation was created, not just the current update cycle. Some operations cannot deliver this guarantee. [`group_by`](../table-operations/group-and-aggregate/groupBy.md) and [`partition_by`](../table-operations/group-and-aggregate/partitionBy.md) are therefore not allowed on blink tables, and neither are [rollup tables](../table-operations/create/rollup.md) that include constituent rows (`include_constituents=True`). A [`partition_by`](../table-operations/group-and-aggregate/partitionBy.md) result holds one constituent table per key.

To get around these restrictions, you can use [`remove_blink`](../table-operations/create/remove-blink.md) to opt out of the full-history aggregation behavior. Then, you can use [`partition_by`](../table-operations/group-and-aggregate/partitionBy.md) to get a result with constituent tables that will blink in and out of existence. The [`transform`](../table-operations/partitioned-tables/transform.md) call then adds the blink attribute back to each constituent, so downstream operations treat each constituent as a blink table.

```python ticking-table order=null
from deephaven import time_table
import jpy

j_table = jpy.get_type("io.deephaven.engine.table.Table")

t_blink = time_table("PT0.1s", blink_table=True).update(
    ["X = ii", "Group = ii % 2 == 0 ? `A` : `B`"]
)

partitioned_blink_table = (
    t_blink.remove_blink()
    .partition_by("Group")
    .transform(lambda t: t.with_attributes({j_table.BLINK_TABLE_ATTRIBUTE: True}))
)
```

![A ticking blink table with X and Group columns](../../assets/reference/community-questions/t_blink.png)

> [!NOTE]
> These FAQ pages contain answers to questions about Deephaven Community Core that our users have asked in our [Community Slack](/slack). If you have a question that is not in our documentation, [join our Community](/slack) and we'll be happy to help!
