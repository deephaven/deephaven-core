---
title: "How can I construct a ring table of the first row of the last N update cycles of a blink table?"
---

_I have a blink table, from which I want to extract the first row of the last N blinks into a separate ring table. How can I do that?_

Filter the [blink table](../../conceptual/table-types.md#specialization-3-blink) down to its first row, then create a [ring table](../../how-to-guides/ring-table.md) from the result.

A blink table holds only the rows added in the current [update cycle](../../conceptual/table-update-model.md), so its first row is always the first row of that cycle. The [special variable](../query-language/variables/special-variables.md) `ii` is a row's position in the table, so [`where`](../table-operations/filter/where.md) with the filter `ii == 0` keeps only that row. The filtered table is still a blink table, and [`RingTableTools.of`](../table-operations/create/ringTable.md) keeps its last N rows.

The following example keeps the first row of each of the last 10 update cycles that added rows:

```groovy ticking-table order=null
import io.deephaven.engine.table.impl.sources.ring.RingTableTools

source = timeTableBuilder().period("PT0.2s").blinkTable(true).build().update("X = (double)ii")

firstRows = source.where("ii == 0")
resultRing = RingTableTools.of(firstRows, 10)
```

![First row of last 10 blinks](../../assets/reference/faq/blink-ring.gif)

The `X` column holds each row's position within its update cycle. It contains only `0` in `resultRing`, which confirms that every row was the first of its cycle.

> [!NOTE]
> These FAQ pages contain answers to questions about Deephaven Community Core that our users have asked in our [Community Slack](/slack). If you have a question that is not in our documentation, [join our Community](/slack) and we'll be happy to help!
