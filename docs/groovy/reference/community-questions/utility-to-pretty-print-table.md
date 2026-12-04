---
title: Is there a utility to pretty-print a table to the log?
---

Yes. `TableTools.show(table)` prints the first 10 rows of a table to standard output, which appears in the IDE's [**Log** panel](../../how-to-guides/logs.md#log-panel) and the server log. Pass a row count for more rows, such as `show(table, 100)`. To get the formatted text as a `String` instead, use `TableTools.string(table)` (also defaults to 10 rows).

`TableTools` is statically imported in the Groovy console, so `show` and `string` can be called directly:

```groovy order=:log,t
t = emptyTable(20).update("X = ii")
show(t)
show(t, 20)
```

> [!NOTE]
> These FAQ pages contain answers to questions about Deephaven Community Core that our users have asked in our [Community Slack](/slack). If you have a question that is not in our documentation, [join our Community](/slack) and we'll be happy to help!
