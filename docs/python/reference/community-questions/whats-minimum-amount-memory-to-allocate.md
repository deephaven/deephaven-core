---
title: What's the minimum amount of memory I should allocate to a Deephaven server?
---

We recommend a maximum heap size of at least 4 GB. The heap is the memory that the server's Java Virtual Machine (JVM) uses for objects, including the data in in-memory tables.

To set it, pass the JVM option `-Xmx4g`. If you don't set a maximum, the JVM usually defaults to a quarter of the memory available to it, which can be less than 4 GB. [Configure and adjust heap size](../../how-to-guides/heap-size.md) shows where to set the option for each type of installation.

The JVM also uses memory outside the heap. If you limit a container's memory, set the limit higher than the heap size.

Your queries may need more than the minimum. To see how much memory your tables use, see [How can I find out how much memory a table is using?](./find-how-much-memory-a-table-is-using.md)

> [!NOTE]
> These FAQ pages contain answers to questions about Deephaven Community Core that our users have asked in our [Community Slack](/slack). If you have a question that is not in our documentation, [join our Community](/slack) and we'll be happy to help!
