---
title: garbage_collect
---

The `garbage_collect` function runs a full Python garbage collection, then requests that the JVM run its garbage collector twice. It requests two JVM collections because Python and Java objects in Deephaven can hold references to each other.

> [!NOTE]
> Since there is no way to force the Java garbage collector to run, the effect of calling this function is non-deterministic.

## Syntax

```python syntax
garbage_collect()
```

## Parameters

This function takes no arguments.

## Returns

`None`. Raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) if garbage collection cannot be initiated.

## When to use

The JVM runs its garbage collector on its own when it needs space, so `garbage_collect` is not required for Deephaven to free memory. Call `garbage_collect` to request that unused memory be reclaimed now instead of when the JVM next needs space — for example, before measuring how much memory the remaining objects use. It can also help when table columns that hold Python objects are not being freed, as described in [The Python-Java boundary](../conceptual/python-java-boundary.md#memory-considerations). [When to run garbage collection](../how-to-guides/performance/garbage-collection.md#when-to-run-garbage-collection) also explains when a [liveness scope](../conceptual/liveness-scope-concept.md) is a better choice.

Running garbage collection has overhead. It uses CPU time, and a full JVM collection can pause other processing while it runs.

## Example

The following example creates a table, deletes the only reference to it, and then calls `garbage_collect` to request that the JVM reclaim the unused memory.

```python order=null
from deephaven import empty_table, garbage_collect

t = empty_table(1_000_000).update("X = sqrt(i)")
del t

garbage_collect()
```

[How to run full garbage collection](../how-to-guides/performance/garbage-collection.md) shows an example that prints JVM memory use before and after garbage collection.

## Related documentation

- [The Python-Java boundary](../conceptual/python-java-boundary.md)
- [How to run full garbage collection](../how-to-guides/performance/garbage-collection.md)
- [How does memory work in the JVM?](./community-questions/memory-jvm.md)
- [`empty_table`](./table-operations/create/emptyTable.md)
- [`update`](./table-operations/select/update.md)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [`garbage_collect` Pydoc](/core/pydoc/code/deephaven.html#deephaven.garbage_collect)
