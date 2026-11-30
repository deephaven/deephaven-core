---
title: How do I convert a vector column to a primitive array column?
---

_How can I convert a Deephaven vector column to a primitive array column?_

You can convert a [Deephaven vector](../../conceptual/arrays-vs-vectors.md) column to a primitive array column by using the [`array`](../query-language/query-library/auto-imported/basic.md) method in an [`update`](../table-operations/select/update.md) query string. Similarly, the [`vec`](../query-language/query-library/auto-imported/basic.md) method converts a primitive array type back to a Deephaven vector type. The following example groups a column into an [`IntVector`](https://deephaven.io/core/javadoc/io/deephaven/vector/IntVector.html), converts it to an `int[]` with [`array`](../query-language/query-library/auto-imported/basic.md), and converts it back with [`vec`](../query-language/query-library/auto-imported/basic.md):

```python order=t,tm,t1,t1m,t2,t2m
from deephaven import empty_table

# Create a table with an IntVector column
t = empty_table(10).update(["X = i%2", "Y = i"]).group_by("X")
tm = t.meta_table

# Convert the IntVector column to an int[] column with array()
t1 = t.update("YJArray = array(Y)")
t1m = t1.meta_table

# Convert the int[] column to an IntVector column with vec()
t2 = t1.update("YDHVec = vec(YJArray)")
t2m = t2.meta_table
```

[`vec`](../query-language/query-library/auto-imported/basic.md) converts each primitive array type to the corresponding Deephaven vector type, and [`array`](../query-language/query-library/auto-imported/basic.md) converts the other way:

| Primitive array | Deephaven vector |
| --------------- | ---------------- |
| `byte[]`        | `ByteVector`     |
| `char[]`        | `CharVector`     |
| `double[]`      | `DoubleVector`   |
| `float[]`       | `FloatVector`    |
| `int[]`         | `IntVector`      |
| `long[]`        | `LongVector`     |
| `short[]`       | `ShortVector`    |

For object columns such as `String`, use [`arrayObj`](../query-language/query-library/auto-imported/basic.md) to convert an [`ObjectVector`](https://deephaven.io/core/javadoc/io/deephaven/vector/ObjectVector.html) to a Java array and [`vecObj`](../query-language/query-library/auto-imported/basic.md) to convert back.

> [!NOTE]
> These FAQ pages contain answers to questions about Deephaven Community Core that our users have asked in our [Community Slack](/slack). If you have a question that is not in our documentation, [join our Community](/slack) and we'll be happy to help!
