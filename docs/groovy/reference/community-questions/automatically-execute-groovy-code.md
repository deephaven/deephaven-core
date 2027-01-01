---
title: How do I automatically execute Groovy code based on a Deephaven table column value?
---

<em>Can I automatically execute Groovy code when incoming data in a ticking table meets certain criteria?</em>

<p></p>

Yes. This is common in algorithmic trading, and you can do it in two ways. Use [`where`](../table-operations/filter/where.md) and [`update`](../table-operations/select/update.md) when you want a live result table of matching rows — on an append-only source like [`timeTable`](../table-operations/create/timeTable.md), qualifying rows accumulate as a running record. Use a [table listener](../../how-to-guides/table-listeners-groovy.md) when you need to trigger an external action (such as sending an alert or writing to a file) rather than produce a result table.

The first approach uses [`where`](../table-operations/filter/where.md) and [`update`](../table-operations/select/update.md). The following example creates a [`timeTable`](../table-operations/create/timeTable.md) and prints to the console when new data in the `X` column is greater than 0.5:

```groovy ticking-table order=events,t
t = timeTable("PT00:00:01").update("X = random()")

doSomething = { x ->
    println "Doing something: ${x}"
    return true
}

events = t.where("X > 0.5").update("DidIt = doSomething(X)")
```

The second approach uses a [table listener](../../how-to-guides/table-listeners-groovy.md). Table listeners watch ticking tables for new data and can trigger external actions, such as Groovy code, when the table updates. The listener's `onUpdate` method receives a [`TableUpdate`](/core/javadoc/io/deephaven/engine/table/TableUpdate.html). Iterate over its [`added`](/core/javadoc/io/deephaven/engine/table/TableUpdate.html#added()) row keys and read each value from the table's column source.

The following example uses an [`InstrumentedTableUpdateListenerAdapter`](/core/javadoc/io/deephaven/engine/table/impl/InstrumentedTableUpdateListenerAdapter.html) to print `Doing stuff` any time a new value in the `X` column of our table is greater than 0.5:

```groovy ticking-table order=t
import io.deephaven.engine.table.TableUpdate
import io.deephaven.engine.table.impl.InstrumentedTableUpdateListenerAdapter

t = timeTable("PT00:00:01").update("X = random()")

myTableListener = new InstrumentedTableUpdateListenerAdapter(t, false) {

    @Override
    public void onUpdate(TableUpdate upstream) {
        def iter = upstream.added().iterator()
        println "New rows in t"
        // `source` is the table this listener listens to
        def colSrc = source.getColumnSource("X")

        while (iter.hasNext()) {
            def rowKey = iter.next()
            def xData = colSrc.getDouble(rowKey)

            if (xData > 0.5) {
                println "Doing stuff"
            }
        }
    }
}

t.addUpdateListener(myTableListener)
```

> [!NOTE]
> These FAQ pages contain answers to questions about Deephaven Community Core that our users have asked in our [Community Slack](/slack). If you have a question that is not in our documentation, [join our Community](/slack) and we'll be happy to help!
