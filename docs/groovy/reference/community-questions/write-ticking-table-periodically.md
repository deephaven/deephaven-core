---
title: How can I periodically write a ticking table to disk?
---

Use a background thread or a [table listener](../../how-to-guides/table-listeners-groovy.md) to call [`writeCsv`](../data-import-export/CSV/writeCsv.md) on a schedule and write a [ticking table](../../conceptual/table-types.md) to disk. The examples on this page write a CSV file every 30 seconds. Each write replaces the previous file.

## Use a background thread

The following example uses Java's [`ScheduledExecutorService`](https://docs.oracle.com/en/java/javase/17/docs/api/java.base/java/util/concurrent/ScheduledExecutorService.html) to run a closure in the background:

```groovy skip-test
import static io.deephaven.csv.CsvTools.writeCsv

import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

// The ticking table to write to disk
myData = timeTable("PT0.2s").update("X = i", "Y = randomDouble(0, 100)")

writeToDisk = { ->
    try {
        writeCsv(myData.snapshot(), "/data/my_data.csv")
    } catch (Exception e) {
        // An uncaught exception cancels all later writes
        e.printStackTrace()
    }
}

// Write the table every 30 seconds
scheduler = Executors.newSingleThreadScheduledExecutor()
scheduler.scheduleAtFixedRate(writeToDisk as Runnable, 30, 30, TimeUnit.SECONDS)
```

The example writes a [`snapshot`](../table-operations/snapshot/snapshot.md) of the table. A snapshot is a static copy, so the table can't change while the file is being written. `myData` keeps every row, so each file is larger than the last.

To stop writing, run `scheduler.shutdown()`.

## Use a time table and a listener

You can also let Deephaven do the scheduling. Create a [time table](../../how-to-guides/time-table.md) that ticks every 30 seconds, and write the file from a listener on that table.

The following example writes a [ring table](../../how-to-guides/ring-table.md), which keeps only the most recent 1000 rows. Its parent is a [blink table](../../conceptual/table-types.md#specialization-3-blink), so neither memory use nor the file grows without limit.

```groovy skip-test
import static io.deephaven.csv.CsvTools.writeCsv

import io.deephaven.engine.table.TableUpdate
import io.deephaven.engine.table.impl.InstrumentedTableUpdateListenerAdapter
import io.deephaven.engine.table.impl.sources.ring.RingTableTools

// The ticking table to write to disk
myData = timeTableBuilder().period("PT0.2s").blinkTable(true).build().update(
    "X = randomDouble(0, 100)",
    "Y = randomInt(-100, 100)",
    "Z = randomBool()"
)
myDataRing = RingTableTools.of(myData, 1000)

// The table that triggers each write
writeTrigger = timeTable("PT30s")

// The anonymous listener class below cannot read script variables, so copy the table into a local variable
def tableToWrite = myDataRing

listener = new InstrumentedTableUpdateListenerAdapter("Write to disk", writeTrigger, false) {
    @Override
    boolean canExecute(long step) {
        // Wait until the ring table has finished processing the current update cycle
        return super.canExecute(step) && tableToWrite.satisfied(step)
    }

    @Override
    void onUpdate(TableUpdate upstream) {
        writeCsv(tableToWrite, "/data/my_data_ring.csv")
    }
}

writeTrigger.addUpdateListener(listener)
```

The `canExecute` override makes the listener wait until `myDataRing` is up to date for the current update cycle, so the listener can read it safely. See [Dependent tables](../../how-to-guides/table-listeners-groovy.md#dependent-tables).

If a write fails, the listener stops. To keep writing after an error, catch the exception in `onUpdate`. To stop writing, run `writeTrigger.removeUpdateListener(listener)`.

The listener runs as part of the [update cycle](../../conceptual/table-update-model.md), so a slow write delays updates to other tables. If your table is large, use a background thread instead.

> [!NOTE]
> These FAQ pages contain answers to questions about Deephaven Community Core that our users have asked in our [Community Slack](/slack). If you have a question that is not in our documentation, [join our Community](/slack) and we'll be happy to help!
