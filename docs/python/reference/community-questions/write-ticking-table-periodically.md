---
title: How can I periodically write a ticking table to disk?
---

Use a background thread or a [table listener](../../how-to-guides/table-listeners-python.md) to call [`write_csv`](../data-import-export/CSV/writeCsv.md) on a schedule and write a [ticking table](../../conceptual/table-types.md) to disk. The examples on this page write a CSV file every 30 seconds. Each write replaces the previous file.

## Use a background thread

The following example uses Python's [`threading`](https://docs.python.org/3/library/threading.html) module to run a function in the background:

```python skip-test
import threading
import traceback

from deephaven import time_table, write_csv

# The ticking table to write to disk
my_data = time_table("PT0.2s").update(["X = i", "Y = randomDouble(0, 100)"])

stop_writing = threading.Event()


# Write the table every `delay` seconds until `stop_writing` is set
def write_periodically(delay):
    while not stop_writing.wait(delay):
        try:
            write_csv(my_data.snapshot(), "/data/my_data.csv")
        except Exception:
            # Print the error and try again after the next delay
            traceback.print_exc()


writer = threading.Thread(target=write_periodically, args=(30,), daemon=True)
writer.start()
```

The example writes a [`snapshot`](../table-operations/snapshot/snapshot.md) of the table. A snapshot is a static copy, so the table can't change while the file is being written. `my_data` keeps every row, so each file is larger than the last.

To stop writing, run `stop_writing.set()`.

## Use a time table and a listener

You can also let Deephaven do the scheduling. Create a [time table](../../how-to-guides/time-table.md) that ticks every 30 seconds, and write the file from a listener on that table.

The following example writes a [ring table](../../how-to-guides/ring-table.md), which keeps only the most recent 1000 rows. Its parent is a [blink table](../../conceptual/table-types.md#specialization-3-blink), so neither memory use nor the file grows without limit.

```python skip-test
from deephaven import ring_table, time_table, write_csv
from deephaven.table_listener import listen

# The ticking table to write to disk
my_data = time_table("PT0.2s", blink_table=True).update(
    ["X = randomDouble(0, 100)", "Y = randomInt(-100, 100)", "Z = randomBool()"]
)
my_data_ring = ring_table(parent=my_data, capacity=1000)

# The table that triggers each write
write_trigger = time_table("PT30s")


def write_to_disk(update, is_replay):
    write_csv(my_data_ring, "/data/my_data_ring.csv")


handle = listen(write_trigger, write_to_disk, dependencies=my_data_ring)
```

The `dependencies` argument makes the listener wait until `my_data_ring` is up to date for the current update cycle, so the listener can read it safely. See [Dependent tables](../../how-to-guides/table-listeners-python.md#dependent-tables).

If a write fails, Deephaven prints the error and the listener stops. To keep writing after an error, catch the exception in `write_to_disk`. To stop writing, run `handle.stop()`.

The listener runs as part of the [update cycle](../../conceptual/table-update-model.md), so a slow write delays updates to other tables. If your table is large, use a background thread instead.

> [!NOTE]
> These FAQ pages contain answers to questions about Deephaven Community Core that our users have asked in our [Community Slack](/slack). If you have a question that is not in our documentation, [join our Community](/slack) and we'll be happy to help!
