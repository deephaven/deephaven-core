---
title: How do I automatically execute Python code based on a Deephaven table column value?
---

<em>Can I automatically execute Python code when incoming data in a ticking table meets certain criteria?</em>

<p></p>

Yes. This is common in algorithmic trading, and you can do it in two ways. Use [`where`](../table-operations/filter/where.md) and [`update`](../table-operations/select/update.md) when you want a live result table of matching rows — on an append-only source like [`time_table`](../table-operations/create/timeTable.md), qualifying rows accumulate as a running record. Use a [table listener](../../how-to-guides/table-listeners-python.md) when you need to trigger an external action (such as sending an alert or writing to a file) rather than produce a result table.

The first approach uses [`where`](../table-operations/filter/where.md) and [`update`](../table-operations/select/update.md). The following example prints to the console when new data in the `X` column is greater than 0.5:

```python ticking-table order=events,t
from deephaven import time_table

t = time_table("PT00:00:01").update("X = random()")


def do_something(x) -> bool:
    print(f"Doing something: {x}")
    return True


events = t.where("X > 0.5").update("DidIt = do_something(X)")
```

The second approach uses a [table listener](../../how-to-guides/table-listeners-python.md). Deephaven calls the listener function every time the table changes. Inside the function, you can check the new data against any criteria, such as a value being in a certain range or a string containing a particular substring.

The listener function receives a [`TableUpdate`](/core/pydoc/code/deephaven.table_listener.html#deephaven.table_listener.TableUpdate) object, which describes the added, removed, and modified rows. Its [`added`](/core/pydoc/code/deephaven.table_listener.html#deephaven.table_listener.TableUpdate.added) method returns a dictionary that maps each column name to a NumPy array of the newly added values.

The following example uses [`listen`](/core/pydoc/code/deephaven.table_listener.html#deephaven.table_listener.listen) to print `Doing stuff` any time a new value in the `X` column of our table is greater than 0.5:

```python ticking-table order=t
from deephaven import time_table
from deephaven.table_listener import listen


t = time_table("PT00:00:01").update("X = random()")


def my_table_listener(update, is_replay):
    added = update.added()["X"]
    for x in added:
        if x > 0.5:
            print("Doing stuff")


my_table_handler = listen(t, my_table_listener)
```

> [!NOTE]
> These FAQ pages contain answers to questions about Deephaven Community Core that our users have asked in our [Community Slack](/slack). If you have a question that is not in our documentation, [join our Community](/slack) and we'll be happy to help!
