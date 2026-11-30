---
id: custom-data-sources
title: Can I integrate custom data sources with Deephaven?
---

Yes, you can integrate custom data sources with Deephaven. Deephaven reads common formats such as Parquet, CSV, and Kafka out of the box, and you can also integrate your own data stores to use Deephaven's engine, analytics, and visualization capabilities.

There are three main integration approaches:

- **Static in-memory tables** — Similar to CSV and JDBC imports.
- **Dynamic in-memory tables** — For real-time data feeds like multicast distribution systems.
- **Java interop** — For advanced use cases requiring custom data loading logic via Deephaven's Java classes.

For lazily-loaded on-disk tables such as Apache Parquet files, see [Import Parquet files](../../how-to-guides/data-import-export/parquet-import.md) and [Iceberg](../../how-to-guides/data-import-export/iceberg.md).

## Understanding Deephaven table structure

Each Deephaven table consists of:

- A [`RowSet`](/core/javadoc/io/deephaven/engine/rowset/RowSet.html) — An ordered set of long keys representing valid row addresses.
- Named [`ColumnSources`](/core/javadoc/io/deephaven/engine/table/ColumnSource.html) — A map from column name to `ColumnSource`, which acts as a dictionary from row key to cell value.

In Python, you typically use higher-level APIs like [`new_table`](../table-operations/create/newTable.md), [`table_publisher`](../table-operations/create/TablePublisher.md), or [pandas integration](../../how-to-guides/use-pandas.md) rather than working directly with `RowSet`s and `ColumnSource`s.

## Static in-memory tables

For simple static data sources, use `new_table` to create tables from Python data structures.

Here's an example of creating a static table from custom data:

```python order=custom_table
from deephaven import new_table
from deephaven.column import string_col, double_col, int_col

# Your custom data as Python lists
symbols = ["AAPL", "GOOGL", "MSFT", "AMZN"]
prices = [150.25, 2800.50, 380.75, 3400.00]
volumes = [1000000, 500000, 750000, 600000]

# Create the table
custom_table = new_table(
    [
        string_col("Symbol", symbols),
        double_col("Price", prices),
        int_col("Volume", volumes),
    ]
)
```

The `new_table` function requires explicit column type objects (such as `string_col`, `double_col`) to define each column.

### Alternative: Using pandas

You can also create tables from [pandas DataFrames using `dhpd.to_table`](../../how-to-guides/use-pandas.md):

```python order=custom_table
import pandas as pd
from deephaven import pandas as dhpd

# Create a pandas DataFrame
df = pd.DataFrame(
    {
        "Symbol": ["AAPL", "GOOGL", "MSFT", "AMZN"],
        "Price": [150.25, 2800.50, 380.75, 3400.00],
        "Volume": [1000000, 500000, 750000, 600000],
    }
)

# Convert to Deephaven table
custom_table = dhpd.to_table(df)
```

## Dynamic in-memory tables

Dynamic tables allow you to integrate real-time data feeds. These tables are processed during each Deephaven [update cycle](../../conceptual/table-update-model.md), a periodic pass (targeting once per second by default) in which the engine processes any pending changes and notifies downstream operations.

For most use cases, [`table_publisher`](../table-operations/create/TablePublisher.md) is the recommended way to create dynamic tables in Python. It produces a [blink table](../../conceptual/table-types.md#specialization-3-blink) and exposes an `add` method for publishing data. See the [how-to guide](../../how-to-guides/table-publisher.md) for full details.

```python order=null
from deephaven.stream.table_publisher import table_publisher
from deephaven import dtypes as dht, new_table
from deephaven.column import string_col, double_col

# Create the blink table and its publisher
blink_table, publisher = table_publisher(
    name="Price feed",
    col_defs={"Symbol": dht.string, "Price": dht.double},
)

# Publish data by passing a compatible table to add()
publisher.add(
    new_table([string_col("Symbol", ["AAPL"]), double_col("Price", [150.25])])
)
```

[`DynamicTableWriter`](../table-operations/create/DynamicTableWriter.md) remains available for append-only use cases. Its table keeps every row it receives, while a blink table keeps only the rows added in the current update cycle.

### Using table replayer for time-based data

For replaying historical data or simulating real-time feeds, use [`TableReplayer`](../table-operations/create/Replayer.md):

```python order=replayed_table
from deephaven import new_table
from deephaven.column import string_col, double_col, datetime_col
from deephaven.replay import TableReplayer
from deephaven.time import to_j_instant

# Create source data with timestamps
source_data = new_table(
    [
        string_col("Symbol", ["AAPL", "GOOGL", "MSFT"]),
        double_col("Price", [150.25, 2800.50, 380.75]),
        datetime_col(
            "Timestamp",
            [
                to_j_instant("2024-01-01T09:30:00 ET"),
                to_j_instant("2024-01-01T09:30:01 ET"),
                to_j_instant("2024-01-01T09:30:02 ET"),
            ],
        ),
    ]
)

# Create a replayer that replays data based on timestamps
replayer = TableReplayer(
    to_j_instant("2024-01-01T09:30:00 ET"), to_j_instant("2024-01-01T09:35:00 ET")
)
replayed_table = replayer.add_table(source_data, "Timestamp")
replayer.start()
```

## Advanced: Java interop for custom ColumnSources

For advanced use cases requiring custom data loading logic, you can use jpy to call Deephaven's Java classes directly to create custom [`ColumnSource`](/core/javadoc/io/deephaven/engine/table/ColumnSource.html)s.

> [!WARNING]
> This is an advanced technique requiring knowledge of Deephaven's Java internals. For most use cases, [`new_table`](../table-operations/create/newTable.md), [`table_publisher`](../table-operations/create/TablePublisher.md), or pandas integration are recommended.

```python order=custom_table
import jpy

# Import Java classes
RowSetFactory = jpy.get_type("io.deephaven.engine.rowset.RowSetFactory")
ArrayBackedColumnSource = jpy.get_type(
    "io.deephaven.engine.table.impl.sources.ArrayBackedColumnSource"
)
QueryTable = jpy.get_type("io.deephaven.engine.table.impl.QueryTable")
LinkedHashMap = jpy.get_type("java.util.LinkedHashMap")
String = jpy.get_type("java.lang.String")

# Your custom data as Java arrays
symbols = jpy.array("java.lang.String", ["AAPL", "GOOGL", "MSFT", "AMZN"])
prices = jpy.array("double", [150.25, 2800.50, 380.75, 3400.00])
volumes = jpy.array("int", [1000000, 500000, 750000, 600000])

# Create a TrackingRowSet
row_set = RowSetFactory.flat(len(symbols)).toTracking()

# Create column sources using LinkedHashMap to preserve column order
column_sources = LinkedHashMap()
column_sources.put(
    "Symbol",
    ArrayBackedColumnSource.getMemoryColumnSource(symbols, String.jclass, None),
)
column_sources.put("Price", ArrayBackedColumnSource.getMemoryColumnSource(prices))
column_sources.put("Volume", ArrayBackedColumnSource.getMemoryColumnSource(volumes))

# Create the QueryTable and wrap it as a Python Table
from deephaven.table import Table

custom_table = Table(j_table=QueryTable(row_set, column_sources))
```

## Working with external data sources

### Reading from custom file formats

For custom file formats, read the data into Python structures and use [`new_table`](../table-operations/create/newTable.md):

```python skip-test
import struct
from deephaven import new_table
from deephaven.column import double_col


def read_custom_binary_file(filepath):
    """Example: Read doubles from a custom binary format"""
    values = []
    with open(filepath, "rb") as f:
        while True:
            chunk = f.read(8)  # Read 8 bytes for a double
            if not chunk:
                break
            values.append(struct.unpack("d", chunk)[0])
    return values


# Read data and create table
data = read_custom_binary_file("data.bin")
custom_table = new_table([double_col("Value", data)])
```

### Streaming data from APIs

For streaming data from external APIs, use [`table_publisher`](../table-operations/create/TablePublisher.md) with a background thread:

```python skip-test
import threading
import time
from deephaven.stream.table_publisher import table_publisher
from deephaven import dtypes as dht, new_table
from deephaven.column import string_col, double_col

blink_table, publisher = table_publisher(
    name="Streaming feed",
    col_defs={"Symbol": dht.string, "Price": dht.double},
)


def fetch_and_publish():
    """Background thread that fetches data from an API"""
    while True:
        # Fetch data from your API
        # data = fetch_from_api()

        # Build a compatible table and publish it
        # publisher.add(new_table([string_col("Symbol", [data["symbol"]]), double_col("Price", [data["price"]])]))

        time.sleep(1)  # Poll interval


# Start background thread
thread = threading.Thread(target=fetch_and_publish, daemon=True)
thread.start()
```

## Related documentation

- [Deephaven Core Javadoc](https://deephaven.io/core/javadoc/)
- [`DynamicTableWriter`](../table-operations/create/DynamicTableWriter.md)
- [Iceberg](../../how-to-guides/data-import-export/iceberg.md)
- [Import Parquet files](../../how-to-guides/data-import-export/parquet-import.md)
- [`new_table`](../table-operations/create/newTable.md)
- [Table types](../../conceptual/table-types.md)
- [`table_publisher`](../table-operations/create/TablePublisher.md)
- [`TableReplayer`](../table-operations/create/Replayer.md)
- [Table update model](../../conceptual/table-update-model.md)
- [Use pandas](../../how-to-guides/use-pandas.md)
- [Write data to a real-time table](../../how-to-guides/table-publisher.md)

> [!NOTE]
> These FAQ pages contain answers to questions about Deephaven Community Core that our users have asked in our [Community Slack](/slack). If you have a question that is not in our documentation, [join our Community](/slack) and we'll be happy to help!
