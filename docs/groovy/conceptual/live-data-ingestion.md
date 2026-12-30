---
title: How live data gets into Deephaven
---

A live query starts with a live table: one that changes as new data arrives. Once you have one, everything you build on it stays current, with no polling and no reruns. This guide covers the step before that. How does data from a message broker, your own code, a person at a keyboard, or another server become a live table, and which method fits your data?

Deephaven provides several ways to ingest data, each suited to a different use case. The end result is always the same: a table that takes part in Deephaven's [update cycles](./table-update-model.md). This guide helps you choose a route, explains what kind of table each one gives you, and shows how the data reaches your queries. For step-by-step instructions, follow the links to each route's own guide.

## Choose a route

Start with where your data is now:

| Your situation                                                     | Route                                                 | Table you get                                                                                                                                                                    |
| ------------------------------------------------------------------ | ----------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| My data is in a Kafka topic.                                       | [Consume the topic](#kafka)                           | Your choice of [blink](./table-types.md#specialization-3-blink), [append-only](./table-types.md#specialization-1-append-only), or [ring](./table-types.md#specialization-4-ring) |
| My own code, running on the server, receives or produces the data. | [Table publisher](#table-publisher)                   | [Blink](./table-types.md#specialization-3-blink)                                                                                                                                 |
| People need to type in or edit values.                             | [Input table](#input-tables)                          | [Append-only](./table-types.md#specialization-1-append-only), or keyed so that rows can change                                                                                   |
| An application outside the server has the data.                    | [Input table, through a client](#input-tables)        | Append-only, keyed, or [blink](./table-types.md#specialization-3-blink)                                                                                                          |
| Another Deephaven server already has the table.                    | [Subscribe to it](#another-deephaven-server)          | The same type as the remote table                                                                                                                                                |
| I have historical data and want it to behave like a live feed.     | [Replay it](#replayed-data)                           | A live table that gains rows over time                                                                                                                                           |
| My data is in a database, a REST API, an Iceberg table, or files.  | [Check it on a schedule](#sources-that-do-not-stream) | A live table that changes at each refresh                                                                                                                                        |

The following flow chart turns the table into a series of questions. Follow it down until you answer yes.

<Svg src='../assets/conceptual/live-ingest-routes.svg' style={{height: 'auto', maxWidth: '100%'}} />

## Two directions: Deephaven connects, or your code pushes

The routes fall into two groups, depending on who starts the transfer.

- **Deephaven connects to the source.** You say where the data is, and Deephaven fetches it or subscribes to it. Kafka, remote Deephaven tables, replayed data, and scheduled checks work this way. You don't push rows yourself, although for some scheduled checks you supply the function that fetches the data.
- **Your code pushes rows in.** You create an empty live table and add rows whenever you have them. Table publishers and input tables work this way. You control what is added and when, so this group covers any source that has no built-in connection.

Deephaven connects directly to Kafka topics, other Deephaven servers, Iceberg tables, and directories of Parquet files, and it can replay historical tables. If your data is in one of these, start there. If it's in a database or behind a web API, Deephaven can [check it on a schedule](#sources-that-do-not-stream). Otherwise, push rows yourself. Pushing also makes sense when your code has work to do on the data before it becomes a table.

### Kafka

[`consumeToTable`](../reference/data-import-export/Kafka/consumeToTable.md) subscribes to a Kafka topic and turns each record into a table row. Deephaven reads the topic on its own threads and adds new rows as records arrive. You describe how to decode the records' keys and values, such as JSON, Avro, or Protobuf.

See [Connect to a Kafka stream](../how-to-guides/data-import-export/kafka-stream.md) for working examples, or [A Kafka introduction: basic terms](./kafka-basic-terms.md) if Kafka is new to you.

### Another Deephaven server

If another Deephaven server already has the table you need, you don't have to connect to the original source a second time. Subscribe to the table instead. Deephaven servers exchange live tables over [Barrage](./what-is-barrage.md), which sends the current rows first and then only the changes. The exception is a [blink table](./table-types.md#specialization-3-blink): a subscription starts empty and receives only the rows that arrive after it begins. The result is a local table that updates along with the remote one, and you can [filter](../how-to-guides/use-filters.md), [join](../how-to-guides/joins-exact-relational.md), or [aggregate](./aggregations.md) it like any other.

There are two ways to subscribe:

- [`resolve`](../reference/data-import-export/uri.md) takes a URI that names the remote table. It's the simplest option, but the remote server must allow [anonymous authentication](../how-to-guides/authentication/auth-anon.md). See [Use URIs to share tables](../how-to-guides/use-uris.md).
- A [`BarrageSession`](/core/javadoc/io/deephaven/client/impl/BarrageSession.html) connects with credentials. Its [`subscribe`](/core/javadoc/io/deephaven/client/impl/BarrageSession.html) method returns a [`BarrageSubscription`](/core/javadoc/io/deephaven/client/impl/BarrageSubscription.html). Call `entireTable` on the subscription, then `get` on the result, for the live table. See [Capture remote tables with Barrage](../how-to-guides/capture-tables.md).

This route also lets you split up the work: one server ingests and cleans the data, and others subscribe to the result.

### Replayed data

[`Replayer`](../reference/table-operations/create/Replayer.md) takes a static table with a timestamp column and releases its rows in real time, spaced the way they originally arrived. Use it to develop and test a live query before the live source exists, or to run the same scenario again and again. See [Replay data from static tables](../how-to-guides/replay-data.md).

### Table publisher

A [`TablePublisher`](../reference/table-operations/create/TablePublisher.md) is the general-purpose way to push data from code that runs on the Deephaven server. Your code can read a WebSocket, a message queue, or a sensor, and it adds rows in batches as small tables.

The following example stands in for a sensor feed. A background thread adds one reading per second for a minute:

```groovy ticking-table test-set=1 order=null reset
import io.deephaven.engine.table.ColumnDefinition
import io.deephaven.engine.table.TableDefinition
import io.deephaven.stream.TablePublisher

definition = TableDefinition.of(
    ColumnDefinition.ofString("Sensor"),
    ColumnDefinition.ofDouble("Temp")
)

publisher = TablePublisher.of("Sensor readings", definition, null, null)
readings = publisher.table()

readSensors = { ->
    Random random = new Random()
    60.times {
        String sensor = ["A", "B", "C"][random.nextInt(3)]
        double temp = 18.0 + 6.0 * random.nextDouble()
        publisher.add(newTable(stringCol("Sensor", sensor), doubleCol("Temp", temp)))
        sleep(1000)
    }
}

thread = new Thread(readSensors)
thread.start()
```

Everything after `readings` is ordinary Deephaven code. Queries don't know, or need to know, that a thread produced the rows.

[`DynamicTableWriter`](../reference/table-operations/create/DynamicTableWriter.md) is an older way to push rows. It writes one row at a time and produces an [append-only table](./table-types.md#specialization-1-append-only) directly, which can be simpler for a script that logs rows and keeps them all. For most uses, we recommend a table publisher. [Write data to an in-memory, real-time table](../how-to-guides/table-publisher.md) covers both.

### Input tables

An [input table](../reference/table-operations/create/InputTable.md) holds data that people or programs enter by hand or in small amounts: limits, settings, notes, or lists of symbols to watch. People can edit it in the web UI like a spreadsheet, and code can add rows to it, too. An input table is live, so when someone changes a limit, every query that uses it responds.

Input tables are also the route for an application outside the server. A client can add rows to one over the network. For a continuous stream, have the client create a blink input table, which doesn't keep old rows. See [Send data to Deephaven from a Java client](../how-to-guides/java-client-input-tables.md), or [Send data to Deephaven from a Python client](/core/docs/how-to-guides/client-input-tables).

See [Create and use input tables](../how-to-guides/input-tables.md).

## Sources that do not stream

Databases, files, and web APIs don't announce their changes. Reading one gives you a static table: correct when you read it, and unchanged after that. To keep such a source current, something has to check it again.

- **Iceberg** has this built in. Choose a refreshing [`IcebergUpdateMode`](../reference/data-import-export/Iceberg/iceberg-update-mode.md), and Deephaven checks for new snapshots on a schedule or when you ask. See [Iceberg and Deephaven](../how-to-guides/data-import-export/iceberg.md).
- **A directory of Parquet files** can do this too. Call `setIsRefreshing(true)` when you build the [`ParquetInstructions`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.html) for the read, and Deephaven checks for new files and adds their rows. See [Read Parquet files into Deephaven tables](../how-to-guides/data-import-export/parquet-import.md).
- **Anything else that a function can read** — such as a [SQL query](../how-to-guides/data-import-export/execute-sql-queries.md) or a REST API — can use a [function-generated table](../how-to-guides/function-generated-tables.md). You write a function that returns a table, and Deephaven runs it again at the interval you set.

In this example, the function returns random prices in place of a real request. Deephaven calls it every five seconds:

```groovy ticking-table order=null
import io.deephaven.engine.context.ExecutionContext
import io.deephaven.engine.table.impl.util.FunctionGeneratedTableFactory
import io.deephaven.util.SafeCloseable

ctx = ExecutionContext.getContext()

fetchPrices = { ->
    try (SafeCloseable ignored = ctx.open()) {
        // Replace this with a database query or a web request
        return emptyTable(3).update("Symbol = `SYM` + i", "Price = randomDouble(100.0, 200.0)")
    }
}

prices = FunctionGeneratedTableFactory.create(fetchPrices, 5000)
```

The function opens the script's [execution context](./execution-context.md) because it runs later, outside the script, and [`update`](../reference/table-operations/select/update.md) needs a context to compile its formulas.

Each refresh replaces the whole table, even if only one row is different. The function also runs as part of an update cycle, so a slow function delays every other live table. This route suits small results that are quick to fetch. If the request is slow, run it on your own thread and save each result, so that the function only returns the latest result it has saved. Don't push repeated copies of the same data through a [table publisher](#table-publisher): aggregations would count unchanged rows again, and deleted rows would never go away. A publisher suits sources that report each new event once.

## What kind of table you get

The route you choose affects how much history the table keeps, and so how much memory it uses. Three [table types](./table-types.md) matter most here:

- A [blink table](./table-types.md#specialization-3-blink) holds only the rows that arrived in the latest update cycle. Memory use stays small however long the stream runs.
- A [ring table](./table-types.md#specialization-4-ring) holds the latest `N` rows. Memory use levels off once the table is full.
- An [append-only table](./table-types.md#specialization-1-append-only) holds every row. Memory use grows for as long as data arrives.

Some routes give you a table of another kind. A keyed input table holds one row per key, and a function-generated table holds only its latest result. A replayed table keeps every row it has released.

A table publisher always creates a blink table, and a blink table is usually the best choice for Kafka too. It may seem odd for a table to forget its rows, but a stream has no end, and most queries don't need every row. They need a result: the latest price, the total so far, the count per customer. [Aggregations on a blink table](./table-types.md#specialized-semantics-for-blink-tables) include every row that has arrived since the aggregation was created, even though the table itself has let those rows go.

So the usual pattern is to ingest into a blink table, and then keep only what you need downstream. This example builds on the `readings` table from the [table publisher example](#table-publisher):

```groovy ticking-table test-set=1 order=null
import static io.deephaven.api.agg.Aggregation.AggAvg
import static io.deephaven.api.agg.Aggregation.AggCount
import io.deephaven.engine.table.impl.BlinkTableTools
import io.deephaven.engine.table.impl.sources.ring.RingTableTools

// One row per sensor, with its most recent reading
latest = readings.lastBy("Sensor")

// One row per sensor, with statistics over every reading since this line ran
stats = readings.aggBy([AggAvg("AvgTemp = Temp"), AggCount("Readings")], "Sensor")

// The 20 most recent readings
recent = RingTableTools.of(readings, 20)

// Every reading from now on
history = BlinkTableTools.blinkToAppendOnly(readings)

// Start the sensor feed again, so these tables have readings to show
new Thread(readSensors).start()
```

This code uses four operations:

- [`lastBy`](../reference/table-operations/group-and-aggregate/lastBy.md) creates `latest`, which has one row per sensor.
- [`aggBy`](../reference/table-operations/group-and-aggregate/aggBy.md) creates `stats`, which also has one row per sensor. Neither table grows as more readings arrive from the same sensors.
- [`RingTableTools.of`](../reference/table-operations/create/ringTable.md) creates `recent`, which is enough for a chart or a quick look.
- [`blinkToAppendOnly`](../reference/table-operations/create/blink-to-append-only.md) creates `history`. Use it only when you need the rows themselves and know that they fit in memory.

With Kafka, you choose the type when you call [`consumeToTable`](../reference/data-import-export/Kafka/consumeToTable.md). Ask for an append-only or ring table there when you only need that one form of the data. Start from a blink table when several queries need different things from the same topic.

## How new rows reach your queries

Data arrives at any moment, but Deephaven doesn't process each row the instant it arrives. It works in [update cycles](./table-update-model.md), which run about once per second by default:

1. **Between cycles, new data waits.** A Kafka consumer, a table publisher, or an input table holds the rows it has received.
2. **A cycle starts, and the waiting rows enter their tables.** Everything that arrived since the last cycle goes in together.
3. **The changes flow downstream.** Each table that depends on the new rows processes the changes, in dependency order. See [Deephaven's live directed acyclic graph (DAG)](./dag.md).

<Svg src='../assets/conceptual/live-ingest-flow.svg' style={{height: 'auto', maxWidth: '100%'}} />

All routes share the same cycle, so a Kafka topic, an input table, and a remote table can feed one query. When you [join](../how-to-guides/joins-exact-relational.md) them, the result is consistent: every table in the query reflects the same cycle.

Two effects of this design can surprise you:

- **A new table can start empty.** A script that creates a Kafka table and reads it on the next line usually finds no rows, because no cycle has run yet. Build your query on the table and let the engine fill it in. If you must wait for data, see [Initialization and updates](../how-to-guides/initialization-and-updates.md).
- **Rows arrive in batches.** If 500 records arrive between two cycles, they appear together. To change how often cycles run, see [Periodic Update Graph](./periodic-update-graph-configuration.md).

## Start with one route and change it later

Because every route ends in a table, you can change the route without rewriting your query. For example, you can develop against replayed data, and then switch the source to Kafka.

Check the table type when you switch. A replayed table keeps every row it has released, but a blink table holds only the latest cycle's rows. A [filter](../how-to-guides/use-filters.md) on a blink table therefore shows only matches from the latest cycle, while an [aggregation](./aggregations.md) covers every row since you created it. If your query needs the earlier rows, consume the topic into an append-only table instead.

Some operations also depend on the table type: [a few aren't supported on blink tables](./table-types.md#unsupported-operations), and [row numbers work only on some table types](./table-types.md#table-type-summary).

## Related documentation

- [A Kafka introduction: basic terms](./kafka-basic-terms.md)
- [Aggregations in Deephaven](./aggregations.md)
- [Deephaven's live directed acyclic graph (DAG)](./dag.md)
- [Deephaven's table types](./table-types.md)
- [Execution Context](./execution-context.md)
- [Incremental update model](./table-update-model.md)
- [Periodic Update Graph](./periodic-update-graph-configuration.md)
- [What is Barrage?](./what-is-barrage.md)
- [Capture remote tables with Barrage](../how-to-guides/capture-tables.md)
- [Connect to a Kafka stream](../how-to-guides/data-import-export/kafka-stream.md)
- [Create and use input tables](../how-to-guides/input-tables.md)
- [Enable anonymous authentication](../how-to-guides/authentication/auth-anon.md)
- [Exact and relational joins](../how-to-guides/joins-exact-relational.md)
- [Execute SQL queries in Deephaven](../how-to-guides/data-import-export/execute-sql-queries.md)
- [Filter table data](../how-to-guides/use-filters.md)
- [Generate tables with Groovy functions](../how-to-guides/function-generated-tables.md)
- [Iceberg and Deephaven](../how-to-guides/data-import-export/iceberg.md)
- [Initialization and updates](../how-to-guides/initialization-and-updates.md)
- [Read Parquet files into Deephaven tables](../how-to-guides/data-import-export/parquet-import.md)
- [Replay data from static tables](../how-to-guides/replay-data.md)
- [Send data to Deephaven from a Java client](../how-to-guides/java-client-input-tables.md)
- [Send data to Deephaven from a Python client](/core/docs/how-to-guides/client-input-tables)
- [Use URIs to share tables](../how-to-guides/use-uris.md)
- [Write data to an in-memory, real-time table](../how-to-guides/table-publisher.md)
- [`aggBy`](../reference/table-operations/group-and-aggregate/aggBy.md)
- [`blinkToAppendOnly`](../reference/table-operations/create/blink-to-append-only.md)
- [`consumeToTable`](../reference/data-import-export/Kafka/consumeToTable.md)
- [`DynamicTableWriter`](../reference/table-operations/create/DynamicTableWriter.md)
- [`emptyTable`](../reference/table-operations/create/emptyTable.md)
- [`IcebergUpdateMode`](../reference/data-import-export/Iceberg/iceberg-update-mode.md)
- [Input table](../reference/table-operations/create/InputTable.md)
- [`lastBy`](../reference/table-operations/group-and-aggregate/lastBy.md)
- [`newTable`](../reference/table-operations/create/newTable.md)
- [`Replayer`](../reference/table-operations/create/Replayer.md)
- [`RingTableTools.of`](../reference/table-operations/create/ringTable.md)
- [`TablePublisher`](../reference/table-operations/create/TablePublisher.md)
- [`update`](../reference/table-operations/select/update.md)
- [URI](../reference/data-import-export/uri.md)
- [`BarrageSession` Javadoc](/core/javadoc/io/deephaven/client/impl/BarrageSession.html)
- [`BarrageSubscription` Javadoc](/core/javadoc/io/deephaven/client/impl/BarrageSubscription.html)
- [`FunctionGeneratedTableFactory` Javadoc](/core/javadoc/io/deephaven/engine/table/impl/util/FunctionGeneratedTableFactory.html)
- [`ParquetInstructions` Javadoc](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.html)
