---
title: consumeToPartitionedTable
---

The `consumeToPartitionedTable` method reads a Kafka stream into an in-memory [partitioned table](../../../how-to-guides/partitioned-tables.md) that has one constituent table per consumed Kafka partition. It is a static method of [`io.deephaven.kafka.KafkaTools`](/core/javadoc/io/deephaven/kafka/KafkaTools.html).

## Syntax

```groovy syntax
KafkaTools.consumeToPartitionedTable(
    kafkaProperties,
    topic,
    partitionFilter,
    partitionToInitialOffset,
    keySpec,
    valueSpec,
    tableType
)
```

## Parameters

<ParamTable>
<Param name="kafkaProperties" type="Properties">

Configuration for the Kafka consumer and the resulting table. Deephaven passes all of these properties to the constructor of `org.apache.kafka.clients.consumer.KafkaConsumer`, so any `KafkaConsumer` configuration also goes in these properties.

Properties whose names start with `deephaven.` configure the resulting table:

- `deephaven.key.column.name` names the key column when `keySpec` is [`KafkaTools.FROM_PROPERTIES`](/core/javadoc/io/deephaven/kafka/KafkaTools.html#FROM_PROPERTIES) (see `keySpec`).
- `deephaven.key.column.type` sets the key column's type when `keySpec` is [`KafkaTools.FROM_PROPERTIES`](/core/javadoc/io/deephaven/kafka/KafkaTools.html#FROM_PROPERTIES) or [`KafkaTools.Consume.simpleSpec(columnName)`](/core/javadoc/io/deephaven/kafka/KafkaTools.Consume.html#simpleSpec(java.lang.String)) without a data type. It accepts `short`, `int`, `long`, `float`, `double`, `byte[]`, or `String` (also `string`).
- `deephaven.value.column.name` and `deephaven.value.column.type` do the same for the value column and `valueSpec`.
- `deephaven.partition.column.name`, `deephaven.offset.column.name`, `deephaven.timestamp.column.name`, `deephaven.receivetime.column.name`, `deephaven.keybytes.column.name`, and `deephaven.valuebytes.column.name` name the columns for the standard Kafka data fields. The [standard data fields](../../../how-to-guides/data-import-export/kafka-stream.md#standard-data-fields) table lists each column's default.

To leave out a column that is present by default, set its property to an empty string (`''`). A `Properties` object cannot hold a `null` value.

</Param>
<Param name="topic" type="String">

The Kafka topic name.

</Param>
<Param name="partitionFilter" type="IntPredicate">

A predicate that returns `true` for the partitions to consume. Use one of the following:

- [`KafkaTools.ALL_PARTITIONS`](/core/javadoc/io/deephaven/kafka/KafkaTools.html#ALL_PARTITIONS) - Consume all partitions.
- [`KafkaTools.partitionFilterFromArray(int[])`](/core/javadoc/io/deephaven/kafka/KafkaTools.html#partitionFilterFromArray(int%5B%5D)) - Consume only the listed partitions. For example, `KafkaTools.partitionFilterFromArray([1, 3, 5] as int[])` consumes only partitions 1, 3, and 5.
- Any other `IntPredicate`.

The predicate must accept at least one of the topic's partitions. Otherwise, the call throws an exception.

</Param>
<Param name="partitionToInitialOffset" type="IntToLongFunction">

A function that returns the offset at which to start consuming each partition. Use one of the following:

- [`KafkaTools.ALL_PARTITIONS_DONT_SEEK`](/core/javadoc/io/deephaven/kafka/KafkaTools.html#ALL_PARTITIONS_DONT_SEEK) - Start each partition without seeking, so Kafka picks the starting offset:
  - If `group.id` is set and the group has a committed offset, Kafka starts there.
  - Otherwise, Kafka applies its `auto.offset.reset` setting. Its default, `latest`, starts at the end of the partition.
- [`KafkaTools.ALL_PARTITIONS_SEEK_TO_END`](/core/javadoc/io/deephaven/kafka/KafkaTools.html#ALL_PARTITIONS_SEEK_TO_END) - Start at the end of every partition, so the consumer receives only messages produced after this call.
- [`KafkaTools.ALL_PARTITIONS_SEEK_TO_BEGINNING`](/core/javadoc/io/deephaven/kafka/KafkaTools.html#ALL_PARTITIONS_SEEK_TO_BEGINNING) - Go to the oldest available message for every partition.
- [`KafkaTools.partitionToOffsetFromParallelArrays(int[], long[])`](/core/javadoc/io/deephaven/kafka/KafkaTools.html#partitionToOffsetFromParallelArrays(int%5B%5D,long%5B%5D)) - Map partition numbers to numeric offsets or to one of the constants [`KafkaTools.DONT_SEEK`](/core/javadoc/io/deephaven/kafka/KafkaTools.html#DONT_SEEK), [`KafkaTools.SEEK_TO_END`](/core/javadoc/io/deephaven/kafka/KafkaTools.html#SEEK_TO_END), or [`KafkaTools.SEEK_TO_BEGINNING`](/core/javadoc/io/deephaven/kafka/KafkaTools.html#SEEK_TO_BEGINNING). Partitions that are not in the arrays start without seeking, as with `KafkaTools.DONT_SEEK`.
  - For example, `KafkaTools.partitionToOffsetFromParallelArrays([1, 3, 5] as int[], [KafkaTools.SEEK_TO_END, KafkaTools.SEEK_TO_BEGINNING, 27L] as long[])` means:
    - Start at the end of partition 1, so the consumer receives only new messages.
    - Go to the oldest available message in partition 3.
    - Start with offset 27 in partition 5.
- Any other `IntToLongFunction`.

</Param>
<Param name="keySpec" type="KafkaTools.Consume.KeyOrValueSpec">

A [`KafkaTools.Consume.KeyOrValueSpec`](/core/javadoc/io/deephaven/kafka/KafkaTools.Consume.KeyOrValueSpec.html) that specifies how to map Kafka record keys to table columns. Use one of the following:

- [`KafkaTools.Consume.simpleSpec`](/core/javadoc/io/deephaven/kafka/KafkaTools.Consume.html#simpleSpec(java.lang.String,java.lang.Class)) - Creates a spec that defines how a single column receives a key or value field from a Kafka message.
- [`KafkaTools.Consume.avroSpec`](/core/javadoc/io/deephaven/kafka/KafkaTools.Consume.html#avroSpec(org.apache.avro.Schema)) - Creates a spec that defines how to use an Avro schema. The schema is either an `org.apache.avro.Schema` or a subject name to fetch from the [schema registry](../../../how-to-guides/data-import-export/kafka-stream.md#read-kafka-topic-in-avro-format) at the URL set by the `schema.registry.url` property in `kafkaProperties`.
- [`KafkaTools.Consume.jsonSpec`](/core/javadoc/io/deephaven/kafka/KafkaTools.Consume.html#jsonSpec(io.deephaven.engine.table.ColumnDefinition%5B%5D)) - Creates a spec for how to use JSON data.
- [`KafkaTools.Consume.protobufSpec`](/core/javadoc/io/deephaven/kafka/KafkaTools.Consume.html#protobufSpec(io.deephaven.kafka.protobuf.ProtobufConsumeOptions)) - Creates a spec for parsing a Kafka Protobuf stream. The [`ProtobufConsumeOptions`](/core/javadoc/io/deephaven/kafka/protobuf/ProtobufConsumeOptions.html) descriptor provider fetches the schema from the schema registry at the URL set by the `schema.registry.url` property, or reads it from a message class on the classpath.
- [`KafkaTools.Consume.objectProcessorSpec`](/core/javadoc/io/deephaven/kafka/KafkaTools.Consume.html#objectProcessorSpec(io.deephaven.processor.NamedObjectProcessor.Provider)) - Creates a spec from a named object processor provider, an object that tells Deephaven how to parse each message into columns. For example, [`JacksonProvider`](/core/javadoc/io/deephaven/json/jackson/JacksonProvider.html) parses JSON.
- [`KafkaTools.Consume.rawSpec`](/core/javadoc/io/deephaven/kafka/KafkaTools.Consume.html#rawSpec(io.deephaven.qst.column.header.ColumnHeader,java.lang.Class)) - Creates a spec that reads the field with a given Kafka `Deserializer` into a single column.
- [`KafkaTools.Consume.IGNORE`](/core/javadoc/io/deephaven/kafka/KafkaTools.Consume.html#IGNORE) (also returned by [`KafkaTools.Consume.ignoreSpec`](/core/javadoc/io/deephaven/kafka/KafkaTools.Consume.html#ignoreSpec())) - Ignore the field in the Kafka event. `keySpec` and `valueSpec` cannot both be [`KafkaTools.Consume.IGNORE`](/core/javadoc/io/deephaven/kafka/KafkaTools.Consume.html#IGNORE).
- [`KafkaTools.FROM_PROPERTIES`](/core/javadoc/io/deephaven/kafka/KafkaTools.html#FROM_PROPERTIES) - Creates a single key column from `kafkaProperties` entries:
  - **Name:** `deephaven.key.column.name`, or `KafkaKey` if that entry is not set.
  - **Type:** `deephaven.key.column.type` (see `kafkaProperties` for the accepted types). If that entry is not set, the type comes from `key.deserializer`. Deephaven recognizes the numeric, byte-array, `UUID`, `ByteBuffer`, and `Bytes` deserializers. It does not recognize `StringDeserializer`, so for a `String` column, set `deephaven.key.column.type` to `String`.
  - **Errors:** `consumeToPartitionedTable` throws an exception if neither entry is set, or if the entry it uses names an unsupported type or deserializer.

  See [Name key and value columns with properties](../../../how-to-guides/data-import-export/kafka-stream.md#name-key-and-value-columns-with-properties).

</Param>
<Param name="valueSpec" type="KafkaTools.Consume.KeyOrValueSpec">

A [`KafkaTools.Consume.KeyOrValueSpec`](/core/javadoc/io/deephaven/kafka/KafkaTools.Consume.KeyOrValueSpec.html) that specifies how to map Kafka record values to table columns. Use one of the following:

- [`KafkaTools.Consume.simpleSpec`](/core/javadoc/io/deephaven/kafka/KafkaTools.Consume.html#simpleSpec(java.lang.String,java.lang.Class)) - Creates a spec that defines how a single column receives a key or value field from a Kafka message.
- [`KafkaTools.Consume.avroSpec`](/core/javadoc/io/deephaven/kafka/KafkaTools.Consume.html#avroSpec(org.apache.avro.Schema)) - Creates a spec that defines how to use an Avro schema. The schema is either an `org.apache.avro.Schema` or a subject name to fetch from the [schema registry](../../../how-to-guides/data-import-export/kafka-stream.md#read-kafka-topic-in-avro-format) at the URL set by the `schema.registry.url` property in `kafkaProperties`.
- [`KafkaTools.Consume.jsonSpec`](/core/javadoc/io/deephaven/kafka/KafkaTools.Consume.html#jsonSpec(io.deephaven.engine.table.ColumnDefinition%5B%5D)) - Creates a spec for how to use JSON data.
- [`KafkaTools.Consume.protobufSpec`](/core/javadoc/io/deephaven/kafka/KafkaTools.Consume.html#protobufSpec(io.deephaven.kafka.protobuf.ProtobufConsumeOptions)) - Creates a spec for parsing a Kafka Protobuf stream. The [`ProtobufConsumeOptions`](/core/javadoc/io/deephaven/kafka/protobuf/ProtobufConsumeOptions.html) descriptor provider fetches the schema from the schema registry at the URL set by the `schema.registry.url` property, or reads it from a message class on the classpath.
- [`KafkaTools.Consume.objectProcessorSpec`](/core/javadoc/io/deephaven/kafka/KafkaTools.Consume.html#objectProcessorSpec(io.deephaven.processor.NamedObjectProcessor.Provider)) - Creates a spec from a named object processor provider, an object that tells Deephaven how to parse each message into columns. For example, [`JacksonProvider`](/core/javadoc/io/deephaven/json/jackson/JacksonProvider.html) parses JSON.
- [`KafkaTools.Consume.rawSpec`](/core/javadoc/io/deephaven/kafka/KafkaTools.Consume.html#rawSpec(io.deephaven.qst.column.header.ColumnHeader,java.lang.Class)) - Creates a spec that reads the field with a given Kafka `Deserializer` into a single column.
- [`KafkaTools.Consume.IGNORE`](/core/javadoc/io/deephaven/kafka/KafkaTools.Consume.html#IGNORE) (also returned by [`KafkaTools.Consume.ignoreSpec`](/core/javadoc/io/deephaven/kafka/KafkaTools.Consume.html#ignoreSpec())) - Ignore the field in the Kafka event. `keySpec` and `valueSpec` cannot both be [`KafkaTools.Consume.IGNORE`](/core/javadoc/io/deephaven/kafka/KafkaTools.Consume.html#IGNORE).
- [`KafkaTools.FROM_PROPERTIES`](/core/javadoc/io/deephaven/kafka/KafkaTools.html#FROM_PROPERTIES) - Creates a single value column from `kafkaProperties` entries:
  - **Name:** `deephaven.value.column.name`, or `KafkaValue` if that entry is not set.
  - **Type:** `deephaven.value.column.type` (see `kafkaProperties` for the accepted types). If that entry is not set, the type comes from `value.deserializer`. Deephaven recognizes the numeric, byte-array, `UUID`, `ByteBuffer`, and `Bytes` deserializers. It does not recognize `StringDeserializer`, so for a `String` column, set `deephaven.value.column.type` to `String`.
  - **Errors:** `consumeToPartitionedTable` throws an exception if neither entry is set, or if the entry it uses names an unsupported type or deserializer.

  See [Name key and value columns with properties](../../../how-to-guides/data-import-export/kafka-stream.md#name-key-and-value-columns-with-properties).

</Param>
<Param name="tableType" type="KafkaTools.TableType">

A [`KafkaTools.TableType`](/core/javadoc/io/deephaven/kafka/KafkaTools.TableType.html) that specifies the type of each constituent table. Create one with:

- [`KafkaTools.TableType.append`](/core/javadoc/io/deephaven/kafka/KafkaTools.TableType.html#append()) - Create an [append-only](../../../conceptual/table-types.md#specialization-1-append-only) table.
- [`KafkaTools.TableType.blink`](/core/javadoc/io/deephaven/kafka/KafkaTools.TableType.html#blink()) - Create a [blink](../../../conceptual/table-types.md#specialization-3-blink) table.
- [`KafkaTools.TableType.ring(N)`](/core/javadoc/io/deephaven/kafka/KafkaTools.TableType.html#ring(int)) - Create a [ring](../../../conceptual/table-types.md#specialization-4-ring) table of size `N`.

</Param>
</ParamTable>

## Returns

A live [partitioned table](../../../how-to-guides/partitioned-tables.md) with one constituent table per consumed topic partition:

- The key column, `Partition`, holds the Kafka partition number of each constituent.
- `tableType` sets the type of each constituent.
- By default, each constituent has `KafkaPartition`, `KafkaOffset`, and `KafkaTimestamp` columns, followed by the columns that `keySpec` and `valueSpec` define.

## Examples

Both examples connect to `redpanda:9092`, the address of the Redpanda broker in the example [Docker Compose setup](../../../how-to-guides/data-import-export/kafka-stream.md#launch-kafka-with-deephaven).

### JSON values

In the following example, `consumeToPartitionedTable` reads the Kafka topic `orders` into a [partitioned table](../../../how-to-guides/partitioned-tables.md).

- `kafkaProps` sets `bootstrap.servers` to `redpanda:9092`.
- [`KafkaTools.ALL_PARTITIONS`](/core/javadoc/io/deephaven/kafka/KafkaTools.html#ALL_PARTITIONS) and [`KafkaTools.ALL_PARTITIONS_DONT_SEEK`](/core/javadoc/io/deephaven/kafka/KafkaTools.html#ALL_PARTITIONS_DONT_SEEK) read all partitions, starting each one without seeking.
- [`KafkaTools.Consume.IGNORE`](/core/javadoc/io/deephaven/kafka/KafkaTools.Consume.html#IGNORE) ignores the Kafka key.
- [`KafkaTools.Consume.jsonSpec`](/core/javadoc/io/deephaven/kafka/KafkaTools.Consume.html#jsonSpec(io.deephaven.engine.table.ColumnDefinition%5B%5D,java.util.Map)) reads the value as JSON and maps `jsymbol`, `jside`, `jprice`, `jqty`, and `jts` to the `Symbol`, `Side`, `Price`, `Qty`, and `Tstamp` columns.
- [`KafkaTools.TableType.append`](/core/javadoc/io/deephaven/kafka/KafkaTools.TableType.html#append()) makes each constituent an [append-only](../../../conceptual/table-types.md#specialization-1-append-only) table.

```groovy docker-config=kafka ticking-table order=null
import io.deephaven.engine.table.ColumnDefinition
import io.deephaven.kafka.KafkaTools

kafkaProps = new Properties()
kafkaProps.put('bootstrap.servers', 'redpanda:9092')

symbolDef = ColumnDefinition.ofString('Symbol')
sideDef = ColumnDefinition.ofString('Side')
priceDef = ColumnDefinition.ofDouble('Price')
qtyDef = ColumnDefinition.ofLong('Qty')
tstampDef = ColumnDefinition.ofTime('Tstamp')

ColumnDefinition[] colDefs = [symbolDef, sideDef, priceDef, qtyDef, tstampDef]
mapping = ['jsymbol': 'Symbol', 'jside': 'Side', 'jprice': 'Price', 'jqty': 'Qty', 'jts': 'Tstamp']

spec = KafkaTools.Consume.jsonSpec(colDefs, mapping)

pt = KafkaTools.consumeToPartitionedTable(
    kafkaProps,
    'orders',
    KafkaTools.ALL_PARTITIONS,
    KafkaTools.ALL_PARTITIONS_DONT_SEEK,
    KafkaTools.Consume.IGNORE,
    spec,
    KafkaTools.TableType.append()
)
```

### JSON values with a Jackson provider

The following example also reads the JSON-formatted Kafka topic `orders` into a partitioned table. It parses the value with [`KafkaTools.Consume.objectProcessorSpec`](/core/javadoc/io/deephaven/kafka/KafkaTools.Consume.html#objectProcessorSpec(io.deephaven.processor.NamedObjectProcessor.Provider)) and a [Jackson provider](/core/javadoc/io/deephaven/json/jackson/JacksonProvider.html), which names each column after its JSON field.

The `jts` field uses [`InstantValue.standard`](/core/javadoc/io/deephaven/json/InstantValue.html#standard()), which expects an ISO-8601 string such as `"2009-02-13T23:31:30.123456789Z"`. If `jts` holds a numeric epoch timestamp, replace it with an [`InstantNumberValue`](/core/javadoc/io/deephaven/json/InstantNumberValue.html) of the matching unit, such as `InstantNumberValue.Format.EPOCH_MILLIS.standard(false)`.

To rename the columns in every constituent table, the example applies a [`view`](../../table-operations/select/view.md) through the partitioned table's [`proxy`](../../table-operations/partitioned-tables/proxy.md):

- The `view` keeps the `KafkaPartition`, `KafkaOffset`, and `KafkaTimestamp` columns and renames the JSON columns.
- The proxy's `target` method returns the resulting partitioned table.

Each constituent has the same columns as in [JSON values](#json-values).

```groovy docker-config=kafka ticking-table order=null
import io.deephaven.json.DoubleValue
import io.deephaven.json.InstantValue
import io.deephaven.json.LongValue
import io.deephaven.json.ObjectValue
import io.deephaven.json.StringValue
import io.deephaven.json.jackson.JacksonProvider
import io.deephaven.kafka.KafkaTools

kafkaProps = new Properties()
kafkaProps.put('bootstrap.servers', 'redpanda:9092')

fields = ObjectValue.builder()
    .putFields('jsymbol', StringValue.standard())
    .putFields('jside', StringValue.standard())
    .putFields('jprice', DoubleValue.standard())
    .putFields('jqty', LongValue.standard())
    .putFields('jts', InstantValue.standard())
    .build()

pt = KafkaTools.consumeToPartitionedTable(
    kafkaProps,
    'orders',
    KafkaTools.ALL_PARTITIONS,
    KafkaTools.ALL_PARTITIONS_DONT_SEEK,
    KafkaTools.Consume.IGNORE,
    KafkaTools.Consume.objectProcessorSpec(JacksonProvider.of(fields)),
    KafkaTools.TableType.append()
).proxy().view(
    'KafkaPartition',
    'KafkaOffset',
    'KafkaTimestamp',
    'Symbol = jsymbol',
    'Side = jside',
    'Price = jprice',
    'Qty = jqty',
    'Tstamp = jts'
).target()
```

## Related documentation

- [Deephaven's table types](../../../conceptual/table-types.md)
- [Connect to a Kafka stream](../../../how-to-guides/data-import-export/kafka-stream.md)
- [Create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [`consumeToTable`](./consumeToTable.md)
- [`produceFromTable`](./produceFromTable.md)
- [`proxy`](../../table-operations/partitioned-tables/proxy.md)
- [`view`](../../table-operations/select/view.md)
- [`KafkaTools` Javadoc](/core/javadoc/io/deephaven/kafka/KafkaTools.html#consumeToPartitionedTable(java.util.Properties,java.lang.String,java.util.function.IntPredicate,java.util.function.IntToLongFunction,io.deephaven.kafka.KafkaTools.Consume.KeyOrValueSpec,io.deephaven.kafka.KafkaTools.Consume.KeyOrValueSpec,io.deephaven.kafka.KafkaTools.TableType))
- [`KafkaTools.Consume` Javadoc](/core/javadoc/io/deephaven/kafka/KafkaTools.Consume.html)
- [`KafkaTools.Consume.KeyOrValueSpec` Javadoc](/core/javadoc/io/deephaven/kafka/KafkaTools.Consume.KeyOrValueSpec.html)
- [`KafkaTools.TableType` Javadoc](/core/javadoc/io/deephaven/kafka/KafkaTools.TableType.html)
- [`JacksonProvider` Javadoc](/core/javadoc/io/deephaven/json/jackson/JacksonProvider.html)
- [`ProtobufConsumeOptions` Javadoc](/core/javadoc/io/deephaven/kafka/protobuf/ProtobufConsumeOptions.html)
- [`InstantValue` Javadoc](/core/javadoc/io/deephaven/json/InstantValue.html)
- [`InstantNumberValue` Javadoc](/core/javadoc/io/deephaven/json/InstantNumberValue.html)
