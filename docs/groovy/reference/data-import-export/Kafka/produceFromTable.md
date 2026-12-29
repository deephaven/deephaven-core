---
title: produceFromTable
---

`produceFromTable` publishes the rows of a Deephaven table to a Kafka topic as Kafka messages. The table can be static or refreshing. It is a static method of [`io.deephaven.kafka.KafkaTools`](/core/javadoc/io/deephaven/kafka/KafkaTools.html).

If the table is refreshing, `produceFromTable` keeps publishing as the table changes:

- Each added row produces a message.
- Each modified row produces a message when the update modifies a value column (a column in `valueSpec`).
- Each removed row produces a message with a null value, unless the table is a [blink table](../../../conceptual/table-types.md#specialization-3-blink).

The source table must never modify its key columns (the columns in `keySpec`). If an update does, publishing fails. These tables meet that rule:

- A blink table.
- A table that only adds rows.
- The result of an aggregation such as [`lastBy`](../../table-operations/group-and-aggregate/lastBy.md) that groups by every key column. Setting the `lastBy` option or the `lastByKeyColumns` argument to `true` performs that aggregation.

## Syntax

```groovy syntax
KafkaTools.produceFromTable(options)
KafkaTools.produceFromTable(table, kafkaProperties, topic, keySpec, valueSpec, lastByKeyColumns)
```

The six-argument form always publishes the rows already in the table, requires a topic, and sets no partition, topic column, partition column, or timestamp column. Use the [`KafkaPublishOptions`](/core/javadoc/io/deephaven/kafka/KafkaPublishOptions.html) form for those settings.

## Parameters

<ParamTable>
<Param name="options" type="KafkaPublishOptions">

Single-argument form only. The publishing options, built with the [`KafkaPublishOptions.builder`](/core/javadoc/io/deephaven/kafka/KafkaPublishOptions.html#builder()) method. The builder sets:

- `table` - Required. The source table.
- `config` - Required. The `Properties` used to create the associated Kafka producer. Deephaven supplies the key and value serializers from the key and value specs, so the `key.serializer` and `value.serializer` properties have no effect. When `keySpec` or `valueSpec` is an `avroSpec` that names a registered schema, include `schema.registry.url` with the URL of the schema registry.
- `topic` - The default topic name. Either `topic` or `topicColumn` must be set.
- `partition` - The default partition for every message. If neither this nor `partitionColumn` sets a partition, Kafka chooses the partition. See [partition selection when producing](../../../conceptual/kafka-basic-terms.md#partition-selection-when-producing).
- `keySpec` - The conversion specification for message keys. Defaults to `KafkaTools.Produce.IGNORE`. See [key and value specification](../../../conceptual/kafka-basic-terms.md#key-and-value-specification).
  - Create one with a factory method in [`KafkaTools.Produce`](/core/javadoc/io/deephaven/kafka/KafkaTools.Produce.html): [`simpleSpec`](/core/javadoc/io/deephaven/kafka/KafkaTools.Produce.html#simpleSpec(java.lang.String)), [`jsonSpec`](/core/javadoc/io/deephaven/kafka/KafkaTools.Produce.html#jsonSpec(java.lang.String%5B%5D,java.util.function.Predicate,java.util.Map)), [`avroSpec`](/core/javadoc/io/deephaven/kafka/KafkaTools.Produce.html#avroSpec(java.lang.String,java.lang.String,java.util.Map,java.lang.String,java.util.function.Predicate,java.util.function.Predicate,boolean,java.lang.String,java.util.Properties)), or [`rawSpec`](/core/javadoc/io/deephaven/kafka/KafkaTools.Produce.html#rawSpec(java.lang.String,java.lang.Class)).
  - Use [`KafkaTools.Produce.IGNORE`](/core/javadoc/io/deephaven/kafka/KafkaTools.Produce.html#IGNORE) to write no key. With no key, a removed row produces a message with a null key and a null value, so use a blink table or a table that only adds rows.
- `valueSpec` - The conversion specification for message values, created the same way as `keySpec`. Defaults to [`KafkaTools.Produce.IGNORE`](/core/javadoc/io/deephaven/kafka/KafkaTools.Produce.html#IGNORE). `keySpec` and `valueSpec` cannot both be `IGNORE`.
- `lastBy` - If `true`, publish only the last row for each unique key by performing a [`lastBy`](../../table-operations/group-and-aggregate/lastBy.md) on the key columns first. Defaults to `false`. When `lastBy` is `true`, `keySpec` must not be `IGNORE`, or `build` throws an `IllegalArgumentException`.
- `publishInitial` - If `true` (default), publish the rows already in the table, then publish later changes. If `false`, publish only later changes, which requires a refreshing table.
- `topicColumn` - A [`ColumnName`](/core/javadoc/io/deephaven/api/ColumnName.html) for a `String` (or other `CharSequence`) column that sets each message's topic. For a row where this column is null, the message goes to `topic`. If `topic` is not set, every row must have a non-null `topicColumn` value. A row with no topic makes the Kafka client throw an exception, which stops publishing.
- `partitionColumn` - A [`ColumnName`](/core/javadoc/io/deephaven/api/ColumnName.html) for an `int` column that sets each message's partition, taking precedence over `partition`. For a row where this column is null, Deephaven uses `partition` if it is set. Otherwise, Kafka chooses the partition. See [partition selection when producing](../../../conceptual/kafka-basic-terms.md#partition-selection-when-producing).
- `timestampColumn` - A [`ColumnName`](/core/javadoc/io/deephaven/api/ColumnName.html) for an `Instant` column that sets each message's timestamp. For a row where this column is null, the producer stamps the message with its current time. The timestamp that Kafka stores depends on the topic's timestamp type:
  - `CreateTime`: the broker keeps the producer's timestamp.
  - `LogAppendTime`: the broker replaces it with its local time when it appends the message to its log.

</Param>
<Param name="table" type="Table">

Six-argument form only. The table to use as the source of data for Kafka.

</Param>
<Param name="kafkaProperties" type="Properties">

Six-argument form only. The `Properties` used to create the associated Kafka producer. Deephaven supplies the key and value serializers from the key and value specs, so the `key.serializer` and `value.serializer` properties have no effect. When `keySpec` or `valueSpec` is an `avroSpec` that names a registered schema, include `schema.registry.url` with the URL of the schema registry.

</Param>
<Param name="topic" type="String">

Six-argument form only. The Kafka topic name.

</Param>
<Param name="keySpec" type="KeyOrValueSpec">

Six-argument form only. Conversion specification for Kafka message keys from table column data, created as described for the `keySpec` option of `options`.

</Param>
<Param name="valueSpec" type="KeyOrValueSpec">

Six-argument form only. Conversion specification for Kafka message values from table column data, created the same way as `keySpec`. `keySpec` and `valueSpec` cannot both be `IGNORE`.

</Param>
<Param name="lastByKeyColumns" type="boolean">

Six-argument form only. Whether to publish only the last message for each unique key. If `true`, this method performs a [`lastBy`](../../table-operations/group-and-aggregate/lastBy.md) aggregation using the key column(s) in `keySpec` before publishing to Kafka. This method ignores `lastByKeyColumns` when `keySpec` is `IGNORE`, unlike the `lastBy` option of `options`.

</Param>
</ParamTable>

## Returns

A `Runnable`. Calling its `run` method stops publishing and shuts down the associated table listener. Keep a reference to the returned value for as long as publishing should continue.

## Examples

In the following example, `produceFromTable` writes to the Kafka topic `time-topic` from the table `source`. The [`simpleSpec('X')`](/core/javadoc/io/deephaven/kafka/KafkaTools.Produce.html#simpleSpec(java.lang.String)) key spec writes column `X` as the message key, and [`IGNORE`](/core/javadoc/io/deephaven/kafka/KafkaTools.Produce.html#IGNORE) writes no message value.

The `bootstrap.servers` property gives the host and port of the Kafka server. The value `redpanda:9092` is the address of the [Redpanda](https://redpanda.com/) broker in the example [Docker Compose setup](../../../how-to-guides/data-import-export/kafka-stream.md#launch-kafka-with-deephaven). To connect to a different Kafka cluster, replace it with that cluster's `host:port` broker list.

```groovy docker-config=kafka test-set=1 ticking-table order=null
import io.deephaven.kafka.KafkaPublishOptions
import io.deephaven.kafka.KafkaTools

source = timeTable('PT00:00:00.1').update('X = i')

kafkaProps = new Properties()
kafkaProps.put('bootstrap.servers', 'redpanda:9092')

options = KafkaPublishOptions.
    builder().
    table(source).
    topic('time-topic').
    config(kafkaProps).
    keySpec(KafkaTools.Produce.simpleSpec('X')).
    valueSpec(KafkaTools.Produce.IGNORE).
    build()

stopPublishing = KafkaTools.produceFromTable(options)
```

In the following example, the [`KafkaPublishOptions`](/core/javadoc/io/deephaven/kafka/KafkaPublishOptions.html) builder sets `lastBy(true)`, so `produceFromTable` performs a [`lastBy`](../../table-operations/group-and-aggregate/lastBy.md) on the key column `X` before publishing to the Kafka topic `time-topic_group`. [`jsonSpec`](/core/javadoc/io/deephaven/kafka/KafkaTools.Produce.html#jsonSpec(java.lang.String%5B%5D,java.util.function.Predicate,java.util.Map)) writes both the key and the value as JSON.

```groovy docker-config=kafka test-set=1 ticking-table order=null
import io.deephaven.kafka.KafkaPublishOptions
import io.deephaven.kafka.KafkaTools

sourceGroup = timeTable('PT00:00:00.1')
    .update('X = randomInt(1, 5)', 'Y = i')

kafkaProps = new Properties()
kafkaProps.put('bootstrap.servers', 'redpanda:9092')

options = KafkaPublishOptions.
    builder().
    table(sourceGroup).
    topic('time-topic_group').
    config(kafkaProps).
    keySpec(KafkaTools.Produce.jsonSpec(['X'] as String[], null, null)).
    valueSpec(KafkaTools.Produce.jsonSpec(['X', 'Y'] as String[], null, null)).
    lastBy(true).
    build()

stopPublishingGroup = KafkaTools.produceFromTable(options)
```

In the following example, `topicColumn` sends each message to the topic named in the `Topic` column: even values of `X` go to `even-topic`, and odd values go to `odd-topic`. Because every row has a topic, no default topic is set. Because `publishInitial` is `false`, `produceFromTable` publishes only rows added after the call. No `valueSpec` is set, so it defaults to [`KafkaTools.Produce.IGNORE`](/core/javadoc/io/deephaven/kafka/KafkaTools.Produce.html#IGNORE), which writes no message value.

```groovy docker-config=kafka test-set=1 ticking-table order=null
import io.deephaven.api.ColumnName
import io.deephaven.kafka.KafkaPublishOptions
import io.deephaven.kafka.KafkaTools

sourceRouted = timeTable('PT1s')
    .update('X = i', 'Topic = X % 2 == 0 ? `even-topic` : `odd-topic`')

kafkaProps = new Properties()
kafkaProps.put('bootstrap.servers', 'redpanda:9092')

options = KafkaPublishOptions.
    builder().
    table(sourceRouted).
    config(kafkaProps).
    keySpec(KafkaTools.Produce.simpleSpec('X')).
    publishInitial(false).
    topicColumn(ColumnName.of('Topic')).
    build()

stopPublishingRouted = KafkaTools.produceFromTable(options)
```

In the following example, the six-argument form publishes column `X` as the message key and column `Y` as the message value to the Kafka topic `six-arg-topic`. The final `false` argument publishes every row instead of performing a [`lastBy`](../../table-operations/group-and-aggregate/lastBy.md).

```groovy docker-config=kafka test-set=1 ticking-table order=null
import io.deephaven.kafka.KafkaTools

sourceSixArg = timeTable('PT1s').update('X = i', 'Y = X * 2')

kafkaProps = new Properties()
kafkaProps.put('bootstrap.servers', 'redpanda:9092')

stopPublishingSixArg = KafkaTools.produceFromTable(
    sourceSixArg,
    kafkaProps,
    'six-arg-topic',
    KafkaTools.Produce.simpleSpec('X'),
    KafkaTools.Produce.simpleSpec('Y'),
    false
)
```

The following example calls `run` on each `Runnable` returned by the previous examples, which stops publishing to Kafka.

```groovy docker-config=kafka test-set=1 order=null
stopPublishing.run()
stopPublishingGroup.run()
stopPublishingRouted.run()
stopPublishingSixArg.run()
```

## Related documentation

- [A Kafka introduction: basic terms](../../../conceptual/kafka-basic-terms.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [Connect to a Kafka stream](../../../how-to-guides/data-import-export/kafka-stream.md)
- [`consumeToTable`](./consumeToTable.md)
- [`lastBy`](../../table-operations/group-and-aggregate/lastBy.md)
- [`timeTable`](../../table-operations/create/timeTable.md)
- [`KafkaTools` Javadoc](/core/javadoc/io/deephaven/kafka/KafkaTools.html#produceFromTable(io.deephaven.kafka.KafkaPublishOptions))
- [`KafkaPublishOptions` Javadoc](/core/javadoc/io/deephaven/kafka/KafkaPublishOptions.html)
- [`KafkaTools.Produce` Javadoc](/core/javadoc/io/deephaven/kafka/KafkaTools.Produce.html)
- [`ColumnName` Javadoc](/core/javadoc/io/deephaven/api/ColumnName.html)
