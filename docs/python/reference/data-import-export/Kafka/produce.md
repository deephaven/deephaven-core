---
title: produce
---

`produce` publishes the rows of a Deephaven table to a Kafka topic as Kafka messages. The table can be static or refreshing. It is in the [`deephaven.stream.kafka.producer`](/core/pydoc/code/deephaven.stream.kafka.producer.html) module, which is also available as `deephaven.kafka_producer`.

If the table is refreshing, `produce` keeps publishing as the table changes:

- Each added row produces a message.
- Each modified row produces a message when the update modifies a value column (a column in `value_spec`).
- Each removed row produces a message with a null value, unless the table is a [blink table](../../../conceptual/table-types.md#specialization-3-blink).

The source table must never modify its key columns (the columns in `key_spec`). If an update does, publishing fails. These tables meet that rule:

- A blink table.
- A table that only adds rows.
- The result of an aggregation such as [`last_by`](../../table-operations/group-and-aggregate/lastBy.md) that groups by every key column. Setting `last_by_key_columns=True` performs that aggregation.

## Syntax

```python syntax
produce(
  table: Table,
  kafka_config: dict,
  topic: str | None,
  key_spec: KeyValueSpec,
  value_spec: KeyValueSpec,
  last_by_key_columns: bool = False,
  publish_initial: bool = True,
  partition: int | None = None,
  topic_col: str | None = None,
  partition_col: str | None = None,
  timestamp_col: str | None = None,
) -> Callable[[], None]
```

## Parameters

<ParamTable>
<Param name="table" type="Table">

The source table whose rows are published to Kafka.

</Param>
<Param name="kafka_config" type="dict">

Configuration for the associated Kafka producer. Deephaven passes it to the `org.apache.kafka.clients.producer.KafkaProducer` constructor, so it can include `KafkaProducer` properties such as `bootstrap.servers`. Deephaven supplies the key and value serializers from `key_spec` and `value_spec`, so the `key.serializer` and `value.serializer` properties have no effect. When `key_spec` or `value_spec` is an `avro_spec`, include `schema.registry.url` with the URL of the schema registry.

</Param>
<Param name="topic" type="str | None">

The default topic name. If `None`, `topic_col` must be set.

</Param>
<Param name="key_spec" type="KeyValueSpec">

Specifies how to map table columns to the [key](../../../conceptual/kafka-basic-terms.md#key) of each produced Kafka message. See [key and value specification](../../../conceptual/kafka-basic-terms.md#key-and-value-specification) for how specs work. It can be any of the following, found in [`deephaven.stream.kafka.producer`](/core/pydoc/code/deephaven.stream.kafka.producer.html):

- [`simple_spec`](/core/pydoc/code/deephaven.stream.kafka.producer.html#deephaven.stream.kafka.producer.simple_spec) - Publish a single column as the message key.
- [`json_spec`](/core/pydoc/code/deephaven.stream.kafka.producer.html#deephaven.stream.kafka.producer.json_spec) - Serialize the specified columns into the message key as a JSON object.
- [`avro_spec`](/core/pydoc/code/deephaven.stream.kafka.producer.html#deephaven.stream.kafka.producer.avro_spec) - Serialize the specified columns into the message key as an Avro record, using a schema registered in a schema registry, or one that Deephaven generates from the columns and publishes there when `publish_schema=True`.
- [`KeyValueSpec.IGNORE`](/core/pydoc/code/deephaven.stream.kafka.producer.html#deephaven.stream.kafka.producer.KeyValueSpec) - Do not write a message key. `key_spec` and `value_spec` cannot both be `KeyValueSpec.IGNORE`. With no key, a removed row produces a message with a null key and a null value, so use a blink table or a table that only adds rows.

</Param>
<Param name="value_spec" type="KeyValueSpec">

Specifies how to map table columns to the [value](../../../conceptual/kafka-basic-terms.md#value) of each produced Kafka message. See [key and value specification](../../../conceptual/kafka-basic-terms.md#key-and-value-specification) for how specs work. It can be any of the following, found in `deephaven.stream.kafka.producer`:

- [`simple_spec`](/core/pydoc/code/deephaven.stream.kafka.producer.html#deephaven.stream.kafka.producer.simple_spec) - Publish a single column as the message value.
- [`json_spec`](/core/pydoc/code/deephaven.stream.kafka.producer.html#deephaven.stream.kafka.producer.json_spec) - Serialize the specified columns into the message value as a JSON object.
- [`avro_spec`](/core/pydoc/code/deephaven.stream.kafka.producer.html#deephaven.stream.kafka.producer.avro_spec) - Serialize the specified columns into the message value as an Avro record, using a schema registered in a schema registry, or one that Deephaven generates from the columns and publishes there when `publish_schema=True`.
- `KeyValueSpec.IGNORE` - Do not write a message value. `key_spec` and `value_spec` cannot both be `KeyValueSpec.IGNORE`.

</Param>
<Param name="last_by_key_columns" type="bool" optional>

- `True` - Publish only the last row for each unique key. Deephaven performs a [`last_by`](../../table-operations/group-and-aggregate/lastBy.md) on the source table, grouped by the `key_spec` columns, and publishes the result. Deephaven ignores this setting if `key_spec` is `KeyValueSpec.IGNORE`.
- `False` - (default) Publish every row.

</Param>
<Param name="publish_initial" type="bool" optional>

- `True` - (default) Publish the rows already in the table when `produce` is called, then publish later changes.
- `False` - Publish only later changes. The table must be refreshing.

</Param>
<Param name="partition" type="int | None" optional>

A partition for every message that `partition_col` does not set. `None` (default) and `0` set no partition. `partition_col` takes precedence over this parameter. When neither sets a partition, the Kafka producer chooses one, using a hash of the key if the message has a key. See [partition selection when producing](../../../conceptual/kafka-basic-terms.md#partition-selection-when-producing).

</Param>
<Param name="topic_col" type="str | None" optional>

The name of a string column that sets each message's topic. For a row where this column is null, or if `topic_col` is `None` (default), the message goes to `topic`. If `topic` is `None`, every row must have a non-null `topic_col` value. A row with no topic makes the Kafka client throw an exception, which stops publishing.

</Param>
<Param name="partition_col" type="str | None" optional>

The name of an `int32` column that sets each message's partition, taking precedence over `partition`. For a row where this column is null, or if `partition_col` is `None` (default), Deephaven uses `partition` if it is set. Otherwise, the Kafka producer chooses the partition, using a hash of the key if the message has one.

</Param>
<Param name="timestamp_col" type="str | None" optional>

The name of an `Instant` column that sets each message's timestamp. For a row where this column is null, or if `timestamp_col` is `None` (default), the producer stamps the message with its current time. The timestamp that Kafka stores depends on the topic's timestamp type:

- `CreateTime`: the broker keeps the producer's timestamp.
- `LogAppendTime`: the broker replaces it with its local time when it appends the message to its log.

</Param>
</ParamTable>

## Returns

A callback that takes no arguments. Calling it stops publishing to Kafka and releases the associated resources. Keep a reference to the callback for as long as publishing should continue.

Raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) if publishing cannot start, for example when `key_spec` and `value_spec` are both `KeyValueSpec.IGNORE`, or when `publish_initial` is `False` and `table` is not refreshing. Calling the callback raises a `DHError` if stopping fails.

## Examples

In the following example, `produce` writes to the Kafka topic `time-topic` from the table `source`. `key_spec=pk.simple_spec("X")` writes column `X` as the message key, and `value_spec=KeyValueSpec.IGNORE` writes no message value.

The second argument, `kafka_config`, sets `bootstrap.servers`, which gives the host and port of the Kafka server. The value `redpanda:9092` is the address of the [Redpanda](https://redpanda.com/) broker in the example [Docker Compose setup](../../../how-to-guides/data-import-export/kafka-stream.md#launch-kafka-with-deephaven). To connect to a different Kafka cluster, replace it with that cluster's `host:port` broker list.

```python docker-config=kafka test-set=1 ticking-table order=null
from deephaven import time_table
from deephaven.stream.kafka import producer as pk
from deephaven.stream.kafka.producer import KeyValueSpec

source = time_table("PT00:00:00.1").update(formulas=["X = i"])

stop_publishing = pk.produce(
    source,
    {"bootstrap.servers": "redpanda:9092"},
    "time-topic",
    key_spec=pk.simple_spec("X"),
    value_spec=KeyValueSpec.IGNORE,
)
```

In the following example, `produce` writes to the Kafka topic `time-topic_group` with `last_by_key_columns` set to `True`, which performs a [`last_by`](../../table-operations/group-and-aggregate/lastBy.md) on the key column `X` before writing to the topic. [`json_spec`](/core/pydoc/code/deephaven.stream.kafka.producer.html#deephaven.stream.kafka.producer.json_spec) writes both the key and the value as JSON.

```python docker-config=kafka test-set=1 ticking-table order=null
source_group = time_table("PT00:00:00.1").update(
    formulas=["X = randomInt(1, 5)", "Y = i"]
)

stop_publishing_group = pk.produce(
    source_group,
    {"bootstrap.servers": "redpanda:9092"},
    "time-topic_group",
    key_spec=pk.json_spec(["X"]),
    value_spec=pk.json_spec(
        [
            "X",
            "Y",
        ]
    ),
    last_by_key_columns=True,
)
```

In the following example, `topic_col` sends each message to the topic named in the `Topic` column: even values of `X` go to `even-topic`, and odd values go to `odd-topic`. Because every row has a topic, `topic` can be `None`. Because `publish_initial` is `False`, `produce` publishes only rows added after the call.

```python docker-config=kafka test-set=1 ticking-table order=null
source_routed = time_table("PT1s").update(
    formulas=["X = i", "Topic = X % 2 == 0 ? `even-topic` : `odd-topic`"]
)

stop_publishing_routed = pk.produce(
    source_routed,
    {"bootstrap.servers": "redpanda:9092"},
    topic=None,
    key_spec=pk.simple_spec("X"),
    value_spec=KeyValueSpec.IGNORE,
    publish_initial=False,
    topic_col="Topic",
)
```

The following example calls each callback returned by the previous examples. Calling a callback stops its publishing to Kafka.

```python docker-config=kafka test-set=1 order=null
stop_publishing()
stop_publishing_group()
stop_publishing_routed()
```

## Related documentation

- [A Kafka introduction: basic terms](../../../conceptual/kafka-basic-terms.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [Connect to a Kafka stream](../../../how-to-guides/data-import-export/kafka-stream.md)
- [`consume`](./consume.md)
- [`last_by`](../../table-operations/group-and-aggregate/lastBy.md)
- [`time_table`](../../table-operations/create/timeTable.md)
- [`produce` Pydoc](/core/pydoc/code/deephaven.stream.kafka.producer.html#deephaven.stream.kafka.producer.produce)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [`KafkaTools` Javadoc](/core/javadoc/io/deephaven/kafka/KafkaTools.html#produceFromTable(io.deephaven.kafka.KafkaPublishOptions))
