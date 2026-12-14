---
title: consume_to_partitioned_table
---

The `consume_to_partitioned_table` method reads a Kafka stream into an in-memory [partitioned table](../../../how-to-guides/partitioned-tables.md) that has one constituent table per consumed Kafka partition. It is in the [`deephaven.stream.kafka.consumer`](/core/pydoc/code/deephaven.stream.kafka.consumer.html) module, which is also available as `deephaven.kafka_consumer`. The examples on this page import it as `kc`.

## Syntax

```python syntax
consume_to_partitioned_table(
  kafka_config: dict,
  topic: str,
  partitions: Sequence[int] | None = None,
  offsets: dict[int, int] | None = None,
  key_spec: KeyValueSpec | None = None,
  value_spec: KeyValueSpec | None = None,
  table_type: TableType | None = None,
) -> PartitionedTable
```

## Parameters

<ParamTable>
<Param name="kafka_config" type="dict">

Configuration for the Kafka consumer and the resulting table. Deephaven passes all of these properties to the constructor of `org.apache.kafka.clients.consumer.KafkaConsumer`, so any `KafkaConsumer` configuration also goes in this dictionary.

Properties whose names start with `deephaven.` configure the resulting table:

- `deephaven.key.column.name` names the key column when `key_spec` is [`KeyValueSpec.FROM_PROPERTIES`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.KeyValueSpec) (see `key_spec`).
- `deephaven.key.column.type` sets the key column's type when `key_spec` is `KeyValueSpec.FROM_PROPERTIES` or a [`simple_spec`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.simple_spec) created without a `data_type`. It accepts `short`, `int`, `long`, `float`, `double`, `byte[]`, or `String` (also `string`).
- `deephaven.value.column.name` and `deephaven.value.column.type` do the same for the value column and `value_spec`.
- `deephaven.partition.column.name`, `deephaven.offset.column.name`, `deephaven.timestamp.column.name`, `deephaven.receivetime.column.name`, `deephaven.keybytes.column.name`, and `deephaven.valuebytes.column.name` name the columns for the standard Kafka data fields. The [standard data fields](../../../how-to-guides/data-import-export/kafka-stream.md#standard-data-fields) table lists each column's default.

To leave out a column that is present by default, set its property to an empty string (`""`), not `None`.

</Param>
<Param name="topic" type="str">

The Kafka topic name.

</Param>
<Param name="partitions" type="Sequence[int] | None" optional>

A sequence of partition numbers to consume. The default, `None`, consumes all partitions. For example, `partitions=[1, 3, 5]` consumes only partitions 1, 3, and 5. At least one listed partition must exist in the topic. Otherwise, the call raises an error.

</Param>
<Param name="offsets" type="dict[int, int] | None" optional>

The offset at which to start consuming each partition. Use one of the following constants from [`deephaven.stream.kafka.consumer`](/core/pydoc/code/deephaven.stream.kafka.consumer.html), or a dict:

- `ALL_PARTITIONS_DONT_SEEK` (default) - Start each partition without seeking, so Kafka picks the starting offset:
  - If `group.id` is set and the group has a committed offset, Kafka starts there.
  - Otherwise, Kafka applies its `auto.offset.reset` setting. Its default, `latest`, starts at the end of the partition.
- `ALL_PARTITIONS_SEEK_TO_END` - Start at the end of every partition, so the consumer receives only messages produced after this call.
- `ALL_PARTITIONS_SEEK_TO_BEGINNING` - Go to the oldest available message for every partition.
- `{partition: offset, ...}` - Map partition numbers to numeric offsets or to one of the constants `DONT_SEEK`, `SEEK_TO_END`, or `SEEK_TO_BEGINNING`. Partitions that are not in the map start without seeking, as with `DONT_SEEK`.
  - For example, `{1: kc.SEEK_TO_END, 3: kc.SEEK_TO_BEGINNING, 5: 27}` means:
    - Start at the end of partition 1, so the consumer receives only new messages.
    - Go to the oldest available message in partition 3.
    - Start with offset 27 in partition 5.

</Param>
<Param name="key_spec" type="KeyValueSpec | None" optional>

A [`KeyValueSpec`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.KeyValueSpec) that specifies how to map the key field in Kafka messages to table columns. Use one of the following from [`deephaven.stream.kafka.consumer`](/core/pydoc/code/deephaven.stream.kafka.consumer.html):

- [`simple_spec`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.simple_spec) - Creates a spec that defines how a single column receives a key or value field from a Kafka message when consuming a Kafka stream.
- [`avro_spec`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.avro_spec) - Creates a spec that defines how to use an Avro schema when consuming a Kafka stream. The schema is either a JSON-encoded Avro schema string or a subject name to fetch from the [schema registry](../../../how-to-guides/data-import-export/kafka-stream.md#read-kafka-topic-in-avro-format) at the URL set by the `schema.registry.url` property in `kafka_config`.
- [`json_spec`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.json_spec) - Creates a spec for how to use JSON data when consuming a Kafka stream.
- [`protobuf_spec`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.protobuf_spec) - Creates a spec for parsing a Kafka Protobuf stream. Uses the `schema`, `schema_version`, and `schema_message_name` to fetch the schema from the [schema registry](../../../how-to-guides/data-import-export/kafka-stream.md#read-kafka-topic-in-avro-format) at the URL set by the `schema.registry.url` property in `kafka_config`, or uses `message_class` to get the schema from the classpath.
- [`object_processor_spec`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.object_processor_spec) - Creates a spec from a named object processor provider, an object that tells Deephaven how to parse each message into columns. For example, [`jackson.provider`](/core/pydoc/code/deephaven.json.jackson.html) parses JSON.
- [`KeyValueSpec.IGNORE`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.KeyValueSpec) - Ignore the field in the Kafka event. `key_spec` and `value_spec` cannot both be `KeyValueSpec.IGNORE`.
- `KeyValueSpec.FROM_PROPERTIES` (default) - Creates a single key column from `kafka_config` entries:
  - **Name:** `deephaven.key.column.name`, or `KafkaKey` if that entry is not set.
  - **Type:** `deephaven.key.column.type` (see `kafka_config` for the accepted types). If that entry is not set, the type comes from `key.deserializer`. Deephaven recognizes the numeric, byte-array, `UUID`, `ByteBuffer`, and `Bytes` deserializers. It does not recognize `StringDeserializer`, so for a `String` column, set `deephaven.key.column.type` to `String`.
  - **Errors:** `consume_to_partitioned_table` raises an error if neither entry is set, or if the entry it uses names an unsupported type or deserializer.

  See [Name key and value columns with properties](../../../how-to-guides/data-import-export/kafka-stream.md#name-key-and-value-columns-with-properties).

</Param>
<Param name="value_spec" type="KeyValueSpec | None" optional>

A `KeyValueSpec` that specifies how to map the value field in Kafka messages to table columns. Use one of the following from `deephaven.stream.kafka.consumer`:

- [`simple_spec`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.simple_spec) - Creates a spec that defines how a single column receives a key or value field from a Kafka message when consuming a Kafka stream.
- [`avro_spec`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.avro_spec) - Creates a spec that defines how to use an Avro schema when consuming a Kafka stream. The schema is either a JSON-encoded Avro schema string or a subject name to fetch from the [schema registry](../../../how-to-guides/data-import-export/kafka-stream.md#read-kafka-topic-in-avro-format) at the URL set by the `schema.registry.url` property in `kafka_config`.
- [`json_spec`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.json_spec) - Creates a spec for how to use JSON data when consuming a Kafka stream.
- [`protobuf_spec`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.protobuf_spec) - Creates a spec for parsing a Kafka Protobuf stream. Uses the `schema`, `schema_version`, and `schema_message_name` to fetch the schema from the [schema registry](../../../how-to-guides/data-import-export/kafka-stream.md#read-kafka-topic-in-avro-format) at the URL set by the `schema.registry.url` property in `kafka_config`, or uses `message_class` to get the schema from the classpath.
- [`object_processor_spec`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.object_processor_spec) - Creates a spec from a named object processor provider, an object that tells Deephaven how to parse each message into columns. For example, [`jackson.provider`](/core/pydoc/code/deephaven.json.jackson.html) parses JSON.
- [`KeyValueSpec.IGNORE`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.KeyValueSpec) - Ignore the field in the Kafka event. `key_spec` and `value_spec` cannot both be `KeyValueSpec.IGNORE`.
- `KeyValueSpec.FROM_PROPERTIES` (default) - Creates a single value column from `kafka_config` entries:
  - **Name:** `deephaven.value.column.name`, or `KafkaValue` if that entry is not set.
  - **Type:** `deephaven.value.column.type` (see `kafka_config` for the accepted types). If that entry is not set, the type comes from `value.deserializer`. Deephaven recognizes the numeric, byte-array, `UUID`, `ByteBuffer`, and `Bytes` deserializers. It does not recognize `StringDeserializer`, so for a `String` column, set `deephaven.value.column.type` to `String`.
  - **Errors:** `consume_to_partitioned_table` raises an error if neither entry is set, or if the entry it uses names an unsupported type or deserializer.

  See [Name key and value columns with properties](../../../how-to-guides/data-import-export/kafka-stream.md#name-key-and-value-columns-with-properties).

</Param>
<Param name="table_type" type="TableType | None" optional>

A [`TableType`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.TableType) that specifies the type of each constituent table. Create one with:

- `TableType.append` - Create an [append-only](../../../conceptual/table-types.md#specialization-1-append-only) table.
- `TableType.blink` (default) - Create a [blink](../../../conceptual/table-types.md#specialization-3-blink) table.
- `TableType.ring(N)` - Create a [ring](../../../conceptual/table-types.md#specialization-4-ring) table of size `N`.

</Param>
</ParamTable>

## Returns

A live [partitioned table](../../../how-to-guides/partitioned-tables.md) with one constituent table per consumed topic partition:

- The key column, `Partition`, holds the Kafka partition number of each constituent.
- `table_type` sets the type of each constituent.
- By default, each constituent has `KafkaPartition`, `KafkaOffset`, and `KafkaTimestamp` columns, followed by the columns that `key_spec` and `value_spec` define.

Raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) if the consumer cannot be created, for example when `key_spec` and `value_spec` are both `KeyValueSpec.IGNORE`, when the type of a `KeyValueSpec.FROM_PROPERTIES` column cannot be determined, or when no listed partition exists in the topic.

## Examples

Both examples connect to `redpanda:9092`, the address of the Redpanda broker in the example [Docker Compose setup](../../../how-to-guides/data-import-export/kafka-stream.md#launch-kafka-with-deephaven).

### JSON values

In the following example, `consume_to_partitioned_table` reads the Kafka topic `orders` into a [partitioned table](../../../how-to-guides/partitioned-tables.md). It ignores the Kafka key with [`KeyValueSpec.IGNORE`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.KeyValueSpec) and parses the JSON value with [`json_spec`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.json_spec), which maps the JSON fields `jsymbol`, `jside`, `jprice`, `jqty`, and `jts` to the `Symbol`, `Side`, `Price`, `Qty`, and `Tstamp` columns.

The call omits `partitions` and `offsets`, so the consumer reads all partitions and uses the default `ALL_PARTITIONS_DONT_SEEK` offsets. [`TableType.append`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.TableType) makes each constituent an [append-only](../../../conceptual/table-types.md#specialization-1-append-only) table instead of the default [blink](../../../conceptual/table-types.md#specialization-3-blink) table.

```python docker-config=kafka ticking-table order=null
from deephaven import kafka_consumer as kc
from deephaven import dtypes as dht

pt = kc.consume_to_partitioned_table(
    {"bootstrap.servers": "redpanda:9092"},
    "orders",
    key_spec=kc.KeyValueSpec.IGNORE,
    value_spec=kc.json_spec(
        {
            "Symbol": dht.string,
            "Side": dht.string,
            "Price": dht.double,
            "Qty": dht.int64,
            "Tstamp": dht.Instant,
        },
        mapping={
            "jsymbol": "Symbol",
            "jside": "Side",
            "jprice": "Price",
            "jqty": "Qty",
            "jts": "Tstamp",
        },
    ),
    table_type=kc.TableType.append(),
)
```

### JSON values with a Jackson provider

The following example also reads the JSON-formatted Kafka topic `orders` into a partitioned table. It parses the value with [`object_processor_spec`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.object_processor_spec) and a [Jackson provider](/core/pydoc/code/deephaven.json.jackson.html), which names each column after its JSON field.

The `jts` field uses the Python `datetime` type, which maps to [`instant_val`](/core/pydoc/code/deephaven.json.html#deephaven.json.instant_val). `instant_val` expects an ISO-8601 string such as `"2009-02-13T23:31:30.123456789Z"`. If `jts` holds a numeric epoch timestamp, replace `datetime` with `instant_val(number_format="ms")` or the matching unit.

To rename the columns in every constituent table, the example applies a [`view`](../../table-operations/select/view.md) through the partitioned table's [`proxy`](../../table-operations/partitioned-tables/proxy.md):

- The `view` keeps the `KafkaPartition`, `KafkaOffset`, and `KafkaTimestamp` columns and renames the JSON columns.
- The proxy's `target` attribute returns the resulting partitioned table.

Each constituent has the same columns as in [JSON values](#json-values).

```python docker-config=kafka ticking-table order=null
from deephaven import kafka_consumer as kc
from deephaven.json import jackson
from datetime import datetime

pt = (
    kc.consume_to_partitioned_table(
        {"bootstrap.servers": "redpanda:9092"},
        "orders",
        key_spec=kc.KeyValueSpec.IGNORE,
        value_spec=kc.object_processor_spec(
            jackson.provider(
                {
                    "jsymbol": str,
                    "jside": str,
                    "jprice": float,
                    "jqty": int,
                    "jts": datetime,
                }
            )
        ),
        table_type=kc.TableType.append(),
    )
    .proxy()
    .view(
        [
            "KafkaPartition",
            "KafkaOffset",
            "KafkaTimestamp",
            "Symbol = jsymbol",
            "Side = jside",
            "Price = jprice",
            "Qty = jqty",
            "Tstamp = jts",
        ]
    )
    .target
)
```

## Related documentation

- [Deephaven's table types](../../../conceptual/table-types.md)
- [Connect to a Kafka stream](../../../how-to-guides/data-import-export/kafka-stream.md)
- [Create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [`consume`](./consume.md)
- [`produce`](./produce.md)
- [`proxy`](../../table-operations/partitioned-tables/proxy.md)
- [`view`](../../table-operations/select/view.md)
- [`consume_to_partitioned_table` Pydoc](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.consume_to_partitioned_table)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [`deephaven.json.jackson` Pydoc](/core/pydoc/code/deephaven.json.jackson.html)
- [`instant_val` Pydoc](/core/pydoc/code/deephaven.json.html#deephaven.json.instant_val)
- [`KafkaTools` Javadoc](/core/javadoc/io/deephaven/kafka/KafkaTools.html#consumeToPartitionedTable(java.util.Properties,java.lang.String,java.util.function.IntPredicate,java.util.function.IntToLongFunction,io.deephaven.kafka.KafkaTools.Consume.KeyOrValueSpec,io.deephaven.kafka.KafkaTools.Consume.KeyOrValueSpec,io.deephaven.kafka.KafkaTools.TableType))
