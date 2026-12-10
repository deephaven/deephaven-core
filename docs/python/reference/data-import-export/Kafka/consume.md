---
title: consume
---

`consume` reads a Kafka stream into an in-memory table. It is in the [`deephaven.stream.kafka.consumer`](/core/pydoc/code/deephaven.stream.kafka.consumer.html) module, which is also available as `deephaven.kafka_consumer`. The examples on this page import it as `kc`.

## Syntax

```python syntax
consume(
  kafka_config: dict,
  topic: str,
  partitions: Sequence[int] | None = None,
  offsets: dict[int, int] | None = None,
  key_spec: KeyValueSpec | None = None,
  value_spec: KeyValueSpec | None = None,
  table_type: TableType | None = None,
) -> Table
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

A sequence of partition numbers to subscribe to. The default, `None`, subscribes to all partitions. For example, `partitions=[1, 3, 5]` listens only to partitions 1, 3, and 5.

</Param>
<Param name="offsets" type="dict[int, int] | None" optional>

The offset at which to start consuming each partition. The default, `None`, works the same as `ALL_PARTITIONS_DONT_SEEK`. Use one of the following constants from [`deephaven.stream.kafka.consumer`](/core/pydoc/code/deephaven.stream.kafka.consumer.html):

- `ALL_PARTITIONS_DONT_SEEK` (default) - Start each partition without seeking, so Kafka picks the starting offset:
  - If `group.id` is set and the group has a committed offset, Kafka starts there.
  - Otherwise, Kafka applies its `auto.offset.reset` setting. Its default, `latest`, starts at the end of the partition.
- `ALL_PARTITIONS_SEEK_TO_END` - Start at the end of every partition, so the table receives only messages produced after this call.
- `ALL_PARTITIONS_SEEK_TO_BEGINNING` - Go to the oldest available message for every partition.
- `{partition: offset, ...}` - Map partition numbers to numeric offsets or one of the constants `DONT_SEEK`, `SEEK_TO_END`, `SEEK_TO_BEGINNING`. Partitions that are not in the map start without seeking, as with `DONT_SEEK`.
  - For example, `{1: kc.SEEK_TO_END, 3: kc.SEEK_TO_BEGINNING, 5: 27}` means:
    - Start at the end of partition 1, so the table receives only new messages.
    - Go to the oldest available message in partition 3.
    - Start with offset 27 in partition 5.

</Param>
<Param name="key_spec" type="KeyValueSpec | None" optional>

A [`KeyValueSpec`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.KeyValueSpec) that specifies how to map the key field in Kafka messages to table columns. Use any of the following from [`deephaven.stream.kafka.consumer`](/core/pydoc/code/deephaven.stream.kafka.consumer.html):

- [`simple_spec`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.simple_spec) - Creates a spec that defines how a single column receives a key or value field from a Kafka message when consuming a Kafka stream.
- [`avro_spec`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.avro_spec) - Creates a spec that defines how to use an Avro schema when consuming a Kafka stream. The schema is either a JSON-encoded Avro schema string or a subject name to fetch from the [schema registry](../../../how-to-guides/data-import-export/kafka-stream.md#read-kafka-topic-in-avro-format) at the URL set by the `schema.registry.url` property in `kafka_config`.
- [`json_spec`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.json_spec) - Creates a spec for how to use JSON data when consuming a Kafka stream.
- [`protobuf_spec`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.protobuf_spec) - Creates a spec for parsing a Kafka Protobuf stream. Uses the `schema`, `schema_version`, and `schema_message_name` to fetch the schema from the [schema registry](../../../how-to-guides/data-import-export/kafka-stream.md#read-kafka-topic-in-avro-format) at the URL set by the `schema.registry.url` property in `kafka_config`, or uses `message_class` to get the schema from the classpath.
- [`object_processor_spec`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.object_processor_spec) - Creates a spec from a named object processor provider, an object that tells Deephaven how to parse each message into columns. For example, [`jackson.provider`](/core/pydoc/code/deephaven.json.jackson.html) parses JSON.
- [`KeyValueSpec.IGNORE`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.KeyValueSpec) - Ignore the field in the Kafka event. `key_spec` and `value_spec` cannot both be `KeyValueSpec.IGNORE`.
- `KeyValueSpec.FROM_PROPERTIES` (default) - Creates a single key column from `kafka_config` entries:
  - **Name:** `deephaven.key.column.name`, or `KafkaKey` if that entry is not set.
  - **Type:** `deephaven.key.column.type` (see `kafka_config` for the accepted types). If that entry is not set, the type comes from `key.deserializer`. Deephaven recognizes the numeric, byte-array, `UUID`, `ByteBuffer`, and `Bytes` deserializers. It does not recognize `StringDeserializer`, so for a `String` column, set `deephaven.key.column.type` to `String`.
  - **Errors:** `consume` raises an error if neither entry is set, or if the entry it uses names an unsupported type or deserializer.

  See [Name key and value columns with properties](../../../how-to-guides/data-import-export/kafka-stream.md#name-key-and-value-columns-with-properties).

</Param>
<Param name="value_spec" type="KeyValueSpec | None" optional>

A `KeyValueSpec` that specifies how to map the value field in Kafka messages to table columns. Accepts the same specs as `key_spec`. With `KeyValueSpec.FROM_PROPERTIES`, the value properties apply instead of the key properties:

- `KeyValueSpec.FROM_PROPERTIES` (default) - Creates a single value column from `kafka_config` entries:
  - **Name:** `deephaven.value.column.name`, or `KafkaValue` if that entry is not set.
  - **Type:** `deephaven.value.column.type` (see `kafka_config` for the accepted types). If that entry is not set, the type comes from `value.deserializer`. Deephaven recognizes the numeric, byte-array, `UUID`, `ByteBuffer`, and `Bytes` deserializers. It does not recognize `StringDeserializer`, so for a `String` column, set `deephaven.value.column.type` to `String`.
  - **Errors:** `consume` raises an error if neither entry is set, or if the entry it uses names an unsupported type or deserializer.

  See [Name key and value columns with properties](../../../how-to-guides/data-import-export/kafka-stream.md#name-key-and-value-columns-with-properties).

</Param>
<Param name="table_type" type="TableType | None" optional>

A [`TableType`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.TableType) that specifies the type of the resulting table. Create one with:

- `TableType.append` - Create an [append-only](../../../conceptual/table-types.md#specialization-1-append-only) table.
- `TableType.blink` (default) - Create a [blink](../../../conceptual/table-types.md#specialization-3-blink) table.
- `TableType.ring(N)` - Create a [ring](../../../conceptual/table-types.md#specialization-4-ring) table of size `N`.

</Param>
</ParamTable>

## Returns

A live table that updates as `consume` reads messages from the topic. `table_type` sets the type of the table.

Raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) if the consumer cannot be created, for example when `key_spec` and `value_spec` are both `KeyValueSpec.IGNORE`, or when the type of a `KeyValueSpec.FROM_PROPERTIES` column cannot be determined.

## Examples

In these examples, `redpanda:9092` is the address of the [Redpanda](https://github.com/redpanda-data/redpanda) broker in the example [Docker Compose setup](../../../how-to-guides/data-import-export/kafka-stream.md#launch-kafka-with-deephaven).

### Key and value types from properties

In the following example, `consume` reads the Kafka topic `testTopic` into a Deephaven table. Only the first two positional arguments are required.

- The first positional argument is the Kafka consumer configuration. It gives the underlying Kafka library information about the Kafka infrastructure, and it also configures the resulting table.
  - `bootstrap.servers` gives the host and port of the Kafka server to use to bootstrap the subscription.
  - `deephaven.key.column.type` and `deephaven.value.column.type` set the types of the `KafkaKey` and `KafkaValue` columns, because `key_spec` and `value_spec` default to [`KeyValueSpec.FROM_PROPERTIES`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.KeyValueSpec). Without them, or a recognized `key.deserializer` and `value.deserializer`, `consume` raises an error.
- The second positional argument is the name of the topic (`testTopic`).

```python docker-config=kafka ticking-table order=null
from deephaven import kafka_consumer as kc

result = kc.consume(
    {
        "bootstrap.servers": "redpanda:9092",
        "deephaven.key.column.type": "String",
        "deephaven.value.column.type": "String",
    },
    "testTopic",
)
```

![The above `result` table](../../../assets/reference/data-import-export/kafka1.png)

### Simple key and value specs

In the following example, `consume` reads the Kafka topic `share_price`, explicitly sets `partitions` and `offsets` to their default values, and defines a specific `key_spec`, `value_spec`, and `table_type`.

- `partitions` is set to `None`, which listens to all partitions.
- `offsets` is set to `ALL_PARTITIONS_DONT_SEEK`, which starts without seeking.
- `key_spec` is set to [`simple_spec("Symbol", dht.string)`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.simple_spec), which expects messages with a Kafka key field of type `string` and creates a `Symbol` column to store the information.
- `value_spec` is set to `simple_spec("Price", dht.double)`, which expects messages with a Kafka value field of type `double` and creates a `Price` column to store the information.
- `table_type` is set to [`TableType.append`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.TableType), which creates an append-only table.

```python docker-config=kafka ticking-table order=null
from deephaven import kafka_consumer as kc
import deephaven.dtypes as dht

result = kc.consume(
    {"bootstrap.servers": "redpanda:9092"},
    "share_price",
    partitions=None,
    offsets=kc.ALL_PARTITIONS_DONT_SEEK,
    key_spec=kc.simple_spec("Symbol", dht.string),
    value_spec=kc.simple_spec("Price", dht.double),
    table_type=kc.TableType.append(),
)
```

![The above `result` table](../../../assets/reference/data-import-export/kafka2.png)

### Drop the partition and key columns

In the following example, `consume` reads the Kafka topic `share_price` without the partition column or a key column.

- `deephaven.partition.column.name` is set to an empty string (`""`), so the result table does not include a column for the partition field.
- `key_spec` is set to [`KeyValueSpec.IGNORE`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.KeyValueSpec), so the result table does not include a column for the Kafka field `key`.

```python docker-config=kafka ticking-table order=null
from deephaven import kafka_consumer as kc
import deephaven.dtypes as dht

result = kc.consume(
    {"bootstrap.servers": "redpanda:9092", "deephaven.partition.column.name": ""},
    "share_price",
    key_spec=kc.KeyValueSpec.IGNORE,
    value_spec=kc.simple_spec("Price", dht.double),
)
```

![The above `result` table](../../../assets/reference/data-import-export/kafka3.png)

### JSON values

In the following example, `consume` reads the Kafka topic `orders` in JSON format. [`json_spec`](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.json_spec) maps the JSON fields `jsymbol`, `jside`, `jprice`, and `jqty` to the `Symbol`, `Side`, `Price`, and `Qty` columns.

```python docker-config=kafka ticking-table order=null
from deephaven import kafka_consumer as kc
import deephaven.dtypes as dht

result = kc.consume(
    {"bootstrap.servers": "redpanda:9092"},
    "orders",
    key_spec=kc.KeyValueSpec.IGNORE,
    value_spec=kc.json_spec(
        {
            "Symbol": dht.string,
            "Side": dht.string,
            "Price": dht.double,
            "Qty": dht.int64,
        },
        mapping={
            "jsymbol": "Symbol",
            "jside": "Side",
            "jprice": "Price",
            "jqty": "Qty",
        },
    ),
    table_type=kc.TableType.append(),
)
```

![The above `result` table](../../../assets/reference/data-import-export/kafka4.png)

### JSON values with a Jackson provider

The following example also reads the Kafka topic `orders` in JSON format, but this time it uses a [Jackson provider](/core/pydoc/code/deephaven.json.jackson.html) object processor specification. The Jackson provider names each column after its JSON field, so the example renames the columns with [`rename_columns`](../../table-operations/select/rename-columns.md). The result has the same columns as the result of the previous example.

```python docker-config=kafka ticking-table order=null
from deephaven import kafka_consumer as kc
from deephaven.json import jackson

result = kc.consume(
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
            }
        )
    ),
    table_type=kc.TableType.append(),
).rename_columns(["Symbol = jsymbol", "Side = jside", "Price = jprice", "Qty = jqty"])
```

### Avro values

In the following example, `consume` reads the Kafka topic `share_price` in Avro format, using version `1` of the `share_price_record` schema from the schema registry. The `schema.registry.url` property gives the URL of the schema registry. This example assumes that a schema with the subject name `share_price_record` is registered in the schema registry.

<!-- skip-test: the documentation test environment's schema registry has no share_price_record schema. -->

```python skip-test
from deephaven import kafka_consumer as kc

result = kc.consume(
    {
        "bootstrap.servers": "redpanda:9092",
        "schema.registry.url": "http://redpanda:8081",
    },
    "share_price",
    key_spec=kc.KeyValueSpec.IGNORE,
    value_spec=kc.avro_spec("share_price_record", schema_version="1"),
    table_type=kc.TableType.append(),
)
```

The following image shows the Avro schema that the above example reads. The result table has the `KafkaPartition`, `KafkaOffset`, and `KafkaTimestamp` columns, followed by one column for each field in the schema.

![The Avro schema that the above example reads](../../../assets/reference/data-import-export/kafka5.png)

For a Protobuf example, see [Read Kafka topic in Protobuf format](../../../how-to-guides/data-import-export/kafka-stream.md#read-kafka-topic-in-protobuf-format).

## Related documentation

- [Deephaven's table types](../../../conceptual/table-types.md)
- [Connect to a Kafka stream](../../../how-to-guides/data-import-export/kafka-stream.md)
- [`consume_to_partitioned_table`](./consume-to-partitioned-table.md)
- [`produce`](./produce.md)
- [`rename_columns`](../../table-operations/select/rename-columns.md)
- [`consume` Pydoc](/core/pydoc/code/deephaven.stream.kafka.consumer.html#deephaven.stream.kafka.consumer.consume)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [`deephaven.json.jackson` Pydoc](/core/pydoc/code/deephaven.json.jackson.html)
- [`KafkaTools.Consume` Javadoc](/core/javadoc/io/deephaven/kafka/KafkaTools.Consume.html)
