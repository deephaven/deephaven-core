---
title: Does `deephaven.stream.kafka` use the Confluent consumer under the hood?
---

It uses Confluent's build of the Java Kafka client, not the `confluent-kafka` Python package.

[`deephaven.stream.kafka`](/core/pydoc/code/deephaven.stream.kafka.html) is a Python wrapper around Deephaven's Java Kafka integration. That integration reads topics with the Apache Kafka [`KafkaConsumer`](https://kafka.apache.org/documentation/#consumerapi) class, which it gets from the Confluent Community distribution of the client library. It also uses Confluent's Avro and Protobuf serializers, which work with a schema registry.

This affects how you configure a consumer. The dictionary you pass to [`consume`](../data-import-export/Kafka/consume.md) takes the Java client's [consumer configuration properties](https://kafka.apache.org/documentation/#consumerconfigs). Options that exist only in the `confluent-kafka` package have no effect.

To get started, see [Connect to a Kafka stream](../../how-to-guides/data-import-export/kafka-stream.md).

> [!NOTE]
> These FAQ pages contain answers to questions about Deephaven Community Core that our users have asked in our [Community Slack](/slack). If you have a question that is not in our documentation, [join our Community](/slack) and we'll be happy to help!
