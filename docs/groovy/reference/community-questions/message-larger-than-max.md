---
id: message-larger-than-max
title: 'How do I fix "RESOURCE_EXHAUSTED: gRPC message exceeds maximum size"?'
---

_I have a client query that gives an error `RESOURCE_EXHAUSTED: gRPC message exceeds maximum size`. How can I fix this?_

The Deephaven server and the Java client each accept messages up to 100 MiB by default. When a response exceeds the client's limit, the client fails with `gRPC message exceeds maximum size`. To fix this, raise the limit on the side that reports the error:

### Java client

Set the limit with [`maxInboundMessageSize`](/core/javadoc/io/deephaven/client/impl/ClientConfig.Builder.html#maxInboundMessageSize(int)) on the [`ClientConfig`](/core/javadoc/io/deephaven/client/impl/ClientConfig.html) builder. See [Capture tables from a running server](../../how-to-guides/capture-tables.md) for a full connection example:

```groovy skip-test
import io.deephaven.client.impl.ClientConfig
import io.deephaven.uri.DeephavenTarget

def target = DeephavenTarget.of(URI.create("dh://localhost:10000"))
def clientConfig = ClientConfig.builder()
    .target(target)
    .maxInboundMessageSize(200 * 1024 * 1024) // 200 MiB
    .build()
```

### Server

Set the `grpc.maxInboundMessageSize` [configuration property](../../how-to-guides/configuration/configuration-properties.md) (in bytes). For example, to raise it to 200 MiB:

```bash
-Dgrpc.maxInboundMessageSize=209715200
```

### Alternative: fetch less data

Instead of raising the limit, you can reduce message sizes by filtering data or selecting fewer columns before fetching. For example, apply [`where`](../table-operations/filter/where.md) or [`select`](../table-operations/select/select.md) on the server side so each message carries less data.

> [!NOTE]
> These FAQ pages contain answers to questions about Deephaven Community Core that our users have asked in our [Community Slack](/slack). If you have a question that is not in our documentation, [join our Community](/slack) and we'll be happy to help!
