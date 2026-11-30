---
title: How do I fix client errors saying "Received message larger than max"?
---

_I have a client query that gives an error `Received message larger than max`. How can I fix this?_

The Python client's [gRPC](https://grpc.io) channel has a default receive limit of 4 MiB. When a response exceeds this limit, the client fails with `Received message larger than max`. The Deephaven server accepts messages up to 100 MiB by default.

The `client_opts` parameter applies to both the gRPC channel and the [Arrow Flight](https://arrow.apache.org/docs/format/Flight.html) connection. Arrow Flight's own default receive limit is unlimited, so only the gRPC receive limit normally needs raising:

### Python client

```python skip-test
import pydeephaven

session = pydeephaven.Session(
    host="localhost",
    port=10000,
    client_opts=[
        ("grpc.max_receive_message_length", 200 * 1024 * 1024),  # 200 MiB
    ],
)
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
