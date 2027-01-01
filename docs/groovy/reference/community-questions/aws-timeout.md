---
title: Why can't I read from an S3 bucket but I can connect to it?
---

_I've got some trouble reading Parquet data from an S3 server. I can connect to the bucket, but all attempts to read data fail. Why is this happening?_

The most common cause is a timeout. If the stack trace contains a message like one of the following, the read took longer than Deephaven allows:

- `did not complete before the specified timeout`
- `Operation timeout while ... after waiting for duration ...`

Deephaven's [`S3Instructions`](/core/javadoc/io/deephaven/extensions/s3/S3Instructions.html) has separate timeouts for reading and writing. Each one limits how long a single request can take, including retries, and defaults to 2 seconds. To allow more time, set `readTimeout` or `writeTimeout` to a higher value:

```groovy skip-test
import io.deephaven.extensions.s3.S3Instructions
import io.deephaven.parquet.table.ParquetInstructions
import io.deephaven.parquet.table.ParquetTools

import java.time.Duration

s3Instructions = S3Instructions.builder()
    .regionName("us-east-1")
    .readTimeout(Duration.ofSeconds(10))
    .writeTimeout(Duration.ofSeconds(10))
    .build()

parquetInstructions = ParquetInstructions.builder()
    .setSpecialInstructions(s3Instructions)
    .build()

source = ParquetTools.readTable("s3://my-bucket/my-data.parquet", parquetInstructions)
```

Replace the region and the path with your own. If reads still time out, check that the server has a fast enough network connection to the bucket's region.

> [!NOTE]
> These FAQ pages contain answers to questions about Deephaven Community Core that our users have asked in our [Community Slack](/slack). If you have a question that is not in our documentation, [join our Community](/slack) and we'll be happy to help!
