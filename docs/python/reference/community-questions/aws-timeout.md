---
title: Why can't I read from an S3 bucket but I can connect to it?
---

_I've got some trouble reading Parquet data from an S3 server. I can connect to the bucket, but all attempts to read data fail. Why is this happening?_

The most common cause is a timeout. If the stack trace contains a message like one of the following, the read took longer than Deephaven allows:

- `did not complete before the specified timeout`
- `Operation timeout while ... after waiting for duration ...`

Deephaven's [`S3Instructions`](/core/pydoc/code/deephaven.experimental.s3.html#deephaven.experimental.s3.S3Instructions) has separate timeouts for reading and writing. Each one limits how long a single request can take, including retries, and defaults to 2 seconds. To allow more time, set `read_timeout` or `write_timeout` to a higher value:

```python skip-test
from deephaven import parquet
from deephaven.experimental.s3 import S3Instructions

s3_instructions = S3Instructions(
    region_name="us-east-1",
    read_timeout="PT10s",
    write_timeout="PT10s",
)

source = parquet.read(
    "s3://my-bucket/my-data.parquet", special_instructions=s3_instructions
)
```

Replace the region and the path with your own. If reads still time out, check that the server has a fast enough network connection to the bucket's region.

> [!NOTE]
> These FAQ pages contain answers to questions about Deephaven Community Core that our users have asked in our [Community Slack](/slack). If you have a question that is not in our documentation, [join our Community](/slack) and we'll be happy to help!
