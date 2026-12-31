---
title: Why do writes to my S3-compatible store fail with a checksum error after upgrading Deephaven?
sidebar_label: Why do S3 writes fail with a checksum error?
---

_I write Parquet and Iceberg data to an S3-compatible object store. After upgrading Deephaven, writes fail with an error like `Checksum Type mismatch`. Nothing else changed. Why is this happening?_

This is expected with some S3-compatible stores. Deephaven uses the AWS SDK to write to S3, and since version 2.30.0 the SDK adds a CRC32 checksum to uploads by default. Amazon S3 supports these checksums, but some S3-compatible stores, and older versions of others, reject them. The exact error depends on the store, and it may not mention checksums. For example, some stores return `Invalid argument` with status code 403.

If you can upgrade the store to a version that supports these checksums, do so. Otherwise, tell the SDK to send checksums only when an operation requires them. Use any one of the following on the Deephaven server, then restart it:

- Environment variable: `AWS_REQUEST_CHECKSUM_CALCULATION=when_required`
- JVM system property: `-Daws.requestChecksumCalculation=when_required`
- AWS config file, in the profile that Deephaven uses: `request_checksum_calculation = when_required`

For example, with Docker Compose:

```yaml
services:
  deephaven:
    environment:
      - AWS_REQUEST_CHECKSUM_CALCULATION=when_required
```

The setting applies to both Parquet and Iceberg writes. It must be set on the server process that performs the write, not on the client.

## Iceberg bulk deletes

Iceberg bulk deletes always send a CRC32 checksum, regardless of the setting above. If your store requires a `Content-MD5` header for bulk deletes, set the Iceberg catalog property `client.legacy-md5-plugin-enabled` to `true`. This sends `Content-MD5` in addition to the CRC32 checksum.

> [!NOTE]
> These FAQ pages contain answers to questions about Deephaven Community Core that our users have asked in our [Community Slack](/slack). If you have a question that is not in our documentation, [join our Community](/slack) and we'll be happy to help!
