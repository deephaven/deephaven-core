//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.iceberg.util;

import org.apache.iceberg.aws.AwsClientFactories;
import org.apache.iceberg.aws.AwsClientFactory;
import org.apache.iceberg.aws.AwsClientProperties;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.glue.GlueClient;
import software.amazon.awssdk.services.s3.S3Client;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Checks that the runtime classpath has the HTTP client that Iceberg uses by default.
 */
class IcebergDefaultAwsClientsTest {

    private static final AwsClientFactory FACTORY =
            AwsClientFactories.from(Map.of(AwsClientProperties.CLIENT_REGION, "us-east-1"));

    @Test
    void s3() {
        try (final S3Client client = FACTORY.s3()) {
            assertThat(client).isNotNull();
        }
    }

    @Test
    void glue() {
        try (final GlueClient client = FACTORY.glue()) {
            assertThat(client).isNotNull();
        }
    }
}
