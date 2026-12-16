//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.s3;

import org.junit.jupiter.api.Test;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.retries.StandardRetryStrategy;
import software.amazon.awssdk.retries.api.RetryStrategy;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3AsyncClientBuilder;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class SharedS3ExecutorsTest {

    /**
     * Setting the shared scheduled executor must merge into the builder's existing override configuration, not replace
     * it: {@link S3ClientFactory} sets the retry strategy and profile there first.
     */
    @Test
    void scheduledExecutorKeepsOtherOverrides() {
        final RetryStrategy retryStrategy = StandardRetryStrategy.builder().maxAttempts(7).build();
        final Duration apiCallTimeout = Duration.ofSeconds(42);
        final S3AsyncClientBuilder builder = S3AsyncClient.builder()
                .overrideConfiguration(ClientOverrideConfiguration.builder()
                        .retryStrategy(retryStrategy)
                        .apiCallTimeout(apiCallTimeout)
                        .build());

        SharedS3Executors.applyScheduledExecutor(builder);

        final ClientOverrideConfiguration config = builder.overrideConfiguration();
        assertThat(config.retryStrategy()).containsSame(retryStrategy);
        assertThat(config.apiCallTimeout()).contains(apiCallTimeout);
        assertThat(config.scheduledExecutorService()).isPresent();
    }

    /**
     * Separate builders get the same scheduled executor instance, so each new client does not start its own pool.
     */
    @Test
    void scheduledExecutorIsShared() {
        final S3AsyncClientBuilder first = S3AsyncClient.builder();
        final S3AsyncClientBuilder second = S3AsyncClient.builder();

        SharedS3Executors.applyScheduledExecutor(first);
        SharedS3Executors.applyScheduledExecutor(second);

        assertThat(first.overrideConfiguration().scheduledExecutorService())
                .containsSame(second.overrideConfiguration().scheduledExecutorService().orElseThrow());
    }
}
