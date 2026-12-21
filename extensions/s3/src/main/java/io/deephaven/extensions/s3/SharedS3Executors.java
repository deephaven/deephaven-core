//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.s3;

import io.deephaven.util.annotations.InternalUseOnly;
import org.jetbrains.annotations.NotNull;
import software.amazon.awssdk.core.client.builder.SdkAsyncClientBuilder;
import software.amazon.awssdk.core.client.builder.SdkClientBuilder;
import software.amazon.awssdk.core.client.config.ClientAsyncConfiguration;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.core.client.config.SdkAdvancedAsyncClientOption;
import software.amazon.awssdk.utils.ThreadFactoryBuilder;

import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

import static io.deephaven.util.thread.ThreadHelpers.getOrComputeThreadCountProperty;

/**
 * JVM-wide executors shared by every AWS S3 client Deephaven builds, so that each client does not start its own thread
 * pools. The SDK does not shut these executors down when a client is closed.
 */
@InternalUseOnly
public final class SharedS3Executors {

    private static final int NUM_FUTURE_COMPLETION_THREADS =
            getOrComputeThreadCountProperty("S3.numFutureCompletionThreads", -1);
    private static final int NUM_SCHEDULED_EXECUTOR_THREADS =
            getOrComputeThreadCountProperty("S3.numScheduledExecutorThreads", 5);

    private static volatile Executor futureCompletionExecutor;
    private static volatile ScheduledExecutorService scheduledExecutor;

    private SharedS3Executors() {}

    /**
     * Sets the shared scheduled executor on {@code builder}, keeping its other overrides.
     */
    public static <Builder extends SdkClientBuilder<Builder, Client>, Client> void applyScheduledExecutor(
            @NotNull final Builder builder) {
        final ClientOverrideConfiguration.Builder configBuilder = null != builder.overrideConfiguration()
                ? builder.overrideConfiguration().toBuilder()
                : ClientOverrideConfiguration.builder();
        builder.overrideConfiguration(configBuilder.scheduledExecutorService(ensureScheduledExecutor()).build());
    }

    /**
     * Sets the shared future-completion executor on {@code builder}.
     */
    public static <Builder extends SdkAsyncClientBuilder<Builder, Client>, Client> void applyFutureCompletionExecutor(
            @NotNull final Builder builder) {
        builder.asyncConfiguration(ClientAsyncConfiguration.builder()
                .advancedOption(SdkAdvancedAsyncClientOption.FUTURE_COMPLETION_EXECUTOR,
                        ensureAsyncFutureCompletionExecutor())
                .build());
    }

    /**
     * The following executor will be used to complete the futures returned by the async client. This is a shared
     * executor across all clients with fixed number of threads. This pattern is inspired by the default executor used
     * by the SDK
     * ({@code software.amazon.awssdk.core.client.builder.SdkDefaultClientBuilder#resolveAsyncFutureCompletionExecutor})
     *
     */
    private static Executor ensureAsyncFutureCompletionExecutor() {
        if (futureCompletionExecutor == null) {
            synchronized (SharedS3Executors.class) {
                if (futureCompletionExecutor == null) {
                    futureCompletionExecutor = Executors.newFixedThreadPool(NUM_FUTURE_COMPLETION_THREADS,
                            new ThreadFactoryBuilder().threadNamePrefix("s3-async-future-completion").build());
                }
            }
        }
        return futureCompletionExecutor;
    }

    /**
     * The following executor will be used to schedule tasks for the async client, such as timeouts and retries. This is
     * a shared executor across all clients with fixed number of threads. This pattern is inspired by the default
     * executor used by the SDK
     * ({@code software.amazon.awssdk.core.client.builder.SdkDefaultClientBuilder#resolveScheduledExecutorService}).
     */
    private static ScheduledExecutorService ensureScheduledExecutor() {
        if (scheduledExecutor == null) {
            synchronized (SharedS3Executors.class) {
                if (scheduledExecutor == null) {
                    scheduledExecutor = Executors.newScheduledThreadPool(NUM_SCHEDULED_EXECUTOR_THREADS,
                            new ThreadFactoryBuilder().threadNamePrefix("s3-scheduled-executor").build());
                }
            }
        }
        return scheduledExecutor;
    }
}
