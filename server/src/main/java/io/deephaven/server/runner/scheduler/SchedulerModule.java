//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.server.runner.scheduler;

import dagger.Module;
import dagger.Provides;
import dagger.multibindings.ElementsIntoSet;
import io.deephaven.base.clock.Clock;
import io.deephaven.chunk.util.pools.MultiChunkPool;
import io.deephaven.configuration.Configuration;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.table.impl.util.ExecutorJobScheduler;
import io.deephaven.engine.table.impl.util.ImmediateJobScheduler;
import io.deephaven.engine.table.impl.util.JobScheduler;
import io.deephaven.engine.updategraph.UpdateGraph;
import io.deephaven.engine.updategraph.impl.PeriodicUpdateGraph;
import io.deephaven.server.barrage.BarrageMessageProducer;
import io.deephaven.server.runner.DeephavenApiServer;
import io.deephaven.server.util.Scheduler;
import io.deephaven.util.process.ProcessEnvironment;
import io.deephaven.util.thread.NamingThreadFactory;
import io.deephaven.util.thread.ThreadInitializationFactory;
import org.jetbrains.annotations.NotNull;

import javax.inject.Named;
import javax.inject.Singleton;
import java.util.Collections;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Provides the server's {@link Scheduler}, and the job schedulers, over a pool of threads, that
 * {@link BarrageMessageProducer}s write to their subscribers on.
 */
@Module
public class SchedulerModule {

    /**
     * Whether each thread of the scheduler's concurrent executor takes chunks from a dedicated {@link MultiChunkPool}.
     * When {@code false}, those threads take chunks from the pool shared by all threads without a dedicated pool.
     */
    private static final boolean CONCURRENT_DEDICATED_CHUNK_POOLS = Configuration.getInstance()
            .getBooleanWithDefault("scheduler.concurrentDedicatedChunkPools", true);

    /**
     * Whether the scheduler's serial executor thread takes chunks from a dedicated {@link MultiChunkPool}. When
     * {@code false}, it takes chunks from the pool shared by all threads without a dedicated pool.
     */
    private static final boolean SERIAL_DEDICATED_CHUNK_POOLS = Configuration.getInstance()
            .getBooleanWithDefault("scheduler.serialDedicatedChunkPools", true);

    @Provides
    @ElementsIntoSet
    static Set<ThreadInitializationFactory> primeThreadInitializers() {
        return Collections.emptySet();
    }

    @Provides
    static ThreadInitializationFactory provideThreadInitializationFactory(Set<ThreadInitializationFactory> factories) {
        return ThreadInitializationFactory.of(factories);
    }

    @Provides
    @Singleton
    public static Scheduler provideScheduler(
            final @Named(PeriodicUpdateGraph.DEFAULT_UPDATE_GRAPH_NAME) UpdateGraph updateGraph,
            final @Named("scheduler.poolSize") int poolSize,
            final ThreadInitializationFactory initializationFactory) {
        final ThreadFactory concurrentThreadFactory =
                new ThreadFactory("Scheduler-Concurrent", updateGraph, initializationFactory,
                        CONCURRENT_DEDICATED_CHUNK_POOLS);
        final ScheduledExecutorService concurrentExecutor =
                new ScheduledThreadPoolExecutor(poolSize, concurrentThreadFactory) {
                    @Override
                    protected void afterExecute(final Runnable task, final Throwable error) {
                        super.afterExecute(task, error);
                        SchedulerModule.afterExecute("concurrentExecutor", task, error);
                    }
                };

        final ThreadFactory serialThreadFactory =
                new ThreadFactory("Scheduler-Serial", updateGraph, initializationFactory,
                        SERIAL_DEDICATED_CHUNK_POOLS);
        final ExecutorService serialExecutor = new ThreadPoolExecutor(1, 1, 0L,
                TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>(), serialThreadFactory) {

            @Override
            protected void afterExecute(final Runnable task, final Throwable error) {
                super.afterExecute(task, error);
                SchedulerModule.afterExecute("serialExecutor", task, error);
            }
        };

        return new Scheduler.DelegatingImpl(serialExecutor, concurrentExecutor, Clock.system());
    }

    /**
     * Provides the supplier of the {@link JobScheduler} that {@link BarrageMessageProducer}s write each propagation
     * phase's messages to their subscribers on. Its pool of helper threads is shared by every producer, and holds at
     * most {@link BarrageMessageProducer#PROPAGATION_THREADS} less one; a propagation job's own thread writes as well,
     * so the writes of one phase never run on more than {@link BarrageMessageProducer#PROPAGATION_THREADS} threads.
     * With one thread or fewer, no pool is made, and the writes run in turn on the job's thread.
     */
    @Provides
    @Singleton
    @Named(BarrageMessageProducer.PROPAGATION_JOB_SCHEDULER)
    public static Supplier<JobScheduler> providePropagationJobScheduler(
            final @Named(PeriodicUpdateGraph.DEFAULT_UPDATE_GRAPH_NAME) UpdateGraph updateGraph,
            final ThreadInitializationFactory initializationFactory) {
        final int threads = BarrageMessageProducer.PROPAGATION_THREADS;
        if (threads <= 1) {
            return ImmediateJobScheduler::new;
        }
        final Executor helperPool = ExecutorJobScheduler.newHelperPool(threads - 1,
                new ThreadFactory("Barrage-Propagation", updateGraph, initializationFactory,
                        BarrageMessageProducer.PROPAGATION_DEDICATED_CHUNK_POOLS));
        return () -> new ExecutorJobScheduler(helperPool, threads);
    }

    private static class ThreadFactory extends NamingThreadFactory {
        private final UpdateGraph updateGraph;
        private final ThreadInitializationFactory initializationFactory;
        private final boolean dedicatedChunkPool;

        /**
         * @param dedicatedChunkPool Whether each thread takes chunks from a dedicated {@link MultiChunkPool} rather
         *        than the shared one
         */
        public ThreadFactory(final String name, final UpdateGraph updateGraph,
                final ThreadInitializationFactory initializationFactory, final boolean dedicatedChunkPool) {
            super(DeephavenApiServer.class, name);
            this.updateGraph = updateGraph;
            this.initializationFactory = initializationFactory;
            this.dedicatedChunkPool = dedicatedChunkPool;
        }

        @Override
        public Thread newThread(@NotNull final Runnable r) {
            return super.newThread(initializationFactory.createInitializer(() -> {
                if (dedicatedChunkPool) {
                    MultiChunkPool.enableDedicatedPoolForThisThread();
                }
                // noinspection resource
                ExecutionContext.getContext().withUpdateGraph(updateGraph).open();
                r.run();
            }));
        }
    }

    private static void afterExecute(final String executorType, final Runnable task, final Throwable error) {
        if (error != null) {
            report(executorType, error);
        } else if (task instanceof Future<?>) {
            try {
                // Note: this paradigm is not compatible with
                // TODO(deephaven-core#3396): Add io.deephaven.server.util.Scheduler fixed delay support
                ((Future<?>) task).get();
            } catch (final InterruptedException ignored) {
                // noinspection ResultOfMethodCallIgnored
                Thread.interrupted();
            } catch (final CancellationException ignored) {
            } catch (final ExecutionException e) {
                report(executorType, e.getCause());
            }
        }
    }

    private static void report(final String executorType, final Throwable error) {
        ProcessEnvironment.getGlobalFatalErrorReporter().report("Exception while processing " + executorType + " task",
                error);
    }
}
