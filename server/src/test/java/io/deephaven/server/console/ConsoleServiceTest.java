//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.server.console;

import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.util.NoLanguageDeephavenSession;
import io.deephaven.engine.util.ScriptSession;
import io.deephaven.engine.util.TableTools;
import io.deephaven.io.log.LogLevel;
import io.deephaven.io.logger.LogBufferRecord;
import io.deephaven.proto.backplane.grpc.ExportRequest;
import io.deephaven.proto.backplane.grpc.Ticket;
import io.deephaven.proto.backplane.script.grpc.BindTableToVariableRequest;
import io.deephaven.proto.backplane.script.grpc.ConsoleServiceGrpc;
import io.deephaven.proto.backplane.script.grpc.ExecuteCommandRequest;
import io.deephaven.proto.backplane.script.grpc.LogSubscriptionData;
import io.deephaven.proto.backplane.script.grpc.LogSubscriptionRequest;
import io.deephaven.proto.util.ExportTicketHelper;
import io.deephaven.server.runner.DeephavenApiServerSingleAuthenticatedBase;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientResponseObserver;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class ConsoleServiceTest extends DeephavenApiServerSingleAuthenticatedBase {

    private static final long DEADLINE_SECONDS = 30;

    private static class Observer implements ClientResponseObserver<LogSubscriptionRequest, LogSubscriptionData> {
        private final CountDownLatch latch;
        private final CountDownLatch done;
        private ClientCallStreamObserver<?> stream;
        private volatile Throwable error;

        public Observer(int expected) {
            latch = new CountDownLatch(expected);
            done = new CountDownLatch(1);
        }

        @Override
        public void beforeStart(ClientCallStreamObserver<LogSubscriptionRequest> requestStream) {
            this.stream = requestStream;
        }

        @Override
        public void onNext(LogSubscriptionData value) {
            if (latch.getCount() == 0) {
                throw new IllegalStateException("Expected latch count exceeded");
            }
            latch.countDown();
        }

        @Override
        public void onError(Throwable t) {
            error = t;
            done.countDown();
        }

        @Override
        public void onCompleted() {
            done.countDown();
        }
    }

    @Test
    public void subscribeToLogsHistory() throws InterruptedException {
        final LogBufferRecord record1 = record(Instant.now(), LogLevel.STDOUT, "hello");
        final LogBufferRecord record2 = record(Instant.now(), LogLevel.STDOUT, "world");
        logBuffer().record(record1);
        logBuffer().record(record2);
        final LogSubscriptionRequest request = LogSubscriptionRequest.getDefaultInstance();
        final Observer observer = new Observer(2);
        channel().console().subscribeToLogs(request, observer);
        assertThat(observer.latch.await(3, TimeUnit.SECONDS)).isTrue();
        observer.stream.cancel("done", null);
        assertThat(observer.done.await(3, TimeUnit.SECONDS)).isTrue();
        assertThat(observer.error).isInstanceOf(StatusRuntimeException.class);
        assertThat(observer.error).hasMessage("CANCELLED: done");
    }

    @Test
    public void subscribeToLogsInline() throws InterruptedException {
        final LogSubscriptionRequest request = LogSubscriptionRequest.getDefaultInstance();
        final Observer observer = new Observer(2);
        channel().console().subscribeToLogs(request, observer);
        final LogBufferRecord record1 = record(Instant.now(), LogLevel.STDOUT, "hello");
        final LogBufferRecord record2 = record(Instant.now(), LogLevel.STDOUT, "world");
        logBuffer().record(record1);
        logBuffer().record(record2);
        assertThat(observer.latch.await(3, TimeUnit.SECONDS)).isTrue();
        observer.stream.cancel("done", null);
        assertThat(observer.done.await(3, TimeUnit.SECONDS)).isTrue();
        assertThat(observer.error).isInstanceOf(StatusRuntimeException.class);
        assertThat(observer.error).hasMessage("CANCELLED: done");
    }

    @Test
    public void executeCommandRejectsScopeScriptSession() {
        putLeakedSession();
        final Ticket consoleId = ScopeTicketResolver.ticketForName("leakedSession");
        assertInvalidConsole(() -> consoleBlocking().executeCommand(ExecuteCommandRequest.newBuilder()
                .setConsoleId(consoleId)
                .setCode("1 + 1")
                .build()));
    }

    @Test
    public void executeCommandRejectsExportedScriptSession() {
        putLeakedSession();
        final Ticket consoleId = ExportTicketHelper.wrapExportIdInTicket(1);
        channel().sessionBlocking().withDeadlineAfter(DEADLINE_SECONDS, TimeUnit.SECONDS)
                .exportFromTicket(ExportRequest.newBuilder()
                        .setSourceId(ScopeTicketResolver.ticketForName("leakedSession"))
                        .setResultId(consoleId)
                        .build());
        assertInvalidConsole(() -> consoleBlocking().executeCommand(ExecuteCommandRequest.newBuilder()
                .setConsoleId(consoleId)
                .setCode("1 + 1")
                .build()));
    }

    @Test
    public void executeCommandRejectsTable() {
        ExecutionContext.getContext().getQueryScope().putParam("notAConsole", TableTools.emptyTable(1));
        assertInvalidConsole(() -> consoleBlocking().executeCommand(ExecuteCommandRequest.newBuilder()
                .setConsoleId(ScopeTicketResolver.ticketForName("notAConsole"))
                .setCode("1 + 1")
                .build()));
    }

    @Test
    public void bindTableToVariableRejectsScopeScriptSession() {
        putLeakedSession();
        ExecutionContext.getContext().getQueryScope().putParam("source", TableTools.emptyTable(1));
        assertInvalidConsole(() -> consoleBlocking().bindTableToVariable(
                BindTableToVariableRequest.newBuilder()
                        .setConsoleId(ScopeTicketResolver.ticketForName("leakedSession"))
                        .setTableId(ScopeTicketResolver.ticketForName("source"))
                        .setVariableName("bound")
                        .build()));
        assertThat(getScriptSession().getQueryScope().hasParamName("bound")).isFalse();
    }

    /**
     * Puts a {@link ScriptSession} that was not created by {@code StartConsole} into the query scope, as
     * {@code __groovySession} is on a Groovy server.
     */
    private void putLeakedSession() {
        final ExecutionContext context = ExecutionContext.getContext();
        context.getQueryScope().putParam("leakedSession",
                new NoLanguageDeephavenSession(context.getUpdateGraph(), context.getOperationInitializer()));
    }

    private ConsoleServiceGrpc.ConsoleServiceBlockingStub consoleBlocking() {
        return channel().consoleBlocking().withDeadlineAfter(DEADLINE_SECONDS, TimeUnit.SECONDS);
    }

    private static void assertInvalidConsole(final Runnable call) {
        assertThatThrownBy(call::run)
                .isInstanceOfSatisfying(StatusRuntimeException.class,
                        sre -> assertThat(sre.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT))
                .hasMessageContaining("consoleId does not refer to a console created by StartConsole");
    }

    private static LogBufferRecord record(Instant timestamp, LogLevel level, String message) {
        final LogBufferRecord record = new LogBufferRecord();
        record.setTimestampMicros(timestamp.toEpochMilli() * 1000);
        record.setLevel(level);
        record.setData(ByteBuffer.wrap(message.getBytes(StandardCharsets.UTF_8)));
        return record;
    }
}
