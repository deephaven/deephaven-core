//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.server.console;

import io.deephaven.auth.AuthContext;
import io.deephaven.engine.context.TestExecutionContext;
import io.deephaven.engine.testutil.junit4.EngineCleanup;
import io.deephaven.io.logger.LogBuffer;
import io.deephaven.proto.backplane.grpc.Ticket;
import io.deephaven.proto.backplane.script.grpc.ExecuteCommandRequest;
import io.deephaven.proto.backplane.script.grpc.GetConsoleTypesRequest;
import io.deephaven.proto.backplane.script.grpc.GetConsoleTypesResponse;
import io.deephaven.proto.backplane.script.grpc.LogSubscriptionRequest;
import io.deephaven.proto.backplane.script.grpc.StartConsoleRequest;
import io.deephaven.proto.util.ExportTicketHelper;
import io.deephaven.server.session.SessionService;
import io.deephaven.server.session.SessionServiceGrpcImpl;
import io.deephaven.server.session.SessionState;
import io.deephaven.server.util.TestControlledScheduler;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ServerCallStreamObserver;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Every console RPC that runs code or starts a console must be rejected when {@code deephaven.console.disable} is set.
 */
public class ConsoleServiceDisabledTest {

    @Rule
    public final EngineCleanup framework = new EngineCleanup();

    private static final long TOKEN_EXPIRE_MS = 1_000_000;

    private SessionService sessionService;
    private ConsoleServiceGrpcImpl consoleService;
    private Context sessionContext;

    @Before
    public void setup() {
        final TestControlledScheduler scheduler = new TestControlledScheduler();
        sessionService = new SessionService(scheduler,
                authContext -> new SessionState(scheduler, new SessionService.ObfuscatingErrorTransformer(),
                        TestExecutionContext::createForUnitTests, authContext),
                TOKEN_EXPIRE_MS, Collections.emptyMap(), Collections.emptySet());
        // The script session provider and ticket router must never be reached while the console is disabled.
        consoleService = new ConsoleServiceGrpcImpl(
                null,
                sessionService,
                () -> {
                    throw new AssertionError("script session must not be requested");
                },
                scheduler,
                new LogBuffer(16),
                Collections.emptySet(),
                true);
        sessionContext = Context.current().withValue(SessionServiceGrpcImpl.SESSION_CONTEXT_KEY,
                sessionService.newSession(new AuthContext.SuperUser()));
    }

    @Test
    public void getConsoleTypesIsEmpty() {
        final RecordingObserver<GetConsoleTypesResponse> observer = new RecordingObserver<>();
        consoleService.getConsoleTypes(GetConsoleTypesRequest.getDefaultInstance(), observer);
        assertThat(observer.values).containsExactly(GetConsoleTypesResponse.getDefaultInstance());
        assertThat(observer.completed).isTrue();
    }

    @Test
    public void startConsoleRejected() {
        final RecordingObserver<Object> observer = new RecordingObserver<>();
        sessionContext.run(() -> consoleService.startConsole(StartConsoleRequest.newBuilder()
                .setResultId(ExportTicketHelper.wrapExportIdInTicket(1))
                .setSessionType("groovy")
                .build(), cast(observer)));
        assertDisabled(observer.error);
    }

    @Test
    public void subscribeToLogsRejected() {
        final RecordingObserver<Object> observer = new RecordingObserver<>();
        sessionContext.run(
                () -> consoleService.subscribeToLogs(LogSubscriptionRequest.getDefaultInstance(), cast(observer)));
        assertDisabled(observer.error);
    }

    @Test
    public void executeCommandRejected() {
        final RecordingObserver<Object> observer = new RecordingObserver<>();
        assertDisabled(() -> consoleService.executeCommand(ExecuteCommandRequest.newBuilder()
                .setConsoleId(consoleTicket())
                .setCode("1 + 1")
                .build(), cast(observer)));
        assertThat(observer.values).isEmpty();
    }

    @Test
    public void autoCompleteStreamRejected() {
        final RecordingObserver<Object> observer = new RecordingObserver<>();
        assertDisabled(() -> consoleService.autoCompleteStream(cast(observer)));
        assertThat(observer.values).isEmpty();
    }

    private static Ticket consoleTicket() {
        return ScopeTicketResolver.ticketForName("__groovySession");
    }

    private void assertDisabled(final Runnable call) {
        assertThatThrownBy(() -> sessionContext.run(call)).satisfies(ConsoleServiceDisabledTest::assertDisabled);
    }

    private static void assertDisabled(final Throwable error) {
        assertThat(error).isInstanceOf(StatusRuntimeException.class);
        final Status status = ((StatusRuntimeException) error).getStatus();
        assertThat(status.getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(status.getDescription()).isEqualTo("Remote console disabled");
    }

    @SuppressWarnings("unchecked")
    private static <T> ServerCallStreamObserver<T> cast(final RecordingObserver<?> observer) {
        return (ServerCallStreamObserver<T>) observer;
    }

    private static class RecordingObserver<T> extends ServerCallStreamObserver<T> {
        private final List<T> values = new ArrayList<>();
        private Throwable error;
        private boolean completed;

        @Override
        public void onNext(final T value) {
            values.add(value);
        }

        @Override
        public void onError(final Throwable t) {
            error = t;
        }

        @Override
        public void onCompleted() {
            completed = true;
        }

        @Override
        public boolean isCancelled() {
            return false;
        }

        @Override
        public void setOnCancelHandler(final Runnable onCancelHandler) {}

        @Override
        public void setCompression(final String compression) {}

        @Override
        public boolean isReady() {
            return true;
        }

        @Override
        public void setOnReadyHandler(final Runnable onReadyHandler) {}

        @Override
        public void request(final int count) {}

        @Override
        public void setMessageCompression(final boolean enable) {}

        @Override
        public void disableAutoInboundFlowControl() {}
    }
}
