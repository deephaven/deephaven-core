//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.server.session;

import io.deephaven.auth.AuthContext;
import io.deephaven.auth.AuthenticationRequestHandler;
import io.deephaven.auth.ServiceAuthWiring;
import io.deephaven.auth.codegen.impl.ConfigServiceAuthWiring;
import io.deephaven.client.impl.Authentication;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.context.TestExecutionContext;
import io.deephaven.engine.liveness.LivenessScopeStack;
import io.deephaven.proto.backplane.grpc.AuthenticationConstantsRequest;
import io.deephaven.proto.backplane.grpc.AuthenticationConstantsResponse;
import io.deephaven.proto.backplane.grpc.ConfigServiceGrpc;
import io.deephaven.proto.backplane.grpc.ConfigurationConstantsRequest;
import io.deephaven.proto.backplane.grpc.ConfigurationConstantsResponse;
import io.deephaven.server.util.TestControlledScheduler;
import io.deephaven.util.SafeCloseable;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import io.grpc.testing.GrpcCleanupRule;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The server runs its calls on a direct executor, so a call starts on whatever thread delivered it. The
 * {@link AuthContext} that a call's authorization sees must come from the call's session, not from an
 * {@link ExecutionContext} that the thread already had open, and a call with no session must otherwise leave the
 * thread's state as it found it.
 */
public class SessionServiceInterceptorExecutionContextTest {

    private static final long TOKEN_EXPIRE_MS = 1_000_000;
    private static final String AUTH_TYPE = "Test";
    private static final AuthContext THREAD_AUTH_CONTEXT = new AuthContext.SuperUser();
    private static final AuthContext SESSION_AUTH_CONTEXT = new AuthContext.Anonymous();

    @Rule
    public final GrpcCleanupRule grpcCleanup = new GrpcCleanupRule();

    /**
     * What each call's handler observed on its thread.
     */
    private final List<Observation> observedByHandler = new ArrayList<>();

    private SafeCloseable livenessScope;
    private SafeCloseable threadExecutionContext;
    private ClassLoader originalClassLoader;
    private ClassLoader threadClassLoader;
    private ConfigServiceGrpc.ConfigServiceBlockingStub stub;

    @Before
    public void setUp() throws Exception {
        livenessScope = LivenessScopeStack.open();

        final TestControlledScheduler scheduler = new TestControlledScheduler();
        final SessionService.ErrorTransformer errorTransformer = new SessionService.ObfuscatingErrorTransformer();
        final SessionService sessionService = new SessionService(scheduler,
                authContext -> new SessionState(scheduler, errorTransformer,
                        TestExecutionContext::createForUnitTests, authContext),
                TOKEN_EXPIRE_MS,
                Map.of(AUTH_TYPE, new TestAuthenticationHandler()),
                Collections.emptySet());

        // With direct executors on both sides, the server handles each call on the calling thread.
        final String serverName = InProcessServerBuilder.generateName();
        grpcCleanup.register(InProcessServerBuilder.forName(serverName)
                .directExecutor()
                .addService(ServerInterceptors.intercept(
                        ServiceAuthWiring.allowBeforeAuthentication(
                                new ConfigServiceAuthWiring.AllowAll().intercept(new ObservingConfigService()),
                                ConfigServiceGrpc.getGetAuthenticationConstantsMethod()),
                        new SessionServiceGrpcImpl.SessionServiceInterceptor(sessionService, errorTransformer)))
                .build()
                .start());
        final ManagedChannel channel = grpcCleanup.register(InProcessChannelBuilder.forName(serverName)
                .directExecutor()
                .build());
        stub = ConfigServiceGrpc.newBlockingStub(channel);

        // A class loader that no execution context has captured, so a call that installs another one is noticed.
        originalClassLoader = Thread.currentThread().getContextClassLoader();
        threadClassLoader = new ClassLoader(originalClassLoader) {};
    }

    @After
    public void tearDown() {
        Thread.currentThread().setContextClassLoader(originalClassLoader);
        if (threadExecutionContext != null) {
            threadExecutionContext.close();
        }
        livenessScope.close();
    }

    /**
     * Gives this thread an execution context with an {@link AuthContext}, as a thread that did not close a context it
     * opened would have.
     */
    private ExecutionContext openThreadExecutionContext() {
        final ExecutionContext context = TestExecutionContext.createForUnitTests().withAuthContext(THREAD_AUTH_CONTEXT);
        threadExecutionContext = context.open();
        Thread.currentThread().setContextClassLoader(threadClassLoader);
        return context;
    }

    @Test
    public void callWithNoSessionIsRefusedOnAThreadWithAnAuthContext() {
        final ExecutionContext threadContext = openThreadExecutionContext();

        assertThatThrownBy(() -> stub.getConfigurationConstants(ConfigurationConstantsRequest.getDefaultInstance()))
                .isInstanceOfSatisfying(StatusRuntimeException.class,
                        sre -> assertThat(sre.getStatus().getCode()).isEqualTo(Status.Code.UNAUTHENTICATED));

        assertThat(observedByHandler).isEmpty();
        assertThreadState(threadContext);
    }

    @Test
    public void callWithNoSessionSeesNoAuthContextOnAThreadWithAnAuthContext() {
        final ExecutionContext threadContext = openThreadExecutionContext();

        stub.getAuthenticationConstants(AuthenticationConstantsRequest.getDefaultInstance());

        assertThat(observedByHandler).hasSize(1);
        final Observation observed = observedByHandler.get(0);
        assertThat(observed.executionContext.getAuthContext()).isNull();
        // everything else about the thread is as the call found it
        assertThat(observed.executionContext.getQueryScope()).isSameAs(threadContext.getQueryScope());
        assertThat(observed.executionContext.getUpdateGraph()).isSameAs(threadContext.getUpdateGraph());
        assertThat(observed.classLoader).isSameAs(threadClassLoader);
        assertThreadState(threadContext);
    }

    @Test
    public void callWithNoSessionLeavesAThreadWithNoAuthContextAsItIs() {
        final ExecutionContext threadContext = ExecutionContext.getContext();
        assertThat(threadContext.getAuthContext()).isNull();
        Thread.currentThread().setContextClassLoader(threadClassLoader);

        stub.getAuthenticationConstants(AuthenticationConstantsRequest.getDefaultInstance());

        assertThat(observedByHandler).hasSize(1);
        assertThat(observedByHandler.get(0).executionContext).isSameAs(threadContext);
        assertThat(observedByHandler.get(0).classLoader).isSameAs(threadClassLoader);
        assertThreadState(threadContext);
    }

    @Test
    public void callWithASessionSeesTheSessionAuthContext() {
        final ExecutionContext threadContext = openThreadExecutionContext();

        final Metadata headers = new Metadata();
        headers.put(Authentication.AUTHORIZATION_HEADER, AUTH_TYPE + " payload");
        stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers))
                .getConfigurationConstants(ConfigurationConstantsRequest.getDefaultInstance());

        assertThat(observedByHandler).hasSize(1);
        assertThat(observedByHandler.get(0).executionContext.getAuthContext()).isSameAs(SESSION_AUTH_CONTEXT);
        assertThreadState(threadContext);
    }

    /**
     * Asserts that a call left this thread's execution context and class loader as they were before it.
     */
    private void assertThreadState(final ExecutionContext threadContext) {
        assertThat(ExecutionContext.getContext()).isSameAs(threadContext);
        assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(threadClassLoader);
    }

    private static final class Observation {
        private final ExecutionContext executionContext = ExecutionContext.getContext();
        private final ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
    }

    /**
     * Accepts every login as {@link #SESSION_AUTH_CONTEXT}.
     */
    private static final class TestAuthenticationHandler implements AuthenticationRequestHandler {
        @Override
        public String getAuthType() {
            return AUTH_TYPE;
        }

        @Override
        public Optional<AuthContext> login(
                final long protocolVersion,
                final ByteBuffer payload,
                final HandshakeResponseListener listener) {
            return Optional.of(SESSION_AUTH_CONTEXT);
        }

        @Override
        public Optional<AuthContext> login(final String payload, final MetadataResponseListener listener) {
            return Optional.of(SESSION_AUTH_CONTEXT);
        }

        @Override
        public void initialize(final String targetUrl) {}
    }

    /**
     * A service whose methods do not look for a session themselves, so that only the wiring stands between a caller and
     * the method.
     */
    private final class ObservingConfigService extends ConfigServiceGrpc.ConfigServiceImplBase {
        @Override
        public void getAuthenticationConstants(
                final AuthenticationConstantsRequest request,
                final StreamObserver<AuthenticationConstantsResponse> responseObserver) {
            observedByHandler.add(new Observation());
            responseObserver.onNext(AuthenticationConstantsResponse.getDefaultInstance());
            responseObserver.onCompleted();
        }

        @Override
        public void getConfigurationConstants(
                final ConfigurationConstantsRequest request,
                final StreamObserver<ConfigurationConstantsResponse> responseObserver) {
            observedByHandler.add(new Observation());
            responseObserver.onNext(ConfigurationConstantsResponse.getDefaultInstance());
            responseObserver.onCompleted();
        }
    }
}
