//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.server.util;

import io.deephaven.auth.AuthContext;
import io.deephaven.auth.ServiceAuthWiring;
import io.deephaven.auth.codegen.impl.ConsoleServiceAuthWiring;
import io.deephaven.auth.codegen.impl.ObjectServiceAuthWiring;
import io.deephaven.proto.backplane.grpc.StreamRequest;
import io.deephaven.proto.backplane.grpc.StreamResponse;
import io.deephaven.proto.backplane.script.grpc.AutoCompleteRequest;
import io.deephaven.proto.backplane.script.grpc.AutoCompleteResponse;
import io.deephaven.proto.backplane.script.grpc.BrowserNextResponse;
import io.deephaven.server.auth.AuthorizationProvider;
import io.deephaven.server.runner.DeephavenApiServerSingleAuthenticatedBase;
import io.deephaven.server.test.TestAuthorizationProvider;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.junit.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The console and object services replace their streaming methods with {@link GrpcServiceOverrideBuilder}; the
 * replacements must still be subject to the service's {@link ServiceAuthWiring authorization hooks}.
 */
public class GrpcServiceOverrideAuthorizationTest extends DeephavenApiServerSingleAuthenticatedBase {

    private final TestAuthorizationProvider authorizationProvider = new TestAuthorizationProvider();

    @Override
    protected AuthorizationProvider authorizationProvider() {
        return authorizationProvider;
    }

    @Test
    public void autoCompleteStreamDenied() throws Exception {
        authorizationProvider.getConsoleServiceAuthWiring().delegate = new ConsoleServiceAuthWiring.DenyAll();
        final ErrorObserver<AutoCompleteResponse> observer = new ErrorObserver<>();
        channel().console().autoCompleteStream(observer);
        assertPermissionDenied(observer);
    }

    @Test
    public void autoCompleteStreamMessageDenied() throws Exception {
        authorizationProvider.getConsoleServiceAuthWiring().delegate = new ConsoleServiceAuthWiring.AllowAll() {
            @Override
            public void onMessageReceivedAutoCompleteStream(AuthContext authContext, AutoCompleteRequest request) {
                ServiceAuthWiring.operationNotAllowed();
            }
        };
        final ErrorObserver<AutoCompleteResponse> observer = new ErrorObserver<>();
        final StreamObserver<AutoCompleteRequest> requests = channel().console().autoCompleteStream(observer);
        requests.onNext(AutoCompleteRequest.getDefaultInstance());
        assertPermissionDenied(observer);
    }

    @Test
    public void openAutoCompleteStreamDenied() throws Exception {
        authorizationProvider.getConsoleServiceAuthWiring().delegate = new ConsoleServiceAuthWiring.DenyAll();
        final ErrorObserver<AutoCompleteResponse> observer = new ErrorObserver<>();
        channel().console().openAutoCompleteStream(AutoCompleteRequest.getDefaultInstance(), observer);
        assertPermissionDenied(observer);
    }

    @Test
    public void nextAutoCompleteStreamDenied() throws Exception {
        authorizationProvider.getConsoleServiceAuthWiring().delegate = new ConsoleServiceAuthWiring.DenyAll();
        final ErrorObserver<BrowserNextResponse> observer = new ErrorObserver<>();
        channel().console().nextAutoCompleteStream(AutoCompleteRequest.getDefaultInstance(), observer);
        assertPermissionDenied(observer);
    }

    @Test
    public void messageStreamDenied() throws Exception {
        authorizationProvider.getObjectServiceAuthWiring().delegate = new ObjectServiceAuthWiring.DenyAll();
        final ErrorObserver<StreamResponse> observer = new ErrorObserver<>();
        channel().object().messageStream(observer);
        assertPermissionDenied(observer);
    }

    @Test
    public void messageStreamMessageDenied() throws Exception {
        authorizationProvider.getObjectServiceAuthWiring().delegate = new ObjectServiceAuthWiring.AllowAll() {
            @Override
            public void onMessageReceivedMessageStream(AuthContext authContext, StreamRequest request) {
                ServiceAuthWiring.operationNotAllowed();
            }
        };
        final ErrorObserver<StreamResponse> observer = new ErrorObserver<>();
        final StreamObserver<StreamRequest> requests = channel().object().messageStream(observer);
        requests.onNext(StreamRequest.getDefaultInstance());
        assertPermissionDenied(observer);
    }

    @Test
    public void openMessageStreamDenied() throws Exception {
        authorizationProvider.getObjectServiceAuthWiring().delegate = new ObjectServiceAuthWiring.DenyAll();
        final ErrorObserver<StreamResponse> observer = new ErrorObserver<>();
        channel().object().openMessageStream(StreamRequest.getDefaultInstance(), observer);
        assertPermissionDenied(observer);
    }

    @Test
    public void nextMessageStreamDenied() throws Exception {
        authorizationProvider.getObjectServiceAuthWiring().delegate = new ObjectServiceAuthWiring.DenyAll();
        final ErrorObserver<io.deephaven.proto.backplane.grpc.BrowserNextResponse> observer = new ErrorObserver<>();
        channel().object().nextMessageStream(StreamRequest.getDefaultInstance(), observer);
        assertPermissionDenied(observer);
    }

    private static void assertPermissionDenied(final ErrorObserver<?> observer) throws Exception {
        final Throwable error = observer.error.get(5, TimeUnit.SECONDS);
        assertThat(Status.fromThrowable(error).getCode()).isEqualTo(Status.Code.PERMISSION_DENIED);
    }

    /**
     * Captures how a call ends. A call that completes normally is recorded as a failure, since every call here is
     * expected to be refused.
     */
    private static final class ErrorObserver<T> implements StreamObserver<T> {
        private final CompletableFuture<Throwable> error = new CompletableFuture<>();

        @Override
        public void onNext(final T value) {}

        @Override
        public void onError(final Throwable t) {
            error.complete(t);
        }

        @Override
        public void onCompleted() {
            error.completeExceptionally(new AssertionError("call completed without being refused"));
        }
    }
}
