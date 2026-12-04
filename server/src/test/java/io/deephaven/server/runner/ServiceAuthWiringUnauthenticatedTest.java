//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.server.runner;

import io.deephaven.auth.AuthContext;
import io.deephaven.auth.ServiceAuthWiring;
import io.deephaven.auth.codegen.impl.ApplicationServiceAuthWiring;
import io.deephaven.auth.codegen.impl.ConfigServiceAuthWiring;
import io.deephaven.auth.codegen.impl.ConsoleServiceAuthWiring;
import io.deephaven.auth.codegen.impl.ObjectServiceAuthWiring;
import io.deephaven.auth.codegen.impl.SessionServiceAuthWiring;
import io.deephaven.auth.codegen.impl.StorageServiceAuthWiring;
import io.deephaven.client.impl.Authentication;
import io.deephaven.proto.backplane.grpc.ApplicationServiceGrpc;
import io.deephaven.proto.backplane.grpc.ConfigServiceGrpc;
import io.deephaven.proto.backplane.grpc.ObjectServiceGrpc;
import io.deephaven.proto.backplane.grpc.SessionServiceGrpc;
import io.deephaven.proto.backplane.grpc.StorageServiceGrpc;
import io.deephaven.proto.backplane.script.grpc.ConsoleServiceGrpc;
import io.deephaven.server.auth.AuthorizationProvider;
import io.deephaven.server.test.TestAuthorizationProvider;
import io.grpc.CallOptions;
import io.grpc.ClientCall;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.ServiceDescriptor;
import io.grpc.Status;
import org.assertj.core.api.SoftAssertions;
import org.junit.Before;
import org.junit.Test;

import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A client that has not authenticated may call only the methods whose proto declares
 * {@code allowed_before_authentication}. Every other method of a service bound through {@link ServiceAuthWiring} must
 * be refused before its authorization hooks or its implementation run.
 */
public class ServiceAuthWiringUnauthenticatedTest extends DeephavenApiServerSingleUnauthenticatedBase {

    private static final List<ServiceDescriptor> SERVICES = List.of(
            ApplicationServiceGrpc.getServiceDescriptor(),
            ConfigServiceGrpc.getServiceDescriptor(),
            ConsoleServiceGrpc.getServiceDescriptor(),
            ObjectServiceGrpc.getServiceDescriptor(),
            SessionServiceGrpc.getServiceDescriptor(),
            StorageServiceGrpc.getServiceDescriptor());

    private static final Set<String> ALLOWED_BEFORE_AUTHENTICATION = Set.of(
            "io.deephaven.proto.backplane.grpc.ConfigService/GetAuthenticationConstants",
            "io.deephaven.proto.backplane.script.grpc.ConsoleService/GetConsoleTypes");

    private static final long TIMEOUT_SECONDS = 10;

    private final TestAuthorizationProvider authorizationProvider = new TestAuthorizationProvider();

    /**
     * The authorization hooks the server has invoked, in order.
     */
    private final List<HookCall> hookCalls = new CopyOnWriteArrayList<>();

    /**
     * Whether the hooks deny each call after recording it, so that the service implementation does not run.
     */
    private volatile boolean hooksDeny;

    @Override
    protected AuthorizationProvider authorizationProvider() {
        return authorizationProvider;
    }

    @Override
    @Before
    public void setUp() throws Exception {
        super.setUp();
        authorizationProvider.getApplicationServiceAuthWiring().delegate =
                recordingHooks(ApplicationServiceAuthWiring.class);
        authorizationProvider.getConfigServiceAuthWiring().delegate = recordingHooks(ConfigServiceAuthWiring.class);
        authorizationProvider.getConsoleServiceAuthWiring().delegate = recordingHooks(ConsoleServiceAuthWiring.class);
        authorizationProvider.getObjectServiceAuthWiring().delegate = recordingHooks(ObjectServiceAuthWiring.class);
        authorizationProvider.getSessionServiceAuthWiring().delegate = recordingHooks(SessionServiceAuthWiring.class);
        authorizationProvider.getStorageServiceAuthWiring().delegate = recordingHooks(StorageServiceAuthWiring.class);
    }

    @Test
    public void allowedMethodsExist() {
        assertThat(methods().stream().map(MethodDescriptor::getFullMethodName))
                .containsAll(ALLOWED_BEFORE_AUTHENTICATION);
    }

    @Test
    public void unauthenticatedCallsAreRefused() throws Exception {
        final SoftAssertions softly = new SoftAssertions();
        for (final MethodDescriptor<?, ?> method : methods()) {
            final String name = method.getFullMethodName();
            if (ALLOWED_BEFORE_AUTHENTICATION.contains(name)) {
                continue;
            }
            hookCalls.clear();
            final CallResult result = call(method, new Metadata());
            softly.assertThat(closeStatus(result)).as("status of %s", name).isEqualTo("UNAUTHENTICATED");
            softly.assertThat(result.firstMessage).as("response to %s", name).isCompletedExceptionally();
            softly.assertThat(hookCalls).as("authorization hooks invoked for %s", name).isEmpty();
        }
        softly.assertAll();
    }

    @Test
    public void unauthenticatedCallsToAllowedMethodsReachTheService() throws Exception {
        final SoftAssertions softly = new SoftAssertions();
        for (final MethodDescriptor<?, ?> method : methods()) {
            final String name = method.getFullMethodName();
            if (!ALLOWED_BEFORE_AUTHENTICATION.contains(name)) {
                continue;
            }
            hookCalls.clear();
            final CallResult result = call(method, new Metadata());
            // A response shows that the implementation ran.
            result.firstMessage.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            softly.assertThat(result.status.get(TIMEOUT_SECONDS, TimeUnit.SECONDS).getCode())
                    .as("status of %s", name)
                    .isEqualTo(Status.Code.OK);
            softly.assertThat(hookCalls)
                    .as("authorization hooks invoked for %s", name)
                    .containsExactly(new HookCall("onMessageReceived" + method.getBareMethodName(), null));
        }
        softly.assertAll();
    }

    @Test
    public void credentialsOnTheCallAreAccepted() throws Exception {
        // A client may log in on any call, as the Java client does with GetConfigurationConstants.
        final Metadata headers = new Metadata();
        headers.put(Authentication.AUTHORIZATION_HEADER, "Anonymous");
        final CallResult result = call(ConfigServiceGrpc.getGetConfigurationConstantsMethod(), headers);
        assertThat(result.status.get(TIMEOUT_SECONDS, TimeUnit.SECONDS).getCode()).isEqualTo(Status.Code.OK);
        assertThat(hookCalls).hasSize(1);
        assertThat(hookCalls.get(0).hook).isEqualTo("onMessageReceivedGetConfigurationConstants");
        assertThat(hookCalls.get(0).authContext).isNotNull();
    }

    @Test
    public void everyMethodRunsItsHooksForAnAuthenticatedCall() throws Exception {
        // Only a hook can deny with PERMISSION_DENIED, so this fails for a method whose binding lost its wiring,
        // which the unauthenticated tests cannot tell from a handler refusing a call without a session.
        hooksDeny = true;
        final SoftAssertions softly = new SoftAssertions();
        for (final MethodDescriptor<?, ?> method : methods()) {
            final String name = method.getFullMethodName();
            hookCalls.clear();
            final Metadata headers = new Metadata();
            headers.put(Authentication.AUTHORIZATION_HEADER, "Anonymous");
            final CallResult result = call(method, headers);
            softly.assertThat(closeStatus(result)).as("status of %s", name).isEqualTo("PERMISSION_DENIED");
            final String hook = (method.getType().clientSendsOneMessage() ? "onMessageReceived" : "onCallStarted")
                    + method.getBareMethodName();
            softly.assertThat(hookCalls).as("authorization hooks invoked for %s", name).hasSize(1);
            softly.assertThat(hookCalls).as("authorization hooks invoked for %s", name)
                    .allSatisfy(call -> {
                        assertThat(call.hook).isEqualTo(hook);
                        assertThat(call.authContext).isNotNull();
                    });
        }
        softly.assertAll();
    }

    /**
     * The status code the call closed with, or a description of the call still being open, which it then cancels.
     */
    private static String closeStatus(final CallResult result) throws Exception {
        try {
            return result.status.get(TIMEOUT_SECONDS, TimeUnit.SECONDS).getCode().toString();
        } catch (final TimeoutException e) {
            result.call.cancel("test complete", null);
            return "still open after " + TIMEOUT_SECONDS + "s";
        }
    }

    private static List<MethodDescriptor<?, ?>> methods() {
        return SERVICES.stream()
                .flatMap(service -> service.getMethods().stream())
                .collect(Collectors.toList());
    }

    /**
     * Starts a call. A method that takes a single request is sent an empty one; a client-streaming method is left open
     * with no request sent.
     */
    private <ReqT, RespT> CallResult call(final MethodDescriptor<ReqT, RespT> method, final Metadata headers) {
        final ClientCall<ReqT, RespT> call = channel.channel().newCall(method, CallOptions.DEFAULT);
        final CallResult result = new CallResult(call);
        call.start(new ClientCall.Listener<>() {
            @Override
            public void onMessage(final RespT message) {
                result.firstMessage.complete(message);
            }

            @Override
            public void onClose(final Status status, final Metadata trailers) {
                result.firstMessage.completeExceptionally(
                        new AssertionError(method.getFullMethodName() + " closed with no response: " + status));
                result.status.complete(status);
            }
        }, headers);
        call.request(1);
        if (method.getType().clientSendsOneMessage()) {
            // noinspection unchecked
            call.sendMessage(
                    ((MethodDescriptor.PrototypeMarshaller<ReqT>) method.getRequestMarshaller()).getMessagePrototype());
            call.halfClose();
        }
        return result;
    }

    /**
     * Creates an implementation of an authorization wiring interface whose hooks all permit the call and record it.
     */
    private <T> T recordingHooks(final Class<T> wiringInterface) {
        return wiringInterface.cast(Proxy.newProxyInstance(
                wiringInterface.getClassLoader(),
                new Class<?>[] {wiringInterface},
                (proxy, method, args) -> {
                    if (method.getDeclaringClass() == Object.class) {
                        throw new UnsupportedOperationException(method.getName());
                    }
                    hookCalls.add(new HookCall(method.getName(), (AuthContext) args[0]));
                    if (hooksDeny) {
                        ServiceAuthWiring.operationNotAllowed();
                    }
                    return null;
                }));
    }

    private static final class CallResult {
        private final ClientCall<?, ?> call;
        private final CompletableFuture<Object> firstMessage = new CompletableFuture<>();
        private final CompletableFuture<Status> status = new CompletableFuture<>();

        private CallResult(final ClientCall<?, ?> call) {
            this.call = call;
        }
    }

    private static final class HookCall {
        private final String hook;
        private final AuthContext authContext;

        private HookCall(final String hook, final AuthContext authContext) {
            this.hook = hook;
            this.authContext = authContext;
        }

        @Override
        public boolean equals(final Object other) {
            if (!(other instanceof HookCall)) {
                return false;
            }
            final HookCall that = (HookCall) other;
            return hook.equals(that.hook) && authContext == that.authContext;
        }

        @Override
        public int hashCode() {
            return hook.hashCode();
        }

        @Override
        public String toString() {
            return hook + "(" + authContext + ")";
        }
    }
}
