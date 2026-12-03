//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.server.util;

import io.deephaven.auth.ServiceAuthWiring;
import io.deephaven.auth.codegen.impl.ConsoleServiceAuthWiring;
import io.deephaven.proto.backplane.grpc.ConfigServiceGrpc;
import io.deephaven.proto.backplane.script.grpc.AutoCompleteRequest;
import io.deephaven.proto.backplane.script.grpc.AutoCompleteResponse;
import io.deephaven.proto.backplane.script.grpc.ConsoleServiceGrpc;
import io.deephaven.proto.backplane.script.grpc.GetConsoleTypesRequest;
import io.deephaven.proto.backplane.script.grpc.GetConsoleTypesResponse;
import io.deephaven.proto.backplane.script.grpc.GetHeapInfoRequest;
import io.deephaven.proto.backplane.script.grpc.GetHeapInfoResponse;
import io.grpc.ManagedChannel;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.protobuf.ProtoUtils;
import io.grpc.stub.StreamObserver;
import io.grpc.testing.GrpcCleanupRule;
import org.junit.Rule;
import org.junit.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link ServiceAuthWiring#allowBeforeAuthentication} opens the methods it is given, and no others, to callers with no
 * {@link io.deephaven.auth.AuthContext}. No call here has one, since nothing logs the caller in.
 */
public class AllowBeforeAuthenticationTest {

    @Rule
    public final GrpcCleanupRule grpcCleanup = new GrpcCleanupRule();

    private static ServerServiceDefinition authorizedConsoleService() {
        return new ConsoleServiceAuthWiring.AllowAll().intercept(new ConsoleServiceGrpc.ConsoleServiceImplBase() {
            @Override
            public void getConsoleTypes(
                    final GetConsoleTypesRequest request,
                    final StreamObserver<GetConsoleTypesResponse> responseObserver) {
                responseObserver.onNext(GetConsoleTypesResponse.getDefaultInstance());
                responseObserver.onCompleted();
            }

            @Override
            public void getHeapInfo(
                    final GetHeapInfoRequest request,
                    final StreamObserver<GetHeapInfoResponse> responseObserver) {
                responseObserver.onNext(GetHeapInfoResponse.getDefaultInstance());
                responseObserver.onCompleted();
            }
        });
    }

    private ManagedChannel serve(final ServerServiceDefinition service) throws Exception {
        final String serverName = InProcessServerBuilder.generateName();
        grpcCleanup.register(InProcessServerBuilder.forName(serverName).addService(service).build().start());
        return grpcCleanup.register(InProcessChannelBuilder.forName(serverName).build());
    }

    @Test
    public void onlyTheGivenMethodsAreAllowed() throws Exception {
        final ConsoleServiceGrpc.ConsoleServiceBlockingStub stub = ConsoleServiceGrpc.newBlockingStub(serve(
                ServiceAuthWiring.allowBeforeAuthentication(
                        authorizedConsoleService(), ConsoleServiceGrpc.getGetConsoleTypesMethod())));

        assertThat(stub.getConsoleTypes(GetConsoleTypesRequest.getDefaultInstance()))
                .isEqualTo(GetConsoleTypesResponse.getDefaultInstance());
        assertUnauthenticated(() -> stub.getHeapInfo(GetHeapInfoRequest.getDefaultInstance()));
    }

    @Test
    public void noMethodIsAllowedByDefault() throws Exception {
        final ConsoleServiceGrpc.ConsoleServiceBlockingStub stub =
                ConsoleServiceGrpc.newBlockingStub(serve(authorizedConsoleService()));

        assertUnauthenticated(() -> stub.getConsoleTypes(GetConsoleTypesRequest.getDefaultInstance()));
        assertUnauthenticated(() -> stub.getHeapInfo(GetHeapInfoRequest.getDefaultInstance()));
    }

    @Test
    public void serviceIsReturnedAsIsWhenNoMethodsAreGiven() {
        final ServerServiceDefinition service = authorizedConsoleService();
        assertThat(ServiceAuthWiring.allowBeforeAuthentication(service)).isSameAs(service);
    }

    @Test
    public void overrideOfAnAllowedMethodIsAllowed() throws Exception {
        assertThat(autoCompleteStreamStatus(ServiceAuthWiring.allowBeforeAuthentication(
                authorizedConsoleService(), ConsoleServiceGrpc.getAutoCompleteStreamMethod())).getCode())
                .isEqualTo(Status.Code.OK);
    }

    @Test
    public void overrideOfAMethodThatIsNotAllowedIsRefused() throws Exception {
        assertThat(autoCompleteStreamStatus(authorizedConsoleService()).getCode())
                .isEqualTo(Status.Code.UNAUTHENTICATED);
    }

    @Test
    public void methodOfAnotherServiceIsRejected() {
        assertThatThrownBy(() -> ServiceAuthWiring.allowBeforeAuthentication(
                authorizedConsoleService(), ConfigServiceGrpc.getGetAuthenticationConstantsMethod()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("GetAuthenticationConstants");
    }

    @Test
    public void serviceWithoutAuthorizationIsRejected() {
        assertThatThrownBy(() -> ServiceAuthWiring.allowBeforeAuthentication(
                new ConsoleServiceGrpc.ConsoleServiceImplBase() {}.bindService(),
                ConsoleServiceGrpc.getGetConsoleTypesMethod()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("GetConsoleTypes");
    }

    /**
     * Replaces AutoCompleteStream in {@code base} with an implementation that completes when its caller does, and
     * returns how a call to it ends.
     */
    private Status autoCompleteStreamStatus(final ServerServiceDefinition base) throws Exception {
        final ServerServiceDefinition service = GrpcServiceOverrideBuilder.newBuilder(base)
                .onBidiOverride(
                        responseObserver -> new StreamObserver<AutoCompleteRequest>() {
                            @Override
                            public void onNext(final AutoCompleteRequest value) {}

                            @Override
                            public void onError(final Throwable t) {}

                            @Override
                            public void onCompleted() {
                                responseObserver.onCompleted();
                            }
                        },
                        ConsoleServiceGrpc.getAutoCompleteStreamMethod(),
                        ProtoUtils.marshaller(AutoCompleteRequest.getDefaultInstance()),
                        ProtoUtils.marshaller(AutoCompleteResponse.getDefaultInstance()))
                .build();

        final CompletableFuture<Status> status = new CompletableFuture<>();
        final StreamObserver<AutoCompleteRequest> requests = ConsoleServiceGrpc.newStub(serve(service))
                .autoCompleteStream(new StreamObserver<>() {
                    @Override
                    public void onNext(final AutoCompleteResponse value) {}

                    @Override
                    public void onError(final Throwable t) {
                        status.complete(Status.fromThrowable(t));
                    }

                    @Override
                    public void onCompleted() {
                        status.complete(Status.OK);
                    }
                });
        requests.onCompleted();
        return status.get(10, TimeUnit.SECONDS);
    }

    private static void assertUnauthenticated(final Runnable call) {
        assertThatThrownBy(call::run)
                .isInstanceOfSatisfying(StatusRuntimeException.class,
                        sre -> assertThat(sre.getStatus().getCode()).isEqualTo(Status.Code.UNAUTHENTICATED));
    }
}
