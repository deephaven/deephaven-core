//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.server.util;

import io.deephaven.auth.ServiceAuthWiring.AuthorizingServerCallHandler;
import io.deephaven.auth.codegen.impl.ConsoleServiceAuthWiring;
import io.deephaven.proto.backplane.script.grpc.AutoCompleteRequest;
import io.deephaven.proto.backplane.script.grpc.AutoCompleteResponse;
import io.deephaven.proto.backplane.script.grpc.ConsoleServiceGrpc;
import io.grpc.ServerServiceDefinition;
import io.grpc.protobuf.ProtoUtils;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class GrpcServiceOverrideBuilderTest {

    private static ServerServiceDefinition authorizedConsoleService() {
        return new ConsoleServiceAuthWiring.AllowAll().intercept(new ConsoleServiceGrpc.ConsoleServiceImplBase() {});
    }

    @Test
    public void overrideKeepsAuthorization() {
        final ServerServiceDefinition built = GrpcServiceOverrideBuilder.newBuilder(authorizedConsoleService())
                .onBidiOverride(responseObserver -> null,
                        ConsoleServiceGrpc.getAutoCompleteStreamMethod(),
                        ProtoUtils.marshaller(AutoCompleteRequest.getDefaultInstance()),
                        ProtoUtils.marshaller(AutoCompleteResponse.getDefaultInstance()))
                .build();
        assertThat(built.getMethod(ConsoleServiceGrpc.getAutoCompleteStreamMethod().getFullMethodName())
                .getServerCallHandler()).isInstanceOf(AuthorizingServerCallHandler.class);
    }

    @Test
    public void overrideOfUnauthorizedServiceIsNotWrapped() {
        final ServerServiceDefinition built = GrpcServiceOverrideBuilder
                .newBuilder(new ConsoleServiceGrpc.ConsoleServiceImplBase() {}.bindService())
                .onBidiOverride(responseObserver -> null,
                        ConsoleServiceGrpc.getAutoCompleteStreamMethod(),
                        ProtoUtils.marshaller(AutoCompleteRequest.getDefaultInstance()),
                        ProtoUtils.marshaller(AutoCompleteResponse.getDefaultInstance()))
                .build();
        assertThat(built.getMethod(ConsoleServiceGrpc.getAutoCompleteStreamMethod().getFullMethodName())
                .getServerCallHandler()).isNotInstanceOf(AuthorizingServerCallHandler.class);
    }

    @Test
    public void overrideWithOtherRequestTypeIsRejected() {
        final GrpcServiceOverrideBuilder builder = GrpcServiceOverrideBuilder.newBuilder(authorizedConsoleService())
                .onBidiOverride(responseObserver -> null,
                        ConsoleServiceGrpc.getAutoCompleteStreamMethod(),
                        PassthroughInputStreamMarshaller.INSTANCE,
                        ProtoUtils.marshaller(AutoCompleteResponse.getDefaultInstance()));
        assertThatThrownBy(builder::build)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("AutoCompleteStream");
    }

    @Test
    public void overrideWithOtherMethodTypeIsRejected() {
        final GrpcServiceOverrideBuilder builder = GrpcServiceOverrideBuilder.newBuilder(authorizedConsoleService())
                .onServerStreamingOverride((request, responseObserver) -> {
                },
                        ConsoleServiceGrpc.getAutoCompleteStreamMethod(),
                        ProtoUtils.marshaller(AutoCompleteRequest.getDefaultInstance()),
                        ProtoUtils.marshaller(AutoCompleteResponse.getDefaultInstance()));
        assertThatThrownBy(builder::build)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("BIDI_STREAMING");
    }
}
