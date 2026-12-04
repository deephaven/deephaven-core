//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.auth;

import io.deephaven.auth.ServiceAuthWiring.AuthorizingServerCallHandler;
import io.deephaven.auth.codegen.impl.ApplicationServiceAuthWiring;
import io.deephaven.auth.codegen.impl.ConfigServiceAuthWiring;
import io.deephaven.auth.codegen.impl.ConsoleServiceAuthWiring;
import io.deephaven.auth.codegen.impl.ObjectServiceAuthWiring;
import io.deephaven.auth.codegen.impl.SessionServiceAuthWiring;
import io.deephaven.auth.codegen.impl.StorageServiceAuthWiring;
import io.deephaven.proto.backplane.grpc.ApplicationServiceGrpc;
import io.deephaven.proto.backplane.grpc.ConfigServiceGrpc;
import io.deephaven.proto.backplane.grpc.ObjectServiceGrpc;
import io.deephaven.proto.backplane.grpc.SessionServiceGrpc;
import io.deephaven.proto.backplane.grpc.StorageServiceGrpc;
import io.deephaven.proto.backplane.script.grpc.ConsoleServiceGrpc;
import io.grpc.ServerCall;
import io.grpc.ServerMethodDefinition;
import io.grpc.ServerServiceDefinition;
import org.junit.Test;

import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class GeneratedServiceAuthWiringTest {
    private static final Set<String> ALLOWED_BEFORE_AUTHENTICATION = Set.of(
            ConfigServiceGrpc.getGetAuthenticationConstantsMethod().getFullMethodName(),
            ConsoleServiceGrpc.getGetConsoleTypesMethod().getFullMethodName());

    // Every service the codegen wires with a ServiceAuthWiring.
    private static List<ServerServiceDefinition> generatedServices() {
        return List.of(
                new ApplicationServiceAuthWiring.AllowAll()
                        .intercept(new ApplicationServiceGrpc.ApplicationServiceImplBase() {}),
                new ConfigServiceAuthWiring.AllowAll()
                        .intercept(new ConfigServiceGrpc.ConfigServiceImplBase() {}),
                new ConsoleServiceAuthWiring.AllowAll()
                        .intercept(new ConsoleServiceGrpc.ConsoleServiceImplBase() {}),
                new ObjectServiceAuthWiring.AllowAll()
                        .intercept(new ObjectServiceGrpc.ObjectServiceImplBase() {}),
                new SessionServiceAuthWiring.AllowAll()
                        .intercept(new SessionServiceGrpc.SessionServiceImplBase() {}),
                new StorageServiceAuthWiring.AllowAll()
                        .intercept(new StorageServiceGrpc.StorageServiceImplBase() {}));
    }

    @Test
    public void protoOptionMarksMethodsAllowedBeforeAuthentication() {
        final Set<String> actual = new TreeSet<>();
        for (final ServerServiceDefinition service : generatedServices()) {
            for (final ServerMethodDefinition<?, ?> method : service.getMethods()) {
                if (handler(method).isAllowedBeforeAuthentication()) {
                    actual.add(method.getMethodDescriptor().getFullMethodName());
                }
            }
        }
        assertEquals("methods the generated wiring allows before authentication",
                new TreeSet<>(ALLOWED_BEFORE_AUTHENTICATION), actual);
    }

    @Test
    public void authorizeKeepsAllowedBeforeAuthentication() {
        for (final ServerServiceDefinition service : generatedServices()) {
            for (final ServerMethodDefinition<?, ?> method : service.getMethods()) {
                final String name = method.getMethodDescriptor().getFullMethodName();
                assertEquals(name + " keeps allowed before authentication through authorize()",
                        handler(method).isAllowedBeforeAuthentication(),
                        handler(reimplement(method)).isAllowedBeforeAuthentication());
            }
        }
    }

    // Replaces the method's implementation the way GrpcServiceOverrideBuilder does.
    private static <ReqT, RespT> ServerMethodDefinition<ReqT, RespT> reimplement(
            final ServerMethodDefinition<ReqT, RespT> method) {
        return handler(method).authorize(ServerMethodDefinition.create(
                method.getMethodDescriptor(), (call, headers) -> new ServerCall.Listener<>() {}));
    }

    private static <ReqT, RespT> AuthorizingServerCallHandler<ReqT, RespT> handler(
            final ServerMethodDefinition<ReqT, RespT> method) {
        final String name = method.getMethodDescriptor().getFullMethodName();
        assertTrue(name + " is wrapped in an AuthorizingServerCallHandler",
                method.getServerCallHandler() instanceof AuthorizingServerCallHandler);
        return (AuthorizingServerCallHandler<ReqT, RespT>) method.getServerCallHandler();
    }
}
