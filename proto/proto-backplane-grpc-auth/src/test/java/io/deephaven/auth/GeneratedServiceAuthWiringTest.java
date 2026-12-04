//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.auth;

import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Descriptors.MethodDescriptor;
import com.google.protobuf.Descriptors.ServiceDescriptor;
import io.deephaven.auth.ServiceAuthWiring.AuthorizingServerCallHandler;
import io.deephaven.auth.codegen.impl.ApplicationServiceAuthWiring;
import io.deephaven.auth.codegen.impl.ConfigServiceAuthWiring;
import io.deephaven.auth.codegen.impl.ConsoleServiceAuthWiring;
import io.deephaven.auth.codegen.impl.ObjectServiceAuthWiring;
import io.deephaven.auth.codegen.impl.SessionServiceAuthWiring;
import io.deephaven.auth.codegen.impl.StorageServiceAuthWiring;
import io.deephaven.proto.backplane.grpc.Application;
import io.deephaven.proto.backplane.grpc.ApplicationServiceGrpc;
import io.deephaven.proto.backplane.grpc.Auth;
import io.deephaven.proto.backplane.grpc.Config;
import io.deephaven.proto.backplane.grpc.ConfigServiceGrpc;
import io.deephaven.proto.backplane.grpc.HandshakeRequest;
import io.deephaven.proto.backplane.grpc.Hierarchicaltable;
import io.deephaven.proto.backplane.grpc.Inputtable;
import io.deephaven.proto.backplane.grpc.ObjectServiceGrpc;
import io.deephaven.proto.backplane.grpc.Partitionedtable;
import io.deephaven.proto.backplane.grpc.Session;
import io.deephaven.proto.backplane.grpc.SessionServiceGrpc;
import io.deephaven.proto.backplane.grpc.Storage;
import io.deephaven.proto.backplane.grpc.StorageServiceGrpc;
import io.deephaven.proto.backplane.grpc.TicketOuterClass;
import io.deephaven.proto.backplane.script.grpc.Console;
import io.deephaven.proto.backplane.script.grpc.ConsoleServiceGrpc;
import io.grpc.ServerCall;
import io.grpc.ServerMethodDefinition;
import io.grpc.ServerServiceDefinition;
import org.junit.Test;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Supplier;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * The generated wiring follows the options in the protos, for every service they declare.
 */
public class GeneratedServiceAuthWiringTest {
    private static final String WIRING_PACKAGE = "io.deephaven.auth.codegen.impl.";

    // Every Deephaven proto file; a service added to one of them is covered without changes here.
    private static final List<FileDescriptor> PROTO_FILES = List.of(
            Application.getDescriptor(),
            Config.getDescriptor(),
            Console.getDescriptor(),
            Hierarchicaltable.getDescriptor(),
            Inputtable.getDescriptor(),
            io.deephaven.proto.backplane.grpc.Object.getDescriptor(),
            Partitionedtable.getDescriptor(),
            Session.getDescriptor(),
            Storage.getDescriptor(),
            io.deephaven.proto.backplane.grpc.Table.getDescriptor(),
            TicketOuterClass.getDescriptor());

    // The generated wiring of each service without contextual_auth, applied to an implementation of it.
    private static final Map<String, Supplier<ServerServiceDefinition>> WIRED_SERVICES = Map.of(
            "ApplicationService", () -> new ApplicationServiceAuthWiring.AllowAll()
                    .intercept(new ApplicationServiceGrpc.ApplicationServiceImplBase() {}),
            "ConfigService", () -> new ConfigServiceAuthWiring.AllowAll()
                    .intercept(new ConfigServiceGrpc.ConfigServiceImplBase() {}),
            "ConsoleService", () -> new ConsoleServiceAuthWiring.AllowAll()
                    .intercept(new ConsoleServiceGrpc.ConsoleServiceImplBase() {}),
            "ObjectService", () -> new ObjectServiceAuthWiring.AllowAll()
                    .intercept(new ObjectServiceGrpc.ObjectServiceImplBase() {}),
            "SessionService", () -> new SessionServiceAuthWiring.AllowAll()
                    .intercept(new SessionServiceGrpc.SessionServiceImplBase() {}),
            "StorageService", () -> new StorageServiceAuthWiring.AllowAll()
                    .intercept(new StorageServiceGrpc.StorageServiceImplBase() {}));

    @Test
    public void contextualAuthOptionSelectsTheWiringClass() {
        for (final ServiceDescriptor service : services()) {
            final boolean contextual = service.getOptions().getExtension(Auth.contextualAuth);
            final String generated = service.getName() + (contextual ? "ContextualAuthWiring" : "AuthWiring");
            final String notGenerated = service.getName() + (contextual ? "AuthWiring" : "ContextualAuthWiring");
            assertTrue(generated + " is generated", classExists(WIRING_PACKAGE + generated));
            assertFalse(notGenerated + " is not generated", classExists(WIRING_PACKAGE + notGenerated));
        }
    }

    @Test
    public void everyServiceWithoutContextualAuthIsChecked() {
        final Set<String> expected = new TreeSet<>();
        for (final ServiceDescriptor service : services()) {
            if (!service.getOptions().getExtension(Auth.contextualAuth)) {
                expected.add(service.getName());
            }
        }
        assertEquals("services without contextual_auth that WIRED_SERVICES must list",
                expected, new TreeSet<>(WIRED_SERVICES.keySet()));
    }

    @Test
    public void protoOptionMarksMethodsAllowedBeforeAuthentication() {
        final Set<String> declared = new TreeSet<>();
        for (final ServiceDescriptor service : services()) {
            for (final MethodDescriptor method : service.getMethods()) {
                if (method.getOptions().getExtension(Auth.allowedBeforeAuthentication)) {
                    declared.add(service.getFullName() + "/" + method.getName());
                }
            }
        }
        assertFalse("the protos declare allowed_before_authentication on some method", declared.isEmpty());

        final Set<String> generated = new TreeSet<>();
        for (final Supplier<ServerServiceDefinition> service : WIRED_SERVICES.values()) {
            for (final ServerMethodDefinition<?, ?> method : service.get().getMethods()) {
                if (handler(method).isAllowedBeforeAuthentication()) {
                    generated.add(method.getMethodDescriptor().getFullMethodName());
                }
            }
        }
        assertEquals("methods the generated wiring allows before authentication", declared, generated);
    }

    @Test
    public void authorizeKeepsAllowedBeforeAuthentication() {
        for (final Supplier<ServerServiceDefinition> service : WIRED_SERVICES.values()) {
            for (final ServerMethodDefinition<?, ?> method : service.get().getMethods()) {
                final String name = method.getMethodDescriptor().getFullMethodName();
                assertEquals(name + " keeps allowed before authentication through authorize()",
                        handler(method).isAllowedBeforeAuthentication(),
                        handler(reimplement(method)).isAllowedBeforeAuthentication());
            }
        }
    }

    // NewSession and RefreshSessionToken were removed from SessionService before release 44; implementations that
    // still override their hooks must keep compiling for a release.
    @Test
    public void sessionServiceKeepsDeprecatedHooksForRemovedMethods() {
        for (final String name : List.of("onMessageReceivedNewSession", "onMessageReceivedRefreshSessionToken")) {
            final Method hook;
            try {
                hook = SessionServiceAuthWiring.class.getMethod(name, AuthContext.class, HandshakeRequest.class);
            } catch (final NoSuchMethodException e) {
                throw new AssertionError("SessionServiceAuthWiring has " + name + "(AuthContext, HandshakeRequest)", e);
            }
            assertTrue(name + " is a default method", hook.isDefault());
            final Deprecated deprecated = hook.getAnnotation(Deprecated.class);
            assertTrue(name + " is deprecated for removal", deprecated != null && deprecated.forRemoval());
        }
    }

    private static List<ServiceDescriptor> services() {
        final List<ServiceDescriptor> services = new ArrayList<>();
        for (final FileDescriptor file : PROTO_FILES) {
            services.addAll(file.getServices());
        }
        return services;
    }

    private static boolean classExists(final String name) {
        try {
            Class.forName(name);
            return true;
        } catch (final ClassNotFoundException e) {
            return false;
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
