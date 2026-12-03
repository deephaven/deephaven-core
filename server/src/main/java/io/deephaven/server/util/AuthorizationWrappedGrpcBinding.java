//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.server.util;

import io.deephaven.auth.ServiceAuthWiring;
import io.grpc.BindableService;
import io.grpc.MethodDescriptor;
import io.grpc.ServerServiceDefinition;

/**
 * Binds a service with the authorization checks of its {@link ServiceAuthWiring}.
 */
public class AuthorizationWrappedGrpcBinding<ServiceImplBase> implements BindableService {
    private final ServiceAuthWiring<ServiceImplBase> authWiring;
    private final ServiceImplBase delegate;
    private final MethodDescriptor<?, ?>[] allowedBeforeAuthentication;

    /**
     * Creates a binding whose methods all refuse a client that has not authenticated.
     *
     * @param authWiring the authorization checks for the service
     * @param delegate the service implementation
     */
    public AuthorizationWrappedGrpcBinding(ServiceAuthWiring<ServiceImplBase> authWiring, ServiceImplBase delegate) {
        this(authWiring, delegate, new MethodDescriptor<?, ?>[0]);
    }

    /**
     * Creates a binding that lets a client call some of its methods before it has authenticated.
     *
     * @param authWiring the authorization checks for the service
     * @param delegate the service implementation
     * @param allowedBeforeAuthentication the methods that a client may call before it has authenticated; see
     *        {@link ServiceAuthWiring#allowBeforeAuthentication(ServerServiceDefinition, MethodDescriptor...)}
     */
    public AuthorizationWrappedGrpcBinding(
            ServiceAuthWiring<ServiceImplBase> authWiring,
            ServiceImplBase delegate,
            MethodDescriptor<?, ?>... allowedBeforeAuthentication) {
        this.authWiring = authWiring;
        this.delegate = delegate;
        this.allowedBeforeAuthentication = allowedBeforeAuthentication.clone();
    }

    @Override
    public ServerServiceDefinition bindService() {
        return ServiceAuthWiring.allowBeforeAuthentication(authWiring.intercept(delegate), allowedBeforeAuthentication);
    }
}
