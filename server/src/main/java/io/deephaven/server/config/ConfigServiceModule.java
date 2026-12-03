//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.server.config;

import dagger.Module;
import dagger.Provides;
import dagger.multibindings.IntoSet;
import io.deephaven.proto.backplane.grpc.ConfigServiceGrpc;
import io.deephaven.server.auth.AuthorizationProvider;
import io.deephaven.server.util.AuthorizationWrappedGrpcBinding;
import io.grpc.BindableService;

@Module
public interface ConfigServiceModule {
    @Provides
    @IntoSet
    static BindableService bindConfigServiceGrpcImpl(
            AuthorizationProvider authProvider, ConfigServiceGrpcImpl instance) {
        // A client reads the authentication constants to learn how to log in.
        return new AuthorizationWrappedGrpcBinding<>(
                authProvider.getConfigServiceAuthWiring(), instance,
                ConfigServiceGrpc.getGetAuthenticationConstantsMethod());
    }
}
