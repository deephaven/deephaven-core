Deephaven gRPC Authorization Wiring
===================================

This project holds the per-service authorization hooks for Deephaven's gRPC services: `ServiceAuthWiring` and the
interfaces in `io.deephaven.auth.codegen.impl`, which are generated from the `.proto` files in `proto-backplane-grpc`
on every build.

Configuration
-------------

To configure authorization, implement `io.deephaven.server.auth.AuthorizationProvider` and provide implementations
of the authorization hooks. Each generated wiring interface has `AllowAll` and `DenyAll` implementations to start
from.

Once you have an `AuthorizationProvider`, create your own main method following the patterns found in
`io.deephaven.server.jetty.JettyMain` and `io.deephaven.server.netty.NettyMain`.

Unauthenticated Calls
---------------------

The services bound through a generated `ServiceAuthWiring` refuse a call from a client that has not authenticated with
`UNAUTHENTICATED`, before any authorization hook or the service implementation runs. An `AuthorizationProvider` cannot
grant such a client access to these methods.

The exceptions are the methods whose proto declares `allowed_before_authentication`:
- `ConfigService/GetAuthenticationConstants`
- `ConsoleService/GetConsoleTypes`

The hooks for these methods receive a null `AuthContext` when the caller has not authenticated.

Code Generation
---------------

The `authorization-codegen` project builds a protoc plugin, which the `generateProtobuf` task of `proto-backplane-grpc`
runs alongside the other code generators. Its output is published as that project's `authWiring` configuration, and
this project compiles it.

The plugin reads two options, declared in `deephaven_core/proto/contextual-auth.proto`:
- `contextual_auth`, on a service, selects the contextual wiring (`<Service>ContextualAuthWiring`). Its hooks receive
  the tables the request operates on, so that authorization can depend on them.
- `allowed_before_authentication`, on a method, lets a client that has not authenticated call it. It is not supported
  on services with `contextual_auth`.

Every other service gets a `<Service>AuthWiring` with one hook per request message, plus one per client-streaming call
start.
