//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.web.client.api.barrage.stream;

import com.google.gwt.junit.client.GWTTestCase;
import elemental2.core.JsError;
import elemental2.core.Uint8Array;
import elemental2.dom.URL;
import io.deephaven.proto.backplane.grpc.ConfigServiceGrpc;
import io.deephaven.proto.backplane.script.grpc.ConsoleServiceGrpc;
import io.deephaven.web.client.api.grpc.CustomTransportChannel;
import io.deephaven.web.client.api.grpc.GrpcTransport;
import io.deephaven.web.client.api.grpc.GrpcTransportFactory;
import io.deephaven.web.client.api.grpc.GrpcTransportOptions;
import io.deephaven.web.client.api.grpc.HeaderValueUnion;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptors;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import jsinterop.base.Js;
import jsinterop.base.JsPropertyMap;

import java.util.ArrayList;
import java.util.List;

public class AuthenticationInterceptorTestGwt extends GWTTestCase {
    @Override
    public String getModuleName() {
        return "io.deephaven.web.DeephavenUnitTest";
    }

    /** A stream that never reaches a server; the test plays the server's part through its options. */
    private static class FakeStream implements GrpcTransport {
        private final GrpcTransportOptions options;
        private JsPropertyMap<HeaderValueUnion> requestHeaders;

        FakeStream(GrpcTransportOptions options) {
            this.options = options;
        }

        @Override
        public void start(JsPropertyMap<HeaderValueUnion> metadata) {
            requestHeaders = metadata;
        }

        @Override
        public void sendMessage(Uint8Array msgBytes) {}

        @Override
        public void finishSend() {}

        @Override
        public void cancel() {}

        String authorization() {
            return Js.asPropertyMap(requestHeaders).getAsAny("authorization").asString();
        }

        void respond(String token, String grpcStatus) {
            JsPropertyMap<HeaderValueUnion> headers = JsPropertyMap.of();
            headers.set("content-type", HeaderValueUnion.of("application/grpc-web+proto"));
            headers.set("authorization", HeaderValueUnion.of(token));
            if (grpcStatus != null) {
                headers.set("grpc-status", HeaderValueUnion.of(grpcStatus));
            }
            options.onHeaders.onHeaders(headers, 200);
        }
    }

    private final List<FakeStream> streams = new ArrayList<>();

    private Channel channel(AuthenticationInterceptor auth) {
        GrpcTransportFactory factory = new GrpcTransportFactory() {
            @Override
            public GrpcTransport create(GrpcTransportOptions options) {
                FakeStream stream = new FakeStream(options);
                streams.add(stream);
                return stream;
            }

            @Override
            public boolean getSupportsClientStreaming() {
                return false;
            }
        };
        return ClientInterceptors.intercept(new CustomTransportChannel(new URL("http://localhost:10000/"), factory),
                auth);
    }

    private FakeStream start(Channel channel, MethodDescriptor<?, ?> method) {
        startCall(channel, method);
        return streams.get(streams.size() - 1);
    }

    private static <ReqT, RespT> void startCall(Channel channel, MethodDescriptor<ReqT, RespT> method) {
        channel.newCall(method, CallOptions.DEFAULT).start(new ClientCall.Listener<RespT>() {}, new Metadata());
    }

    public void testDroppedStreamDoesNotRestoreItsOpenTimeToken() {
        AuthenticationInterceptor auth = new AuthenticationInterceptor();
        auth.login("Anonymous", null);
        Channel channel = channel(auth);

        // A long-lived stream opens; the server's response headers carry token A, and the stream stays open.
        FakeStream logs = start(channel, ConsoleServiceGrpc.getSubscribeToLogsMethod());
        assertEquals("Anonymous", logs.authorization());
        logs.respond("Bearer A", null);

        // A later call is answered with the refreshed token B.
        FakeStream refresh = start(channel, ConfigServiceGrpc.getGetConfigurationConstantsMethod());
        assertEquals("Bearer A", refresh.authorization());
        refresh.respond("Bearer B", "0");
        refresh.options.onEnd.onEnd(null);

        // The connection drops, ending the long-lived stream without trailers.
        logs.options.onEnd.onEnd(new JsError("connection lost"));

        FakeStream next = start(channel, ConfigServiceGrpc.getGetConfigurationConstantsMethod());
        assertEquals("a stream opened with token A dropped after the refresh to token B; the next call should send B",
                "Bearer B", next.authorization());
    }
}
