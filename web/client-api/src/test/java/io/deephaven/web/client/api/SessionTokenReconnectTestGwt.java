//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.web.client.api;

import elemental2.promise.Promise;
import io.deephaven.web.client.ide.IdeConnection;

/**
 * Reconnects after the token the connection opened with has expired. Not in {@code ClientIntegrationTestSuite}: it
 * needs a server whose tokens expire quickly, started with {@code -Dhttp.session.durationMs=10000}.
 */
public class SessionTokenReconnectTestGwt extends AbstractAsyncGwtTestCase {
    private static final String SESSION_DURATION = "http.session.durationMs";
    private static final int MAX_SESSION_DURATION_MS = 30_000;

    private final TableSourceBuilder tables = new TableSourceBuilder();

    @Override
    public String getModuleName() {
        return "io.deephaven.web.DeephavenIntegrationTest";
    }

    public void testReconnectAfterOpeningTokenExpires() {
        CuttingTransportFactory transport = new CuttingTransportFactory();
        ConnectOptions options = new ConnectOptions();
        options.transportFactory = transport;
        connect(tables, options)
                .then(session -> lastCoreClient.getServerConfigValues())
                .then(values -> {
                    int durationMs = sessionDurationMs(values);
                    if (durationMs > MAX_SESSION_DURATION_MS) {
                        return Promise.<Object>reject(
                                SESSION_DURATION + " is " + durationMs + "; run against a server started"
                                        + " with -D" + SESSION_DURATION + "=10000");
                    }
                    delayTestFinish(durationMs + 30_000);
                    IdeConnection ide = lastIdeConnection;
                    ide.addEventListener(CoreClient.EVENT_DISCONNECT, e -> {
                    });
                    String staleToken = "the reconnect after a cut " + durationMs + "+ ms after connecting was"
                            + " rejected for authentication; the client sent its opening token, not the refreshed one";
                    Promise<Object> authFailed = new Promise<>((resolve, reject) -> {
                        ide.addEventListener(CoreClient.EVENT_RECONNECT_AUTH_FAILED, e -> reject.onInvoke(staleToken));
                        ide.addEventListener(CoreClient.EVENT_REQUEST_FAILED,
                                e -> reject.onInvoke(staleToken + " (" + e.getDetail() + ")"));
                    });
                    // The server sends a stream's headers, with the current token, along with its first message. A
                    // log message proves this stream holds the opening token when the cut ends it.
                    Promise<Object> firstLog = new Promise<>((resolve, reject) -> ide.onLogMessage(
                            log -> resolve.onInvoke((Object) null)));
                    return Promise.<Object>race(firstLog, delay(5_000).then(
                            ignore -> Promise.reject("no log message arrived on the log stream")))
                            // By now the opening token has expired and the client has refreshed it at least once
                            .then(ignore -> delay(durationMs + 2_000)).then(ignore -> {
                                transport.cutAll();
                                return Promise.<Object>race(
                                        waitForEvent(ide, CoreClient.EVENT_RECONNECT, 10_000).onInvoke(ide),
                                        authFailed);
                            });
                })
                .then(this::finish)
                .catch_(this::report);
    }

    private static int sessionDurationMs(String[][] values) {
        for (String[] pair : values) {
            if (SESSION_DURATION.equals(pair[0])) {
                return Integer.parseInt(pair[1]);
            }
        }
        throw new IllegalStateException(SESSION_DURATION + " is not in the server's client configuration");
    }
}
