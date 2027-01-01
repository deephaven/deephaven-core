//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.server.test;

import com.google.common.util.concurrent.ThreadFactoryBuilder;
import com.google.protobuf.ByteString;
import dagger.Module;
import dagger.Provides;
import dagger.multibindings.IntoSet;
import io.deephaven.auth.AuthContext;
import io.deephaven.auth.ServiceAuthWiring;
import io.deephaven.auth.codegen.impl.ConsoleServiceAuthWiring;
import io.deephaven.auth.codegen.impl.TableServiceContextualAuthWiring;
import io.deephaven.base.clock.Clock;
import io.deephaven.base.verify.Assert;
import io.deephaven.client.impl.*;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.liveness.LivenessScopeStack;
import io.deephaven.engine.table.ColumnSource;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.vectors.ColumnVectors;
import io.deephaven.engine.updategraph.OperationInitializer;
import io.deephaven.engine.updategraph.UpdateGraph;
import io.deephaven.engine.util.AbstractScriptSession;
import io.deephaven.engine.util.NoLanguageDeephavenSession;
import io.deephaven.engine.util.ScriptSession;
import io.deephaven.engine.util.TableDiff;
import io.deephaven.engine.util.TableTools;
import io.deephaven.extensions.barrage.BarrageSubscriptionOptions;
import io.deephaven.extensions.barrage.util.BarrageUtil;
import io.deephaven.grpc.compression.CompressionCodecs;
import io.deephaven.io.logger.LogBuffer;
import io.deephaven.io.logger.LogBufferGlobal;
import io.deephaven.plugin.Registration;
import io.deephaven.proto.backplane.grpc.ExportNotification;
import io.deephaven.proto.backplane.grpc.SortTableRequest;
import io.deephaven.proto.backplane.grpc.WrappedAuthenticationRequest;
import io.deephaven.proto.backplane.script.grpc.BindTableToVariableRequest;
import io.deephaven.proto.flight.util.FlightExportTicketHelper;
import io.deephaven.proto.util.ScopeTicketHelper;
import io.deephaven.qst.column.header.ColumnHeader;
import io.deephaven.qst.column.header.ColumnHeaders3;
import io.deephaven.qst.table.NewTable;
import io.deephaven.qst.table.TableSpec;
import io.deephaven.qst.table.TicketTable;
import io.deephaven.server.arrow.ArrowModule;
import io.deephaven.server.arrow.ExchangeMarshallerModule;
import io.deephaven.server.arrow.TransportCompression;
import io.deephaven.server.runner.scheduler.PropagationJobSchedulerTestModule;
import io.deephaven.server.auth.AuthorizationProvider;
import io.deephaven.server.config.ConfigServiceModule;
import io.deephaven.server.console.ConsoleModule;
import io.deephaven.server.console.ScopeTicketResolver;
import io.deephaven.server.log.LogModule;
import io.deephaven.server.plugin.PluginsModule;
import io.deephaven.server.runner.GrpcServer;
import io.deephaven.server.runner.MainHelper;
import io.deephaven.server.session.*;
import io.deephaven.server.table.TableModule;
import io.deephaven.server.table.validation.ExpressionValidatorModule;
import io.deephaven.server.test.TestAuthModule.FakeBearer;
import io.deephaven.server.uri.BarrageTableResolver;
import io.deephaven.server.util.Scheduler;
import io.deephaven.util.QueryConstants;
import io.deephaven.util.SafeCloseable;
import io.deephaven.util.mutable.MutableInt;
import io.deephaven.vector.DoubleVector;
import io.deephaven.vector.IntVector;
import io.deephaven.vector.ObjectVector;
import io.grpc.*;
import io.grpc.CallOptions;
import org.apache.arrow.flight.*;
import org.apache.arrow.flight.auth.ClientAuthHandler;
import org.apache.arrow.flight.auth2.Auth2Constants;
import org.apache.arrow.flight.grpc.CredentialCallOption;
import org.apache.arrow.flight.impl.Flight;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.DateMilliVector;
import org.apache.arrow.vector.DurationVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.TimeNanoVector;
import org.apache.arrow.vector.TimeStampMicroVector;
import org.apache.arrow.vector.TimeStampMilliVector;
import org.apache.arrow.vector.TimeStampNanoVector;
import org.apache.arrow.vector.TimeStampSecVector;
import org.apache.arrow.vector.TimeStampVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.impl.UnionListWriter;
import org.apache.arrow.vector.complex.writer.BaseWriter;
import org.apache.arrow.vector.types.Types;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.commons.lang3.mutable.MutableBoolean;
import org.jetbrains.annotations.Nullable;
import org.junit.*;
import org.junit.rules.ExternalResource;
import org.junit.rules.TestRule;
import org.junit.runner.Description;
import org.junit.runners.model.Statement;

import javax.inject.Named;
import javax.inject.Provider;
import javax.inject.Singleton;
import java.io.IOException;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZonedDateTime;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;

import static org.junit.Assert.*;

/**
 * Deliberately much lower in scope (and running time) than BarrageMessageRoundTripTest, the only purpose of this test
 * is to verify that we can round trip
 */
public abstract class FlightMessageRoundTripTest {
    private static final String ANONYMOUS = "Anonymous";
    private static final String DISABLED_FOR_TEST = "Disabled For Test";

    @Module(includes = {
            ArrowModule.class,
            ConfigServiceModule.class,
            ConsoleModule.class,
            LogModule.class,
            SessionModule.class,
            TableModule.class,
            TestAuthModule.class,
            ObfuscatingErrorTransformerModule.class,
            PluginsModule.class,
            ExchangeMarshallerModule.class,
            PropagationJobSchedulerTestModule.class,
            ExpressionValidatorModule.class,
    })
    public static class FlightTestModule {
        @IntoSet
        @Provides
        TicketResolver ticketResolver(ScopeTicketResolver resolver) {
            return resolver;
        }

        @Singleton
        @Provides
        AbstractScriptSession<?> provideAbstractScriptSession(
                final UpdateGraph updateGraph,
                final OperationInitializer operationInitializer) {
            return new NoLanguageDeephavenSession(
                    updateGraph, operationInitializer, "non-script-session");
        }

        @Provides
        ScriptSession provideScriptSession(AbstractScriptSession<?> scriptSession) {
            return scriptSession;
        }

        @Provides
        @Singleton
        Scheduler provideScheduler() {
            return new Scheduler.DelegatingImpl(
                    Executors.newSingleThreadExecutor(
                            new ThreadFactoryBuilder().setDaemon(true).setNameFormat("test-scheduler-single-%d")
                                    .build()),
                    Executors.newScheduledThreadPool(1,
                            new ThreadFactoryBuilder().setDaemon(true).setNameFormat("test-scheduler-multi-%d")
                                    .build()),
                    Clock.system());
        }

        @Provides
        @Named("session.tokenExpireMs")
        long provideTokenExpireMs() {
            return 60_000_000;
        }

        @Provides
        @Named("http.port")
        int provideHttpPort() {
            return 0;// 'select first available'
        }

        @Provides
        @Named("grpc.maxInboundMessageSize")
        int provideMaxInboundMessageSize() {
            return 1024 * 1024;
        }

        @Provides
        @Nullable
        ScheduledExecutorService provideExecutorService() {
            return null;
        }

        @Provides
        AuthorizationProvider provideAuthorizationProvider(TestAuthorizationProvider provider) {
            return provider;
        }

        @Provides
        @Singleton
        TestAuthorizationProvider provideTestAuthorizationProvider() {
            return new TestAuthorizationProvider();
        }

        @Provides
        @Singleton
        static UpdateGraph provideUpdateGraph() {
            return ExecutionContext.getContext().getUpdateGraph();
        }

        @Provides
        @Singleton
        static OperationInitializer provideOperationInitializer() {
            return ExecutionContext.getContext().getOperationInitializer();
        }
    }

    public interface TestComponent {
        Set<ServerInterceptor> interceptors();

        SessionServiceGrpcImpl sessionGrpcService();

        SessionService sessionService();

        GrpcServer server();

        TestAuthModule.BasicAuthTestImpl basicAuthHandler();

        ExecutionContext executionContext();

        TestAuthorizationProvider authorizationProvider();

        Registration.Callback registration();

        Scheduler serverScheduler();

        Provider<ScriptSession> scriptSessionProvider();
    }

    private LogBuffer logBuffer;
    private GrpcServer server;
    protected int localPort;
    private RootAllocator allocator;
    private FlightClient flightClient;
    private Scheduler.DelegatingImpl serverScheduler;

    protected SessionService sessionService;

    private SessionState currentSession;
    private SafeCloseable executionContext;
    private Location serverLocation;
    protected TestComponent component;

    private ManagedChannel clientChannel;
    private ScheduledExecutorService clientScheduler;
    private Session clientSession;

    @BeforeClass
    public static void setupOnce() throws IOException {
        MainHelper.bootstrapProjectDirectories();
    }

    /**
     * Setup run before each test. Note that this method is not annotated with {@link Before} because we want to control
     * when the server starts using the {@link SetupServerRule}.
     */
    public void setupBefore() throws IOException, InterruptedException {
        logBuffer = new LogBuffer(128);
        LogBufferGlobal.setInstance(logBuffer);

        component = component();

        // JS plugins must be registered after the server is created but before it is started (this pattern is used in
        // DeephavenApiServer). The default test configuration will create the server here and then start the server in
        // in the SetupServerRule. For tests that need to register JS plugins, they can defer the server start using
        // the @DeferServerStart annotation. Tests can then register plugins and manually start the server.
        server = component.server();
    }

    /**
     * Starts the server. Gets automatically called by the {@link SetupServerRule} unless the test is annotated with a
     * {@link DeferServerStart} annotation.
     */
    public void startServer() throws IOException, InterruptedException {
        // open execution context immediately so it can be used when resolving `scriptSession`
        executionContext = component.executionContext().open();

        server.start();
        localPort = server.getPort();
        serverScheduler = (Scheduler.DelegatingImpl) component.serverScheduler();

        sessionService = component.sessionService();

        serverLocation = Location.forGrpcInsecure("localhost", localPort);
        currentSession = sessionService.newSession(new AuthContext.SuperUser());
        allocator = new RootAllocator();
        flightClient = FlightClient.builder().location(serverLocation)
                .allocator(allocator).intercept(info -> new FlightClientMiddleware() {
                    @Override
                    public void onBeforeSendingHeaders(CallHeaders outgoingHeaders) {
                        String token = currentSession.getExpiration().token.toString();
                        outgoingHeaders.insert("Authorization", Auth2Constants.BEARER_PREFIX + token);
                    }

                    @Override
                    public void onHeadersReceived(CallHeaders incomingHeaders) {}

                    @Override
                    public void onCallCompleted(CallStatus status) {}
                }).build();

        clientChannel = ManagedChannelBuilder.forTarget("localhost:" + localPort)
                .usePlaintext()
                .intercept(new TestAuthClientInterceptor(currentSession.getExpiration().token.toString()))
                .build();

        clientScheduler = Executors.newSingleThreadScheduledExecutor(
                new ThreadFactoryBuilder().setDaemon(true).setNameFormat("test-client-scheduler-%d").build());

        clientSession = SessionImpl
                .create(SessionImplConfig.from(SessionConfig.builder().build(), clientChannel, clientScheduler));
    }

    private static final class TestAuthClientInterceptor implements ClientInterceptor {
        final BearerHandler callCredentials = new BearerHandler();

        public TestAuthClientInterceptor(String bearerToken) {
            callCredentials.setBearerToken(bearerToken);
        }

        @Override
        public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(MethodDescriptor<ReqT, RespT> method,
                CallOptions callOptions, Channel next) {
            return next.newCall(method, callOptions.withCallCredentials(callCredentials));
        }
    }

    protected abstract TestComponent component();

    /**
     * @return the compression types the server under test can compress responses and decompress requests with; by
     *         default every type the server's configuration leaves enabled, as the Jetty server registers them all
     */
    protected Set<String> serverCompressionTypes() {
        return Set.copyOf(TransportCompression.ENABLED_TYPES);
    }

    /**
     * @param candidates the types the table allows that the client accepts, in the table's order
     * @return the first of {@code candidates} the server under test can compress with, else {@code identity}
     */
    private String sentEncoding(final String... candidates) {
        for (final String candidate : candidates) {
            if (serverCompressionTypes().contains(candidate)) {
                return candidate;
            }
        }
        return "identity";
    }

    @After
    public void teardown() throws InterruptedException {
        component.scriptSessionProvider().get().cleanup();

        clientSession.close();
        clientScheduler.shutdownNow();
        clientChannel.shutdownNow();

        sessionService.closeAllSessions();
        executionContext.close();

        closeClient();
        server.beginShutdown();
        server.stopWithTimeout(1, TimeUnit.MINUTES);
        serverScheduler.shutdown();

        try {
            server.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        } finally {
            server = null;
        }

        LogBufferGlobal.clear(logBuffer);
    }

    private void closeClient() {
        try {
            flightClient.close();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }

    /**
     * Annotation to defer auto server start. See {@link SetupServerRule}.
     */
    @Retention(RetentionPolicy.RUNTIME)
    public @interface DeferServerStart {
    }

    /**
     * A JUnit rule that sets up a server before a test runs. The server will also be started unless the test is
     * annotated with a {@link DeferServerStart} annotation.
     */
    public class SetupServerRule implements TestRule {
        @Override
        public Statement apply(Statement statement, Description description) {
            return new Statement() {
                @Override
                public void evaluate() throws Throwable {
                    setupBefore();

                    boolean autoStart = description.getAnnotation(DeferServerStart.class) == null;
                    if (autoStart) {
                        startServer();
                    }
                    statement.evaluate();
                }
            };
        }
    }

    @Rule
    public final SetupServerRule startServerRule = new SetupServerRule();

    @Rule
    public final ExternalResource livenessRule = new ExternalResource() {
        SafeCloseable scope;

        @Override
        protected void before() {
            scope = LivenessScopeStack.open();
        }

        @Override
        protected void after() {
            if (scope != null) {
                scope.close();
                scope = null;
            }
        }
    };

    private void fullyReadStream(Ticket ticket, boolean expectError) {
        try (final FlightStream stream = flightClient.getStream(ticket)) {
            // noinspection StatementWithEmptyBody
            while (stream.next());
            if (expectError) {
                fail("expected error");
            }
        } catch (Exception ignored) {
        }
    }

    @Test
    public void testLoginHandshakeBasicAuth() throws IOException, InterruptedException {
        closeClient();
        flightClient = FlightClient.builder().location(serverLocation)
                .allocator(allocator)
                .build();

        ExecutionContext.getContext().getQueryScope().putParam("test", TableTools.emptyTable(10).update("I=i"));

        // do get cannot be invoked by unauthenticated user
        final Ticket ticket = new Ticket("s/test".getBytes(StandardCharsets.UTF_8));
        fullyReadStream(ticket, true);

        // now login
        component.basicAuthHandler().validLogins.put("HANDSHAKE", "BASIC_AUTH");
        flightClient.authenticateBasic("HANDSHAKE", "BASIC_AUTH");

        // now we should see the scope variable
        fullyReadStream(ticket, false);
    }

    @Test
    public void testLoginHeaderBasicAuth() {
        closeClient();
        flightClient = FlightClient.builder().location(serverLocation)
                .allocator(allocator)
                .build();

        ExecutionContext.getContext().getQueryScope().putParam("test", TableTools.emptyTable(10).update("I=i"));

        // do get cannot be invoked by unauthenticated user
        final Ticket ticket = new Ticket("s/test".getBytes(StandardCharsets.UTF_8));
        fullyReadStream(ticket, true);

        // now login
        component.basicAuthHandler().validLogins.put("HANDSHAKE", "BASIC_AUTH");
        final Optional<CredentialCallOption> authOpt = flightClient.authenticateBasicToken("HANDSHAKE", "BASIC_AUTH");

        final CredentialCallOption auth = authOpt.orElseGet(() -> {
            throw Status.UNAUTHENTICATED.asRuntimeException();
        });

        // now we should see the scope variable
        fullyReadStream(ticket, false);
    }

    @Test
    public void testLoginHeaderCustomBearer() {
        closeClient();
        ExecutionContext.getContext().getQueryScope().putParam("test", TableTools.emptyTable(10).update("I=i"));

        // add the bearer token override
        final MutableBoolean tokenChanged = new MutableBoolean();
        flightClient = FlightClient.builder().location(serverLocation)
                .allocator(allocator)
                .intercept(info -> new FlightClientMiddleware() {
                    String currToken = Auth2Constants.BEARER_PREFIX + FakeBearer.TOKEN;

                    @Override
                    public void onBeforeSendingHeaders(CallHeaders outgoingHeaders) {
                        outgoingHeaders.insert(Auth2Constants.AUTHORIZATION_HEADER, currToken);
                    }

                    @Override
                    public void onHeadersReceived(CallHeaders incomingHeaders) {
                        String newToken = incomingHeaders.get(Auth2Constants.AUTHORIZATION_HEADER);
                        if (newToken != null) {
                            tokenChanged.setTrue();
                            currToken = newToken;
                        }
                    }

                    @Override
                    public void onCallCompleted(CallStatus status) {}
                }).build();

        // We will authenticate just prior to the do get request, so we should see the test table.
        final Ticket ticket = new Ticket("s/test".getBytes(StandardCharsets.UTF_8));
        fullyReadStream(ticket, false);
        Assert.eqTrue(tokenChanged.booleanValue(), "tokenChanged"); // assert we were sent a session token
    }

    @Test
    public void testLoginHandshakeAnonymous() {
        closeClient();
        flightClient = FlightClient.builder().location(serverLocation)
                .allocator(allocator)
                .build();

        ExecutionContext.getContext().getQueryScope().putParam("test", TableTools.emptyTable(10).update("I=i"));

        // do get cannot be invoked by unauthenticated user
        final Ticket ticket = new Ticket("s/test".getBytes(StandardCharsets.UTF_8));
        fullyReadStream(ticket, false);

        flightClient.authenticate(new ClientAuthHandler() {
            byte[] callToken = new byte[0];

            @Override
            public void authenticate(ClientAuthSender outgoing, Iterator<byte[]> incoming) {
                WrappedAuthenticationRequest request = WrappedAuthenticationRequest.newBuilder()
                        .setType(ANONYMOUS)
                        .setPayload(ByteString.EMPTY)
                        .build();
                outgoing.send(request.toByteArray());

                callToken = incoming.next();
            }

            @Override
            public byte[] getCallToken() {
                return callToken;
            }
        });

        // now we should see the scope variable
        fullyReadStream(ticket, false);
    }

    @Test
    public void testLoginHeaderAnonymous() {
        final String ANONYMOUS = "Anonymous";

        closeClient();
        ExecutionContext.getContext().getQueryScope().putParam("test", TableTools.emptyTable(10).update("I=i"));

        final MutableBoolean tokenChanged = new MutableBoolean();
        flightClient = FlightClient.builder().location(serverLocation)
                .allocator(allocator)
                .intercept(info -> new FlightClientMiddleware() {
                    String currToken = ANONYMOUS;

                    @Override
                    public void onBeforeSendingHeaders(CallHeaders outgoingHeaders) {
                        outgoingHeaders.insert(Auth2Constants.AUTHORIZATION_HEADER, currToken);
                    }

                    @Override
                    public void onHeadersReceived(CallHeaders incomingHeaders) {
                        String newToken = incomingHeaders.get(Auth2Constants.AUTHORIZATION_HEADER);
                        if (newToken != null) {
                            tokenChanged.setTrue();
                            currToken = newToken;
                        }
                    }

                    @Override
                    public void onCallCompleted(CallStatus status) {}
                }).build();

        // We will authenticate just prior to the do get request, so we should see the test table.
        final Ticket ticket = new Ticket("s/test".getBytes(StandardCharsets.UTF_8));
        fullyReadStream(ticket, false);
        Assert.eqTrue(tokenChanged.booleanValue(), "tokenChanged"); // assert we were sent a session token
    }

    @Test
    public void testSimpleEmptyTableDoGet() throws Exception {
        Flight.Ticket simpleTableTicket = FlightExportTicketHelper.exportIdToFlightTicket(1);
        currentSession.newExport(simpleTableTicket, "test")
                .submit(() -> TableTools.emptyTable(10).update("I=i"));

        long totalRowCount = 0;
        try (FlightStream stream = flightClient.getStream(new Ticket(simpleTableTicket.getTicket().toByteArray()))) {
            while (stream.next()) {
                VectorSchemaRoot root = stream.getRoot();
                totalRowCount += root.getRowCount();

                // only one column was sent
                assertEquals(1, root.getFieldVectors().size());
                Field i = root.getSchema().findField("I");

                // all DH columns are nullable, even primitives
                assertTrue(i.getFieldType().isNullable());
                // verify it is a java int type, which is an arrow 32bit int
                assertEquals(ArrowType.ArrowTypeID.Int, i.getFieldType().getType().getTypeID());
                assertEquals(32, ((ArrowType.Int) i.getFieldType().getType()).getBitWidth());
                assertEquals("int", i.getMetadata().get("deephaven:type"));
            }

            // row count should match what we expect
            assertEquals(10, totalRowCount);
        }
    }

    @Test
    public void testZeroRowTableDoGet() throws Exception {
        Flight.Ticket zeroRowTableTicket = FlightExportTicketHelper.exportIdToFlightTicket(1);
        currentSession.newExport(zeroRowTableTicket, "test")
                .submit(() -> TableTools.emptyTable(0).update("I=i"));

        long totalRowCount = 0;
        try (FlightStream stream = flightClient.getStream(new Ticket(zeroRowTableTicket.getTicket().toByteArray()))) {
            assertEquals(1, stream.getSchema().getFields().size());
            while (stream.next()) {
                totalRowCount += stream.getRoot().getRowCount();
            }
        }
        assertEquals(0, totalRowCount);
    }

    @Test
    public void testZeroRowDoPut() {
        final int exportId = nextTicket++;

        try (final RootAllocator allocator = new RootAllocator(Integer.MAX_VALUE);
                final VectorSchemaRoot root = VectorSchemaRoot.create(createDoubleArraySchema(), allocator)) {
            final FlightClient.ClientStreamListener stream = flightClient.startPut(
                    FlightDescriptor.path("export", Integer.toString(exportId)), root, new SyncPutListener());

            root.setRowCount(0);
            stream.putNext();
            stream.completed();
            stream.getResult();

            final SessionState.ExportObject<Table> result = currentSession.getExport(exportId);
            Assert.eq(result.getState(), "result.getState()",
                    ExportNotification.State.EXPORTED, "ExportNotification.State.EXPORTED");
            Assert.eq(result.get().size(), "result.get().size()", 0);
        }
    }

    @Test
    public void testComplexTypedTable() throws Exception {
        Flight.Ticket simpleTableTicket = FlightExportTicketHelper.exportIdToFlightTicket(1);
        currentSession.newExport(simpleTableTicket, "test")
                .submit(() -> TableTools.emptyTable(1)
                        .update("triplevector_int=i", "triplevector_string=``").groupBy()
                        .update("doublevector_int=i", "doublevector_string=``").groupBy()
                        .update("vector_int=i", "vector_string=``").groupBy()
                        .update("array_int=new int[]{i}", "doublearray_int=new int[][] {{i}}",
                                "array_string=new String[]{``}",
                                "doublearray_string=new String[][]{{``}}"));

        Map<String, Field> arrowFieldTypeMap = new HashMap<>();
        Map<String, String> dhTypeMap = new HashMap<>();
        Map<String, String> dhComponentTypeMap = new HashMap<>();
        int seen = 0;
        try (FlightStream stream = flightClient.getStream(new Ticket(simpleTableTicket.getTicket().toByteArray()))) {
            Schema schema = stream.getSchema();
            for (Field field : schema.getFields()) {
                if (!field.getName().isBlank()) {
                    seen++;
                    switch (field.getName()) {
                        case "triplevector_int": {
                            assertEquals(ArrowType.ArrowTypeID.List, field.getType().getTypeID());
                            List<Field> children = field.getChildren();
                            assertEquals(1, children.size());
                            Field child = children.get(0);
                            assertEquals(ArrowType.ArrowTypeID.List, child.getType().getTypeID());
                            List<Field> grandChildren = child.getChildren();
                            assertEquals(1, grandChildren.size());
                            Field grandChild = grandChildren.get(0);
                            // Even though this is a primitive int vector, the third layer of wrapping means it has to
                            // be made into a string
                            assertEquals(ArrowType.ArrowTypeID.Utf8, grandChild.getType().getTypeID());

                            assertEquals(ObjectVector.class.getName(), field.getMetadata().get("deephaven:type"));
                            assertEquals(ObjectVector.class.getName(),
                                    field.getMetadata().get("deephaven:componentType"));
                            break;
                        }
                        case "triplevector_string": {
                            assertEquals(ArrowType.ArrowTypeID.List, field.getType().getTypeID());
                            List<Field> children = field.getChildren();
                            assertEquals(1, children.size());
                            Field child = children.get(0);
                            assertEquals(ArrowType.ArrowTypeID.List, child.getType().getTypeID());
                            List<Field> grandChildren = child.getChildren();
                            assertEquals(1, grandChildren.size());
                            Field grandChild = grandChildren.get(0);
                            // Even though this is a ObjectVector<String>, the third layer of wrapping means it has to
                            // be made into a string
                            assertEquals(ArrowType.ArrowTypeID.Utf8, grandChild.getType().getTypeID());

                            assertEquals(ObjectVector.class.getName(), field.getMetadata().get("deephaven:type"));
                            assertEquals(ObjectVector.class.getName(),
                                    field.getMetadata().get("deephaven:componentType"));
                            break;
                        }
                        case "doublevector_int": {
                            assertEquals(ArrowType.ArrowTypeID.List, field.getType().getTypeID());
                            List<Field> children = field.getChildren();
                            assertEquals(1, children.size());
                            Field child = children.get(0);
                            assertEquals(ArrowType.ArrowTypeID.List, child.getType().getTypeID());
                            List<Field> grandChildren = child.getChildren();
                            assertEquals(1, grandChildren.size());
                            Field grandChild = grandChildren.get(0);
                            assertEquals(ArrowType.ArrowTypeID.Int, grandChild.getType().getTypeID());
                            assertEquals(ObjectVector.class.getName(), field.getMetadata().get("deephaven:type"));
                            assertEquals(IntVector.class.getName(), field.getMetadata().get("deephaven:componentType"));
                            break;
                        }
                        case "doublevector_string": {
                            assertEquals(ArrowType.ArrowTypeID.List, field.getType().getTypeID());
                            List<Field> children = field.getChildren();
                            assertEquals(1, children.size());
                            Field child = children.get(0);
                            assertEquals(ArrowType.ArrowTypeID.List, child.getType().getTypeID());
                            List<Field> grandChildren = child.getChildren();
                            assertEquals(1, grandChildren.size());
                            Field grandChild = grandChildren.get(0);
                            assertEquals(ArrowType.ArrowTypeID.Utf8, grandChild.getType().getTypeID());
                            assertEquals(ObjectVector.class.getName(), field.getMetadata().get("deephaven:type"));
                            assertEquals(ObjectVector.class.getName(),
                                    field.getMetadata().get("deephaven:componentType"));
                            break;
                        }
                        case "vector_int": {
                            assertEquals(ArrowType.ArrowTypeID.List, field.getType().getTypeID());
                            List<Field> children = field.getChildren();
                            assertEquals(1, children.size());
                            Field child = children.get(0);
                            assertEquals(ArrowType.ArrowTypeID.Int, child.getType().getTypeID());
                            assertEquals(IntVector.class.getName(), field.getMetadata().get("deephaven:type"));
                            assertEquals("int", field.getMetadata().get("deephaven:componentType"));
                            break;
                        }
                        case "vector_string": {
                            assertEquals(ArrowType.ArrowTypeID.List, field.getType().getTypeID());
                            List<Field> children = field.getChildren();
                            assertEquals(1, children.size());
                            Field child = children.get(0);
                            assertEquals(ArrowType.ArrowTypeID.Utf8, child.getType().getTypeID());
                            assertEquals(ObjectVector.class.getName(), field.getMetadata().get("deephaven:type"));
                            assertEquals("java.lang.String", field.getMetadata().get("deephaven:componentType"));
                            break;
                        }
                        case "array_int": {
                            assertEquals(ArrowType.ArrowTypeID.List, field.getType().getTypeID());
                            List<Field> children = field.getChildren();
                            assertEquals(1, children.size());
                            Field child = children.get(0);
                            assertEquals(ArrowType.ArrowTypeID.Int, child.getType().getTypeID());
                            assertEquals("int[]", field.getMetadata().get("deephaven:type"));
                            assertEquals("int", field.getMetadata().get("deephaven:componentType"));
                            break;
                        }
                        case "doublearray_int": {
                            assertEquals(ArrowType.ArrowTypeID.List, field.getType().getTypeID());
                            List<Field> children = field.getChildren();
                            assertEquals(1, children.size());
                            Field child = children.get(0);
                            assertEquals(ArrowType.ArrowTypeID.List, child.getType().getTypeID());
                            List<Field> grandChildren = child.getChildren();
                            assertEquals(1, grandChildren.size());
                            Field grandChild = grandChildren.get(0);
                            assertEquals(ArrowType.ArrowTypeID.Int, grandChild.getType().getTypeID());
                            assertEquals("int[][]", field.getMetadata().get("deephaven:type"));
                            assertEquals("int[]", field.getMetadata().get("deephaven:componentType"));
                            break;
                        }
                        case "array_string": {
                            assertEquals(ArrowType.ArrowTypeID.List, field.getType().getTypeID());
                            List<Field> children = field.getChildren();
                            assertEquals(1, children.size());
                            Field child = children.get(0);
                            assertEquals(ArrowType.ArrowTypeID.Utf8, child.getType().getTypeID());
                            assertEquals("java.lang.String[]", field.getMetadata().get("deephaven:type"));
                            assertEquals("java.lang.String", field.getMetadata().get("deephaven:componentType"));

                            break;
                        }
                        case "doublearray_string": {
                            assertEquals(ArrowType.ArrowTypeID.List, field.getType().getTypeID());
                            List<Field> children = field.getChildren();
                            assertEquals(1, children.size());
                            Field child = children.get(0);
                            assertEquals(ArrowType.ArrowTypeID.List, child.getType().getTypeID());
                            List<Field> grandChildren = child.getChildren();
                            assertEquals(1, grandChildren.size());
                            Field grandChild = grandChildren.get(0);
                            assertEquals(ArrowType.ArrowTypeID.Utf8, grandChild.getType().getTypeID());
                            assertEquals("java.lang.String[][]", field.getMetadata().get("deephaven:type"));
                            assertEquals("java.lang.String[]", field.getMetadata().get("deephaven:componentType"));

                            break;
                        }
                        default:
                            fail("Unexpected field: " + field.getName());
                    }
                    arrowFieldTypeMap.put(field.getName(), field);
                    dhTypeMap.put(field.getName(), field.getMetadata().get("deephaven:type"));
                    dhComponentTypeMap.put(field.getName(), field.getMetadata().get("deephaven:componentType"));
                }
            }
        }
        assertEquals(10, seen);
    }

    @Test
    public void testRoundTripData() throws Exception {
        // tables without columns, as flight-based way of doing emptyTable
        assertRoundTripDataEqual(TableTools.emptyTable(0));
        assertRoundTripDataEqual(TableTools.emptyTable(10));

        // simple values, no nulls
        assertRoundTripDataEqual(TableTools.emptyTable(10).update("empty=String.valueOf(i)"));
        assertRoundTripDataEqual(TableTools.emptyTable(10).update("empty=(int)i"));
        assertRoundTripDataEqual(TableTools.emptyTable(10).update("empty=\"\""));
        assertRoundTripDataEqual(TableTools.emptyTable(10).update("empty=0"));

        // non-flat RowSet
        assertRoundTripDataEqual(TableTools.emptyTable(10).where("i % 2 == 0").update("I=i"));

        // all null values in columns
        assertRoundTripDataEqual(TableTools.emptyTable(10).update("empty=(int)null"));
        assertRoundTripDataEqual(TableTools.emptyTable(10).update("empty=(String)null"));

        // some nulls in columns
        assertRoundTripDataEqual(TableTools.emptyTable(10).update("empty= ((i % 2) == 0) ? i : (int)null"));
        assertRoundTripDataEqual(
                TableTools.emptyTable(10).update("empty= ((i % 2) == 0) ? String.valueOf(i) : (String)null"));

        // list columns
        assertRoundTripDataEqual(TableTools.emptyTable(5).update("A=i").groupBy().join(TableTools.emptyTable(5)));
    }

    @Test
    public void testTimestampColumns() throws Exception {
        assertRoundTripDataEqual(TableTools.emptyTable(10).update("tm = DateTimeUtils.now()"));
        assertRoundTripDataEqual(TableTools.emptyTable(10).update("instant = java.time.Instant.now()"));
        assertRoundTripDataEqual(TableTools.emptyTable(10).update("zonedDateTime = java.time.ZonedDateTime.now()"));
    }

    @Test
    public void testStringCol() throws Exception {
        assertRoundTripDataEqual(TableTools.emptyTable(10).update("S = \"test\""));
        assertRoundTripDataEqual(TableTools.emptyTable(10).update("S = new String[] {\"test\", \"42\"}"));
        assertRoundTripDataEqual(TableTools.emptyTable(10).update("S = new String[][] {new String[] {\"t1\"}}"));

        assertRoundTripDataEqual(TableTools.emptyTable(10).update("S = new String[][][] {" +
                "null, new String[][] {" +
                "   null, " +
                "   new String[] {" +
                "       null, \"elem_1_1_1\"" +
                "}}, new String[][] {" +
                "   null, " +
                "   new String[] {" +
                "       null, \"elem_2_1_1\"" +
                "   }, new String[] {" +
                "       null, \"elem_2_2_1\", \"elem_2_2_2\"" +
                "}}, new String[][] {" +
                "   null, " +
                "   new String[] {" +
                "       null, \"elem_3_1_1\"" +
                "   }, new String[] {" +
                "       null, \"elem_3_2_1\", \"elem_3_2_2\"" +
                "   }, new String[] {" +
                "       null, \"elem_3_3_1\", \"elem_3_3_2\", \"elem_3_3_3\"" +
                "}}}"));
    }

    @Test
    public void testLongCol() throws Exception {
        assertRoundTripDataEqual(TableTools.emptyTable(10).update("L = ii"));
        assertRoundTripDataEqual(TableTools.emptyTable(10).update("L = new long[] {ii}"));
        assertRoundTripDataEqual(TableTools.emptyTable(10).update("L = new long[][] {new long[] {ii}}"));
        assertRoundTripDataEqual(TableTools.emptyTable(10).update("L = (Long)ii"));
        assertRoundTripDataEqual(TableTools.emptyTable(10).update("L = new Long[] {ii}"));
        assertRoundTripDataEqual(TableTools.emptyTable(10).update("L = new Long[] {ii, null}"));
        assertRoundTripDataEqual(TableTools.emptyTable(10).update("L = new Long[][] {new Long[] {ii}}"));
        assertRoundTripDataEqual(TableTools.emptyTable(10).update("L = new Long[][] {null, new Long[] {null, ii}}"));
        assertRoundTripDataEqual(TableTools.emptyTable(10).update("L = io.deephaven.util.QueryConstants.NULL_LONG"));
        assertRoundTripDataEqual(
                TableTools.emptyTable(10).update("L = new long[] {0, -1, io.deephaven.util.QueryConstants.NULL_LONG}"));
    }

    @Test
    public void testBoolCol() throws Exception {
        assertRoundTripDataEqual(TableTools.emptyTable(10).update("B = true"));
        assertRoundTripDataEqual(TableTools.emptyTable(10).update("B = new boolean[] {true, false}"));
        assertRoundTripDataEqual(TableTools.emptyTable(10)
                .update("B = new boolean[][] {new boolean[] {false, true}}"));
        assertRoundTripDataEqual(TableTools.emptyTable(10).update("B = (Boolean)true"));
        assertRoundTripDataEqual(TableTools.emptyTable(10).update("B = new Boolean[] {true, false}"));
        assertRoundTripDataEqual(TableTools.emptyTable(10)
                .update("B = new Boolean[] {null, true, false}"));
        assertRoundTripDataEqual(TableTools.emptyTable(10)
                .update("B = io.deephaven.util.QueryConstants.NULL_BOOLEAN"));
        assertRoundTripDataEqual(TableTools.emptyTable(10)
                .update("B = new Boolean[] {true, false, io.deephaven.util.QueryConstants.NULL_BOOLEAN}"));
        assertRoundTripDataEqual(TableTools.emptyTable(10)
                .update("B = new Boolean[][] {new Boolean[] {false, true}}"));
        assertRoundTripDataEqual(TableTools.emptyTable(10)
                .update("B = new Boolean[][] {null, new Boolean[] {false, null, true}}"));
    }

    @Test
    public void testLocalDateCol() throws Exception {
        final Table source = TableTools.emptyTable(10).update("LD = java.time.LocalDate.ofEpochDay(ii)");
        final ColumnSource<LocalDate> ld = source.getColumnSource("LD");
        // the table may arrive in several record batches; each batch's rows start at the batch's offset in the table
        final MutableInt batchOffset = new MutableInt(0);
        assertRoundTripDataEqual(true, null, source,
                recordBatch -> {
                    final FieldVector fv = recordBatch.getFieldVectors().get(0);
                    final DateMilliVector dmv = (DateMilliVector) fv;
                    for (int ii = 0; ii < recordBatch.getRowCount(); ++ii) {
                        Assert.equals(ld.get(batchOffset.get() + ii), "ld.get(batchOffset.get() + ii)",
                                dmv.getObject(ii).toLocalDate(), "dmv.getObject(ii).toLocalDate()");
                    }
                    batchOffset.add(recordBatch.getRowCount());
                });
        Assert.eq(batchOffset.get(), "batchOffset.get()", source.intSize(), "source.intSize()");
    }

    @Test
    public void testLocalTimeCol() throws Exception {
        final Table source = TableTools.emptyTable(10).update("LT = java.time.LocalTime.ofSecondOfDay(ii * 60 * 60)");
        final ColumnSource<LocalTime> lt = source.getColumnSource("LT");
        // the table may arrive in several record batches; each batch's rows start at the batch's offset in the table
        final MutableInt batchOffset = new MutableInt(0);
        assertRoundTripDataEqual(true, null, source,
                recordBatch -> {
                    final FieldVector fv = recordBatch.getFieldVectors().get(0);
                    final TimeNanoVector tnv = (TimeNanoVector) fv;
                    for (int ii = 0; ii < recordBatch.getRowCount(); ++ii) {
                        Assert.eq(lt.get(batchOffset.get() + ii).toNanoOfDay(),
                                "lt.get(batchOffset.get() + ii).toNanoOfDay()", tnv.get(ii), "tnv.get(ii)");
                    }
                    batchOffset.add(recordBatch.getRowCount());
                });
        Assert.eq(batchOffset.get(), "batchOffset.get()", source.intSize(), "source.intSize()");
    }

    @Test
    public void testFlightInfo() {
        final String staticTableName = "flightInfoTest";
        final String tickingTableName = "flightInfoTestTicking";
        final Table table = TableTools.emptyTable(10).update("I = i");

        final Table tickingTable = ExecutionContext.getContext().getUpdateGraph().sharedLock().computeLocked(
                () -> TableTools.timeTable(1_000_000).update("I = i"));

        // stuff table into the scope
        ExecutionContext.getContext().getQueryScope().putParam(staticTableName, table);
        ExecutionContext.getContext().getQueryScope().putParam(tickingTableName, tickingTable);

        // test fetch info from scoped ticket
        assertInfoMatchesTable(flightClient.getInfo(arrowFlightDescriptorForName(staticTableName)), table);
        assertInfoMatchesTable(flightClient.getInfo(arrowFlightDescriptorForName(tickingTableName)), tickingTable);

        // test list flights which runs through scoped tickets
        final MutableInt seenTables = new MutableInt();
        flightClient.listFlights(Criteria.ALL).forEach(fi -> {
            seenTables.increment();
            if (fi.getDescriptor().equals(arrowFlightDescriptorForName(staticTableName))) {
                assertInfoMatchesTable(fi, table);
            } else {
                assertInfoMatchesTable(fi, tickingTable);
            }
        });

        Assert.eq(seenTables.get(), "seenTables.get()", 2);
    }

    @Test
    public void testGetSchema() {
        final String staticTableName = "flightInfoTest";
        final String tickingTableName = "flightInfoTestTicking";
        final Table table = TableTools.emptyTable(10).update("I = i");

        final Table tickingTable = ExecutionContext.getContext().getUpdateGraph().sharedLock().computeLocked(
                () -> TableTools.timeTable(1_000_000).update("I = i"));

        // stuff table into the scope
        ExecutionContext.getContext().getQueryScope().putParam(staticTableName, table);
        ExecutionContext.getContext().getQueryScope().putParam(tickingTableName, tickingTable);

        // test fetch info from scoped ticket
        assertSchemaMatchesTable(flightClient.getSchema(arrowFlightDescriptorForName(staticTableName)).getSchema(),
                table);
        assertSchemaMatchesTable(flightClient.getSchema(arrowFlightDescriptorForName(tickingTableName)).getSchema(),
                tickingTable);

        // test list flights which runs through scoped tickets
        final MutableInt seenTables = new MutableInt();
        flightClient.listFlights(Criteria.ALL).forEach(fi -> {
            seenTables.increment();
            if (fi.getDescriptor().equals(arrowFlightDescriptorForName(staticTableName))) {
                assertInfoMatchesTable(fi, table);
            } else {
                assertInfoMatchesTable(fi, tickingTable);
            }
        });

        Assert.eq(seenTables.get(), "seenTables.get()", 2);
    }

    @Test
    public void testDoExchangeSnapshot() throws Exception {
        final String staticTableName = "flightInfoTest";
        final Table table = TableTools.emptyTable(10).update("I = i", "J = i + 0.01");

        // stuff table into the scope
        ExecutionContext.getContext().getQueryScope().putParam(staticTableName, table);

        // build up a snapshot request
        byte[] magic = new byte[] {100, 112, 104, 110}; // equivalent to '0x6E687064' (ASCII "dphn")

        FlightDescriptor fd = FlightDescriptor.command(magic);

        try (FlightClient.ExchangeReaderWriter erw = flightClient.doExchange(fd);
                final RootAllocator allocator = new RootAllocator(Integer.MAX_VALUE)) {

            byte[] msg = BarrageUtil.createSnapshotRequestMetadataBytes(ScopeTicketHelper.nameToBytes(staticTableName),
                    io.deephaven.extensions.barrage.BarrageSnapshotOptions.builder().build());
            ArrowBuf data = allocator.buffer(msg.length);
            data.writeBytes(msg);

            erw.getWriter().putMetadata(data);
            erw.getWriter().completed();

            // read everything from the server (expecting schema message and one data message)
            int totalRowCount = 0;
            while (erw.getReader().next()) {
                final int offset = totalRowCount;
                final VectorSchemaRoot root = erw.getReader().getRoot();
                final int rowCount = root.getRowCount();
                totalRowCount += rowCount;

                // check the values against the source table
                final org.apache.arrow.vector.IntVector iv = (org.apache.arrow.vector.IntVector) root.getVector(0);
                final IntVector sourceInts =
                        ColumnVectors.ofInt(table, table.getDefinition().getColumns().get(0).getName());
                for (int i = 0; i < rowCount; ++i) {
                    assertEquals("int match:", sourceInts.get(offset + i), iv.get(i));
                }
                final org.apache.arrow.vector.Float8Vector dv =
                        (org.apache.arrow.vector.Float8Vector) root.getVector(1);
                final DoubleVector sourceDoubles =
                        ColumnVectors.ofDouble(table, table.getDefinition().getColumns().get(1).getName());
                for (int i = 0; i < rowCount; ++i) {
                    assertEquals("double match: ", sourceDoubles.get(offset + i), dv.get(i), 0.000001);
                }
            }
            assertEquals(table.size(), totalRowCount);
        }
    }

    @Test
    public void testDoExchangeSecondSnapshotRequestRejected() throws Exception {
        final String staticTableName = "secondSnapshotRequestTest";
        final Table table = TableTools.emptyTable(10).update("I = i", "J = i + 0.01");
        ExecutionContext.getContext().getQueryScope().putParam(staticTableName, table);

        final byte[] magic = new byte[] {100, 112, 104, 110}; // equivalent to '0x6E687064' (ASCII "dphn")
        final byte[] msg = BarrageUtil.createSnapshotRequestMetadataBytes(
                ScopeTicketHelper.nameToBytes(staticTableName),
                io.deephaven.extensions.barrage.BarrageSnapshotOptions.builder().build());

        try (FlightClient.ExchangeReaderWriter erw = flightClient.doExchange(FlightDescriptor.command(magic));
                final RootAllocator allocator = new RootAllocator(Integer.MAX_VALUE)) {
            for (int ii = 0; ii < 2; ++ii) {
                final ArrowBuf data = allocator.buffer(msg.length);
                data.writeBytes(msg);
                erw.getWriter().putMetadata(data);
            }
            erw.getWriter().completed();

            final FlightRuntimeException exception = assertThrows(FlightRuntimeException.class, () -> {
                // the first snapshot's data may arrive before the error closes the stream
                while (erw.getReader().next()) {
                }
            });
            assertEquals(FlightStatusCode.INVALID_ARGUMENT, exception.status().code());
            assertTrue(exception.getMessage(), exception.getMessage().contains("only one BarrageSnapshotRequest"));
        }

        // the server still serves a snapshot on a new stream
        try (FlightClient.ExchangeReaderWriter erw = flightClient.doExchange(FlightDescriptor.command(magic));
                final RootAllocator allocator = new RootAllocator(Integer.MAX_VALUE)) {
            final ArrowBuf data = allocator.buffer(msg.length);
            data.writeBytes(msg);
            erw.getWriter().putMetadata(data);
            erw.getWriter().completed();

            int totalRowCount = 0;
            while (erw.getReader().next()) {
                totalRowCount += erw.getReader().getRoot().getRowCount();
            }
            assertEquals(table.size(), totalRowCount);
        }
    }

    @Test
    public void testDoExchangeProtocol() throws Exception {
        final String staticTableName = "flightInfoTest";
        final Table table = TableTools.emptyTable(10).update("I = i", "J = i + 0.01");

        // stuff table into the scope
        ExecutionContext.getContext().getQueryScope().putParam(staticTableName, table);

        // java-flight requires us to send a message, but cannot add app metadata, send a dummy message
        byte[] empty = new byte[] {};
        final FlightDescriptor fd = FlightDescriptor.command(empty);
        try (FlightClient.ExchangeReaderWriter erw = flightClient.doExchange(fd);
                final RootAllocator allocator = new RootAllocator(Integer.MAX_VALUE)) {

            byte[] msg = new byte[0];
            ArrowBuf data = allocator.buffer(msg.length);
            data.writeBytes(msg);

            erw.getWriter().putMetadata(data);
            erw.getWriter().completed();

            Exception exception = assertThrows(FlightRuntimeException.class, () -> {
                erw.getReader().next();
            });

            String expectedMessage = "failed to receive Barrage request metadata";
            String actualMessage = exception.getMessage();

            assertTrue(actualMessage.contains(expectedMessage));
        }

    }

    @Test
    public void testAuthTicketTransformer() throws Exception {
        // stuff table into the scope
        final String tableName = "flightAuthTicketTransformTest";
        final String resultTableName = tableName + "Result";
        final Table table = TableTools.emptyTable(10).update("I = i", "J = i + 0.01");
        final MutableInt numTransforms = new MutableInt();
        component.authorizationProvider().delegateTicketTransformation = new NoopTicketResolverAuthorization() {
            @Override
            public <T> T transform(T source) {
                numTransforms.increment();
                if (source instanceof Table) {
                    // noinspection unchecked
                    return (T) ((Table) source).dropColumns("J");
                }
                return source;
            }
        };

        ExecutionContext.getContext().getQueryScope().putParam(tableName, table);

        // export from query scope to our session; this transforms the table
        assertEquals(0, numTransforms.get());
        try (final TableHandle handle = clientSession.execute(TicketTable.fromQueryScopeField(tableName))) {
            // place the transformed table into the scope; wait on the future to ensure the server-side operation
            // completes
            clientSession.publish(resultTableName, handle).get();
        }
        assertEquals(1, numTransforms.get());

        // check that the table was transformed
        Object result = ExecutionContext.getContext().getQueryScope().readParamValue(resultTableName, null);
        assertTrue(result + "", result instanceof Table);
        assertEquals(1, ((Table) result).getColumnSources().size());
        assertEquals(2, table.getColumnSources().size());
    }

    @Test
    public void testSimpleServiceAuthWiring() throws Exception {
        // stuff table into the scope
        final String tableName = "testSimpleServiceAuthWiringTest";
        final String resultTableName = tableName + "Result";
        final Table table = TableTools.emptyTable(10).update("I = -i", "J = -i");
        ExecutionContext.getContext().getQueryScope().putParam(tableName, table);

        // export from query scope to our session; this transforms the table
        try (final TableHandle handle = clientSession.execute(TicketTable.fromQueryScopeField(tableName))) {
            // verify that we can sort the table prior to the restriction
            clientSession.publish(resultTableName, handle).get();
            // verify that we can publish as many times as we please
            clientSession.publish(resultTableName, handle).get();

            component.authorizationProvider().getConsoleServiceAuthWiring().delegate =
                    new ConsoleServiceAuthWiring.AllowAll() {
                        @Override
                        public void onMessageReceivedBindTableToVariable(AuthContext authContext,
                                BindTableToVariableRequest request) {
                            ServiceAuthWiring.operationNotAllowed(DISABLED_FOR_TEST);
                        }
                    };

            try {
                clientSession.publish(resultTableName, handle).get();
                fail("expected the publish to fail");
            } catch (final Exception e) {
                // expect the authorization error details to propagate
                assertTrue(e.getMessage().contains(DISABLED_FOR_TEST));
            }
        }
    }

    @Test
    public void testSimpleContextualAuthWiring() throws Exception {
        // stuff table into the scope
        final String tableName = "testSimpleContextualAuthWiringTest";
        final Table table = TableTools.emptyTable(10).update("I = -i", "J = -i");
        ExecutionContext.getContext().getQueryScope().putParam(tableName, table);

        // export from query scope to our session; this transforms the table
        try (final TableHandle handle = clientSession.execute(TicketTable.fromQueryScopeField(tableName))) {

            // verify that we can sort the table prior to the restriction
            // noinspection EmptyTryBlock
            try (final TableHandle ignored = handle.sort("I")) {
                // ignore
            }

            component.authorizationProvider().getTableServiceContextualAuthWiring().delegate =
                    new TableServiceContextualAuthWiring.AllowAll() {
                        @Override
                        public void checkPermissionSort(AuthContext authContext, SortTableRequest request,
                                List<Table> sourceTables) {
                            ServiceAuthWiring.operationNotAllowed(DISABLED_FOR_TEST);
                        }
                    };

            try (final TableHandle ignored = handle.sort("J")) {
                fail("expected the sort to fail");
            } catch (final Exception e) {
                // expect the authorization error details to propagate
                assertTrue(e.getMessage().contains(DISABLED_FOR_TEST));
            }
        }
    }

    private static FlightDescriptor arrowFlightDescriptorForName(String name) {
        return FlightDescriptor.path(ScopeTicketHelper.nameToPath(name));
    }

    @Test
    public void testExportTicketVisibility() {
        // we have decided that if an api client creates export tickets, that they probably gain no value from
        // seeing them via Flight's listFlights but we do want them to work with getFlightInfo (or anywhere else a
        // flight ticket can be resolved).
        final Flight.Ticket ticket = FlightExportTicketHelper.exportIdToFlightTicket(1);
        final Table table = TableTools.emptyTable(10).update("I = i");
        currentSession.newExport(ticket, "test").submit(() -> table);

        // test fetch info from export ticket
        final FlightInfo info = flightClient.getInfo(FlightDescriptor.path("export", "1"));
        assertInfoMatchesTable(info, table);

        // test list flights which runs through scoped tickets
        flightClient.listFlights(Criteria.ALL).forEach(fi -> {
            throw new IllegalStateException("should not be included in list flights");
        });
    }

    private void assertInfoMatchesTable(FlightInfo info, Table table) {
        if (table.isRefreshing()) {
            Assert.eq(info.getRecords(), "info.getRecords()", -1);
        } else {
            Assert.eq(info.getRecords(), "info.getRecords()", table.size(), "table.size()");
        }
        // we don't try to compute this for the user; verify we are sending UNKNOWN instead of 0
        Assert.eq(info.getBytes(), "info.getBytes()", -1L);

        assertSchemaMatchesTable(info.getSchema(), table);
    }

    private void assertSchemaMatchesTable(Schema schema, Table table) {
        Assert.eq(schema.getFields().size(), "schema.getFields().size()", table.numColumns(),
                "table.numColumns()");
        Assert.equals(BarrageUtil.convertArrowSchema(schema).tableDef,
                "BarrageUtil.convertArrowSchema(schema)",
                table.getDefinition(), "table.getDefinition()");
    }

    private static int nextTicket = 1;


    private void assertRoundTripDataEqual(Table deephavenTable) throws Exception {
        assertRoundTripDataEqual(true, null, deephavenTable, recordBatch -> {
        });
    }

    private void assertRoundTripDataEqual(
            boolean doGet,
            @Nullable BarrageSubscriptionOptions options,
            Table deephavenTable,
            Consumer<VectorSchemaRoot> recordBlockTester)
            throws Exception {
        // bind the table in the session
        Flight.Ticket dhTableTicket = FlightExportTicketHelper.exportIdToFlightTicket(nextTicket++);
        currentSession.newExport(dhTableTicket, "test").submit(() -> deephavenTable);

        // fetch with DoGet
        int flightDescriptorTicketValue;
        FlightClient.ClientStreamListener putStream;
        byte[] ticketBytes = dhTableTicket.getTicket().toByteArray();
        try (final FlightStream stream = doGet
                ? flightClient.getStream(new Ticket(ticketBytes))
                : null;
                final FlightClient.ExchangeReaderWriter xStream = doGet
                        ? null
                        : flightClient.doExchange(arrowFlightDescriptorForName("test"))) {
            if (!doGet) {
                final byte[] request = BarrageUtil.createSubscriptionRequestMetadataBytes(ticketBytes, options);
                ArrowBuf data = allocator.buffer(request.length);
                data.writeBytes(request);
                xStream.getWriter().putMetadata(data);
            }
            VectorSchemaRoot root = doGet ? stream.getRoot() : xStream.getReader().getRoot();

            // start the DoPut and send the schema
            flightDescriptorTicketValue = nextTicket++;
            FlightDescriptor descriptor = FlightDescriptor.path("export", flightDescriptorTicketValue + "");
            putStream = flightClient.startPut(descriptor, root, new AsyncPutListener());
            if (options != null) {
                final byte[] request = BarrageUtil.createSerializationOptionsMetadataBytes(ticketBytes, options);
                ArrowBuf data = allocator.buffer(request.length);
                data.writeBytes(request);
                putStream.putMetadata(data);
            }

            // send the body of the table
            while (doGet ? stream.next() : xStream.getReader().next()) {
                recordBlockTester.accept(root);
                putStream.putNext();
                if (!doGet) {
                    // assume one payload; because no easy way to know when we're done and one is the right answer
                    xStream.getWriter().completed();
                    xStream.getReader().cancel("all done", null);
                    break;
                }
            }
        }

        // tell the server we are finished sending data
        putStream.completed();

        // get the table that was uploaded, and confirm it matches what we originally sent
        CompletableFuture<Table> tableFuture = new CompletableFuture<>();
        SessionState.ExportObject<Table> tableExport = currentSession.getExport(flightDescriptorTicketValue);
        currentSession.nonExport()
                .onErrorHandler(exception -> tableFuture.cancel(true))
                .require(tableExport)
                .submit(() -> tableFuture.complete(tableExport.get()));

        // block until we're done, so we can get the table and see what is inside
        putStream.getResult();
        Table uploadedTable = tableFuture.get();

        // check that contents match
        assertEquals(deephavenTable.size(), uploadedTable.size());
        assertEquals(deephavenTable.getDefinition(), uploadedTable.getDefinition());
        assertEquals(0, (long) TableTools
                .diffPair(deephavenTable, uploadedTable, 0, EnumSet.noneOf(TableDiff.DiffItems.class)).getSecond());
    }

    @Test
    public void testColumnsAsListFeature() throws Exception {
        // bind the table in the session
        // this should be a refreshing table so we can validate that modifications are also wrapped
        final UpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph();
        final Table withMods;
        try (final SafeCloseable ignored = updateGraph.sharedLock().lockCloseable()) {
            final Table appendOnly = TableTools.timeTable("PT1s")
                    .update("I = ii % 3", "J = `str_` + i");
            withMods = appendOnly.lastBy("I");
            ExecutionContext.getContext().getQueryScope().putParam("test", withMods);
        }

        final BarrageSubscriptionOptions options = BarrageSubscriptionOptions.builder()
                .columnsAsList(true)
                .build();

        final TicketTable ticket = TicketTable.fromQueryScopeField("test");
        // fetch with DoExchange w/option enabled
        try (FlightClient.ExchangeReaderWriter stream = flightClient.doExchange(arrowFlightDescriptorForName("test"));
                final RootAllocator allocator = new RootAllocator(Integer.MAX_VALUE)) {

            // make a subscription request for test
            final byte[] request = BarrageUtil.createSubscriptionRequestMetadataBytes(ticket.ticket(), options);
            ArrowBuf data = allocator.buffer(request.length);
            data.writeBytes(request);
            stream.getWriter().putMetadata(data);

            // read messages until we see at least one modification batch:
            for (int ii = 0; ii < 5; ++ii) {
                Assert.eqTrue(stream.getReader().next(), "stream.getReader().next()");
                final VectorSchemaRoot root = stream.getReader().getRoot();
                Assert.eqTrue(root.getVector("I") instanceof ListVector, "column is wrapped in list");
                Assert.eqTrue(root.getVector("J") instanceof ListVector, "column is wrapped in list");
                Assert.eqTrue(root.getVector("Timestamp") instanceof ListVector, "column is wrapped in list");
            }
        }

        assertRoundTripDataEqual(false, options, withMods, recordBlock -> {
        });
    }

    @Test
    public void testLongColumnWithFactor() {
        testLongColumnWithFactor(org.apache.arrow.vector.types.TimeUnit.SECOND, 1_000_000_000L);
        testLongColumnWithFactor(org.apache.arrow.vector.types.TimeUnit.MILLISECOND, 1_000_000L);
        testLongColumnWithFactor(org.apache.arrow.vector.types.TimeUnit.MICROSECOND, 1_000L);
        testLongColumnWithFactor(org.apache.arrow.vector.types.TimeUnit.NANOSECOND, 1L);
    }

    private void testLongColumnWithFactor(org.apache.arrow.vector.types.TimeUnit timeUnit, long factor) {
        final int exportId = nextTicket++;
        final Field field = Field.nullable("Duration", new ArrowType.Duration(timeUnit));
        try (final RootAllocator allocator = new RootAllocator(Integer.MAX_VALUE);
                final DurationVector vector = new DurationVector(field, allocator);
                final VectorSchemaRoot root = new VectorSchemaRoot(List.of(field), List.of(vector))) {
            final FlightClient.ClientStreamListener stream = flightClient.startPut(
                    FlightDescriptor.path("export", Integer.toString(exportId)), root, new SyncPutListener());

            final int numRows = 12;
            vector.allocateNew(numRows);
            for (int ii = 0; ii < numRows; ++ii) {
                if (ii % 3 == 0) {
                    vector.setNull(ii);
                } else {
                    vector.set(ii, ii);
                }
            }

            root.setRowCount(numRows);
            stream.putNext();
            stream.completed();
            stream.getResult();

            final SessionState.ExportObject<Table> result = currentSession.getExport(exportId);
            Assert.eq(result.getState(), "result.getState()",
                    ExportNotification.State.EXPORTED, "ExportNotification.State.EXPORTED");
            Assert.eq(result.get().size(), "result.get().size()", numRows);
            final ColumnSource<Duration> duration = result.get().getColumnSource("Duration");

            for (int ii = 0; ii < numRows; ++ii) {
                if (ii % 3 == 0) {
                    Assert.eqNull(duration.get(ii), "duration.get(ii)");
                } else {
                    Assert.eq(duration.get(ii).toNanos(), "duration.get(ii).toNanos()", ii * factor, "ii * factor");
                }
            }
        }
    }

    @Test
    public void testInstantColumnWithFactor() {
        testInstantColumnWithFactor(
                org.apache.arrow.vector.types.TimeUnit.SECOND, 1_000_000_000L, TimeStampSecVector::new);
        testInstantColumnWithFactor(
                org.apache.arrow.vector.types.TimeUnit.MILLISECOND, 1_000_000L, TimeStampMilliVector::new);
        testInstantColumnWithFactor(
                org.apache.arrow.vector.types.TimeUnit.MICROSECOND, 1_000L, TimeStampMicroVector::new);
        testInstantColumnWithFactor(
                org.apache.arrow.vector.types.TimeUnit.NANOSECOND, 1L, TimeStampNanoVector::new);
    }

    private interface TimeVectorFactory {
        TimeStampVector create(Field field, BufferAllocator allocator);
    }

    private void testInstantColumnWithFactor(
            org.apache.arrow.vector.types.TimeUnit timeUnit, long factor, TimeVectorFactory factory) {
        final int exportId = nextTicket++;
        final Field field = Field.notNullable("Time", new ArrowType.Timestamp(timeUnit, null));
        try (final RootAllocator allocator = new RootAllocator(Integer.MAX_VALUE);
                final TimeStampVector vector = factory.create(field, allocator);
                final VectorSchemaRoot root = new VectorSchemaRoot(List.of(field), List.of(vector))) {
            final FlightClient.ClientStreamListener stream = flightClient.startPut(
                    FlightDescriptor.path("export", Integer.toString(exportId)), root, new SyncPutListener());

            final int numRows = 12;
            vector.allocateNew(numRows);
            for (int ii = 0; ii < numRows; ++ii) {
                vector.set(ii, ii % 3 == 0 ? QueryConstants.NULL_LONG : ii);
            }

            root.setRowCount(numRows);
            stream.putNext();
            stream.completed();
            stream.getResult();

            final SessionState.ExportObject<Table> result = currentSession.getExport(exportId);
            Assert.eq(result.getState(), "result.getState()",
                    ExportNotification.State.EXPORTED, "ExportNotification.State.EXPORTED");
            Assert.eq(result.get().size(), "result.get().size()", numRows);
            final ColumnSource<Instant> time = result.get().getColumnSource("Time");

            for (int ii = 0; ii < numRows; ++ii) {
                if (ii % 3 == 0) {
                    Assert.eqNull(time.get(ii), "time.get(ii)");
                } else {
                    final long value = time.get(ii).getEpochSecond() * 1_000_000_000 + time.get(ii).getNano();
                    Assert.eq(value, "value", ii * factor, "ii * factor");
                }
            }
        }
    }

    @Test
    public void testZonedDateTimeColumnWithFactor() {
        testZonedDateTimeColumnWithFactor(
                org.apache.arrow.vector.types.TimeUnit.SECOND, 1_000_000_000L, TimeStampSecVector::new);
        testZonedDateTimeColumnWithFactor(
                org.apache.arrow.vector.types.TimeUnit.MILLISECOND, 1_000_000L, TimeStampMilliVector::new);
        testZonedDateTimeColumnWithFactor(
                org.apache.arrow.vector.types.TimeUnit.MICROSECOND, 1_000L, TimeStampMicroVector::new);
        testZonedDateTimeColumnWithFactor(
                org.apache.arrow.vector.types.TimeUnit.NANOSECOND, 1L, TimeStampNanoVector::new);
    }

    private void testZonedDateTimeColumnWithFactor(
            org.apache.arrow.vector.types.TimeUnit timeUnit, long factor, TimeVectorFactory factory) {
        final int exportId = nextTicket++;
        final FieldType type = new FieldType(
                false, new ArrowType.Timestamp(timeUnit, null), null,
                Collections.singletonMap("deephaven:type", "java.time.ZonedDateTime"));
        final Field field = new Field("Time", type, null);
        try (final RootAllocator allocator = new RootAllocator(Integer.MAX_VALUE);
                final TimeStampVector vector = factory.create(field, allocator);
                final VectorSchemaRoot root = new VectorSchemaRoot(List.of(field), List.of(vector))) {
            final FlightClient.ClientStreamListener stream = flightClient.startPut(
                    FlightDescriptor.path("export", Integer.toString(exportId)), root, new SyncPutListener());

            final int numRows = 12;
            vector.allocateNew(numRows);
            for (int ii = 0; ii < numRows; ++ii) {
                vector.set(ii, ii % 3 == 0 ? QueryConstants.NULL_LONG : ii);
            }

            root.setRowCount(numRows);
            stream.putNext();
            stream.completed();
            stream.getResult();

            final SessionState.ExportObject<Table> result = currentSession.getExport(exportId);
            Assert.eq(result.getState(), "result.getState()",
                    ExportNotification.State.EXPORTED, "ExportNotification.State.EXPORTED");
            Assert.eq(result.get().size(), "result.get().size()", numRows);
            final ColumnSource<ZonedDateTime> time = result.get().getColumnSource("Time");

            for (int ii = 0; ii < numRows; ++ii) {
                if (ii % 3 == 0) {
                    Assert.eqNull(time.get(ii), "time.get(ii)");
                } else {
                    final long value = time.get(ii).toEpochSecond() * 1_000_000_000 + time.get(ii).getNano();
                    Assert.eq(value, "value", ii * factor, "ii * factor");
                }
            }
        }
    }

    private Schema createDoubleArraySchema() {
        final Field payload = new Field("", new FieldType(false, Types.MinorType.FLOAT8.getType(), null), null);

        final FieldType innerFieldType = new FieldType(true, Types.MinorType.LIST.getType(), null);
        final Field inner = new Field("", innerFieldType, Collections.singletonList(payload));

        final FieldType outerFieldType = new FieldType(true, Types.MinorType.LIST.getType(), null, Map.of(
                "deephaven:type", "double[][]"));
        final Field outer = new Field("data", outerFieldType, Collections.singletonList(inner));
        return new Schema(Collections.singletonList(outer));
    }

    @Test
    public void testNullNestedPrimitiveArray() {
        final int exportId = nextTicket++;

        try (final RootAllocator allocator = new RootAllocator(Integer.MAX_VALUE);
                final VectorSchemaRoot root = VectorSchemaRoot.create(createDoubleArraySchema(), allocator)) {

            final ListVector outerVector = (ListVector) root.getVector(0);
            final FlightClient.ClientStreamListener stream = flightClient.startPut(
                    FlightDescriptor.path("export", Integer.toString(exportId)), root, new SyncPutListener());

            final int numRows = 1;
            outerVector.allocateNew();

            final UnionListWriter listWriter = outerVector.getWriter();
            listWriter.writeNull();

            root.setRowCount(numRows);

            stream.putNext();
            stream.completed();
            stream.getResult();

            final SessionState.ExportObject<Table> result = currentSession.getExport(exportId);
            Assert.eq(result.getState(), "result.getState()",
                    ExportNotification.State.EXPORTED, "ExportNotification.State.EXPORTED");
            Assert.eq(result.get().size(), "result.get().size()", numRows);
            final ColumnSource<?> data = result.get().getColumnSource("data");

            Assert.eqNull(data.get(0), "data.get(0)");
        }
    }

    @Test
    public void testEmptyNestedPrimitiveArray() {
        final int exportId = nextTicket++;

        try (final RootAllocator allocator = new RootAllocator(Integer.MAX_VALUE);
                final VectorSchemaRoot root = VectorSchemaRoot.create(createDoubleArraySchema(), allocator)) {

            final ListVector outerVector = (ListVector) root.getVector(0);
            final FlightClient.ClientStreamListener stream = flightClient.startPut(
                    FlightDescriptor.path("export", Integer.toString(exportId)), root, new SyncPutListener());

            final int numRows = 1;
            outerVector.allocateNew();
            final UnionListWriter listWriter = outerVector.getWriter();

            listWriter.startList();
            listWriter.endList();

            root.setRowCount(numRows);

            stream.putNext();
            stream.completed();
            stream.getResult();

            final SessionState.ExportObject<Table> result = currentSession.getExport(exportId);
            Assert.eq(result.getState(), "result.getState()",
                    ExportNotification.State.EXPORTED, "ExportNotification.State.EXPORTED");
            Assert.eq(result.get().size(), "result.get().size()", numRows);
            final ColumnSource<?> data = result.get().getColumnSource("data");

            Assert.eqTrue(data.get(0) instanceof double[][], "data.get(0) instanceof double[][]");
            final double[][] arr = (double[][]) data.get(0);
            Assert.eq(arr.length, "arr.length", 0);
        }
    }

    @Test
    public void testInterestingNestedPrimitiveArray() {
        final int exportId = nextTicket++;

        try (final RootAllocator allocator = new RootAllocator(Integer.MAX_VALUE);
                final VectorSchemaRoot root = VectorSchemaRoot.create(createDoubleArraySchema(), allocator)) {

            final ListVector outerVector = (ListVector) root.getVector(0);
            final FlightClient.ClientStreamListener stream = flightClient.startPut(
                    FlightDescriptor.path("export", Integer.toString(exportId)), root, new SyncPutListener());

            final int numRows = 1;
            outerVector.allocateNew();
            final UnionListWriter listWriter = outerVector.getWriter();

            // We want to recreate this structure:
            // new double[][] { null, new double[] {}, new double[] { 42.42f, 43.43f } }

            listWriter.startList();
            final BaseWriter.ListWriter innerListWriter = listWriter.list();

            // null inner list
            innerListWriter.writeNull();

            // empty inner list
            innerListWriter.startList();
            innerListWriter.endList();

            // inner list with two values
            innerListWriter.startList();
            innerListWriter.float8().writeFloat8(42.42);
            innerListWriter.float8().writeFloat8(43.43);
            innerListWriter.endList();

            listWriter.endList();
            root.setRowCount(numRows);

            stream.putNext();
            stream.completed();
            stream.getResult();

            final SessionState.ExportObject<Table> result = currentSession.getExport(exportId);
            Assert.eq(result.getState(), "result.getState()",
                    ExportNotification.State.EXPORTED, "ExportNotification.State.EXPORTED");
            Assert.eq(result.get().size(), "result.get().size()", numRows);
            final ColumnSource<?> data = result.get().getColumnSource("data");

            Assert.eqTrue(data.get(0) instanceof double[][], "data.get(0) instanceof double[][]");
            final double[][] arr = (double[][]) data.get(0);

            final int numInnerItems = 3;
            Assert.eq(arr.length, "arr.length", numInnerItems);

            for (int ii = 0; ii < numInnerItems; ++ii) {
                if (ii == 0) {
                    Assert.eqNull(arr[0], "arr[0]");
                } else {
                    Assert.neqNull(arr[ii], "arr[ii]");
                }
            }

            Assert.eq(arr[1].length, "arr[1].length", 0);

            Assert.eq(arr[2].length, "arr[2].length", 2);
            Assert.eq(arr[2][0], "arr[2][0]", 42.42);
            Assert.eq(arr[2][1], "arr[2][1]", 43.43);
        }
    }

    // region gRPC message compression

    private static final Metadata.Key<String> GRPC_ENCODING =
            Metadata.Key.of("grpc-encoding", Metadata.ASCII_STRING_MARSHALLER);

    /**
     * Records the {@code grpc-encoding} of every DoGet and DoExchange response, in call order.
     */
    private static final class ResponseEncodingRecorder implements ClientInterceptor {
        private final List<String> encodings = Collections.synchronizedList(new ArrayList<>());

        @Override
        public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
                final MethodDescriptor<ReqT, RespT> method,
                final CallOptions callOptions,
                final Channel next) {
            final String methodName = method.getBareMethodName();
            if (!"DoGet".equals(methodName) && !"DoExchange".equals(methodName)) {
                return next.newCall(method, callOptions);
            }
            return new ForwardingClientCall.SimpleForwardingClientCall<>(next.newCall(method, callOptions)) {
                @Override
                public void start(final Listener<RespT> responseListener, final Metadata headers) {
                    super.start(
                            new ForwardingClientCallListener.SimpleForwardingClientCallListener<>(responseListener) {
                                @Override
                                public void onHeaders(final Metadata responseHeaders) {
                                    final String encoding = responseHeaders.get(GRPC_ENCODING);
                                    encodings.add(methodName + "=" + (encoding == null ? "identity" : encoding));
                                    super.onHeaders(responseHeaders);
                                }
                            }, headers);
                }
            };
        }
    }

    /**
     * Fetches {@code table} with a DoGet, a Barrage snapshot and a Barrage subscription from a Java client that
     * advertises {@code acceptCompression}, checks the data, and returns the response encodings in that order.
     */
    private List<String> fetchWithCompression(final Table table, final Set<String> acceptCompression)
            throws Exception {
        return fetchWithCompression(table, UnaryOperator.identity(), table, acceptCompression);
    }

    /**
     * Like {@link #fetchWithCompression(Table, Set)}, but has the client apply {@code clientOps} to {@code table}
     * through the table service before fetching the result, which must equal {@code expected}.
     */
    private List<String> fetchWithCompression(final Table table, final UnaryOperator<TableSpec> clientOps,
            final Table expected, final Set<String> acceptCompression) throws Exception {
        final String tableName = "compressionTestTable";
        ExecutionContext.getContext().getQueryScope().putParam(tableName, table);

        // closing the client session closes the server session it authenticated as, so use a fresh one per fetch
        final SessionState fetchSession = sessionService.newSession(new AuthContext.SuperUser());
        final ResponseEncodingRecorder recorder = new ResponseEncodingRecorder();
        final ClientConfig config = ClientConfig.builder()
                .target(io.deephaven.uri.DeephavenTarget.of(java.net.URI.create("dh+plain://localhost:" + localPort)))
                .acceptCompression(acceptCompression)
                .build();
        final ManagedChannel channel = ChannelHelper.channelBuilder(config)
                .intercept(recorder)
                .intercept(new TestAuthClientInterceptor(fetchSession.getExpiration().token.toString()))
                .build();
        try (final SessionImpl session = SessionImpl.create(
                SessionImplConfig.from(SessionConfig.builder().build(), channel, clientScheduler));
                final RootAllocator sessionAllocator = new RootAllocator();
                final BarrageSession barrageSession = BarrageSession.of(session, sessionAllocator, channel);
                final TableHandle handle =
                        session.execute(clientOps.apply(TicketTable.fromQueryScopeField(tableName)))) {

            long doGetRows = 0;
            try (final FlightStream stream = barrageSession.stream(handle)) {
                while (stream.next()) {
                    doGetRows += stream.getRoot().getRowCount();
                }
            }
            assertEquals(expected.size(), doGetRows);

            final Table snapshot = barrageSession.snapshot(handle,
                    io.deephaven.extensions.barrage.BarrageSnapshotOptions.builder().build()).entireTable().get();
            io.deephaven.engine.testutil.TstUtils.assertTableEquals(expected, snapshot);

            final Table subscribed = barrageSession.subscribe(handle,
                    io.deephaven.extensions.barrage.BarrageSubscriptionOptions.builder().build()).entireTable().get();
            io.deephaven.engine.testutil.TstUtils.assertTableEquals(expected, subscribed);
        } finally {
            channel.shutdownNow();
            channel.awaitTermination(10, TimeUnit.SECONDS);
        }
        return new ArrayList<>(recorder.encodings);
    }

    private static final int COMPRESSION_TEST_ROWS = 50_000;
    /**
     * The rows {@link #putWithRequestCompression} uploads, in one DoPut message, which the test server accepts only up
     * to 1 MiB after decompression.
     */
    private static final int COMPRESSION_UPLOAD_ROWS = 20_000;

    private static Table compressionTestTable(final String allowedCompression) {
        return compressionTestTable(COMPRESSION_TEST_ROWS, allowedCompression);
    }

    private static Table compressionTestTable(final int rows, final String allowedCompression) {
        final Table table = TableTools.emptyTable(rows).update("I = i", "S = `sym` + (i % 32)", "D = i * 0.5");
        return allowedCompression == null
                ? table
                : table.withAttributes(Map.of(Table.TRANSPORT_COMPRESSION_ATTRIBUTE, allowedCompression));
    }

    /**
     * @param candidates the types the table allows that the client accepts, in the table's order
     * @return the response encodings of a DoGet, a snapshot and a subscription
     */
    private List<String> expectedEncodings(final String... candidates) {
        final String encoding = sentEncoding(candidates);
        return List.of("DoGet=" + encoding, "DoExchange=" + encoding, "DoExchange=" + encoding);
    }

    @Test
    public void testCompressionUsesFirstAllowedTypeTheClientAccepts() throws Exception {
        final Table table = compressionTestTable("zstd,snappy,gzip");
        assertEquals(expectedEncodings("zstd", "snappy", "gzip"),
                fetchWithCompression(table, Set.of("gzip", "zstd", "snappy")));
        assertEquals(expectedEncodings("snappy", "gzip"), fetchWithCompression(table, Set.of("gzip", "snappy")));
        assertEquals(expectedEncodings("gzip"), fetchWithCompression(table, Set.of("gzip")));
    }

    @Test
    public void testEverySupportedTypeCompressesResponses() throws Exception {
        // every type, Deephaven's own included, comes from a CompressionCodecProvider on the classpath
        assertFalse("no compression types to test", CompressionCodecs.SUPPORTED.isEmpty());
        for (final String compression : CompressionCodecs.SUPPORTED) {
            assertEquals(compression, expectedEncodings(compression),
                    fetchWithCompression(compressionTestTable(compression), Set.of(compression)));
        }
    }

    @Test
    public void testCompressionFallsBackToIdentity() throws Exception {
        // the client accepts nothing the table allows
        assertEquals(expectedEncodings(),
                fetchWithCompression(compressionTestTable("zstd"), Set.of("gzip", "snappy")));
        // the client accepts nothing at all
        assertEquals(expectedEncodings(),
                fetchWithCompression(compressionTestTable("zstd,gzip"), Set.of()));
        // the table does not allow compression
        assertEquals(expectedEncodings(),
                fetchWithCompression(compressionTestTable(null), Set.of("gzip", "zstd", "snappy")));
    }

    @Test
    public void testMalformedCompressionAttributeIsIgnored() throws Exception {
        assertEquals(expectedEncodings(),
                fetchWithCompression(compressionTestTable("zstd,not-a-codec"), Set.of("gzip", "zstd", "snappy")));
    }

    @Test
    public void testCompressionFollowsClientFiltersAndSorts() throws Exception {
        final Table table = compressionTestTable("zstd");
        // a client that filters and sorts before subscribing keeps the table's compression
        assertEquals(expectedEncodings("zstd"), fetchWithCompression(table,
                spec -> spec.where("I >= 25000").sort("S"), table.where("I >= 25000").sort("S"),
                Set.of("gzip", "zstd")));
        // a formula column computes new values, which the table's owner did not allow compressing
        assertEquals(expectedEncodings(), fetchWithCompression(table,
                spec -> spec.view("I", "J = I * 2"), table.view("I", "J = I * 2"), Set.of("gzip", "zstd")));
    }

    /**
     * Records the {@code grpc-encoding} each DoPut request was sent with, and its uncompressed and on-the-wire sizes.
     */
    private static final class RequestCompressionRecorder implements ClientInterceptor {
        private final List<String> sentEncodings = Collections.synchronizedList(new ArrayList<>());
        private final AtomicLong uncompressedBytes = new AtomicLong();
        private final AtomicLong wireBytes = new AtomicLong();

        @Override
        public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
                final MethodDescriptor<ReqT, RespT> method,
                final CallOptions callOptions,
                final Channel next) {
            if (!"DoPut".equals(method.getBareMethodName())) {
                return next.newCall(method, callOptions);
            }
            // the tracer sees the request headers after gRPC adds grpc-encoding, and the size of every message sent
            final ClientStreamTracer.Factory tracerFactory = new ClientStreamTracer.Factory() {
                @Override
                public ClientStreamTracer newClientStreamTracer(
                        final ClientStreamTracer.StreamInfo info,
                        final Metadata headers) {
                    sentEncodings.add(headers.get(GRPC_ENCODING));
                    return new ClientStreamTracer() {
                        @Override
                        public void outboundUncompressedSize(final long bytes) {
                            uncompressedBytes.addAndGet(bytes);
                        }

                        @Override
                        public void outboundWireSize(final long bytes) {
                            wireBytes.addAndGet(bytes);
                        }
                    };
                }
            };
            return next.newCall(method, callOptions.withStreamTracerFactory(tracerFactory));
        }
    }

    /**
     * The first {@code numRows} rows of {@link #compressionTestTable(int, String)}, built on the client.
     */
    private static NewTable compressionTestNewTable(final int numRows) {
        final ColumnHeaders3<Integer, String, Double>.Rows rows = ColumnHeader.ofInt("I")
                .header(ColumnHeader.ofString("S"))
                .header(ColumnHeader.ofDouble("D"))
                .start(numRows);
        for (int ii = 0; ii < numRows; ++ii) {
            rows.row(ii, "sym" + (ii % 32), ii * 0.5);
        }
        return rows.newTable();
    }

    /**
     * Uploads {@value #COMPRESSION_UPLOAD_ROWS} rows, built on the client by {@link #compressionTestNewTable(int)},
     * with a DoPut from a client whose {@link ClientConfig#requestCompression()} is {@code compression}, and checks
     * that the request messages were sent compressed and that the table the server rebuilt equals {@code expected}.
     */
    private void putWithRequestCompression(final Table expected, final String compression) throws Exception {
        final RequestCompressionRecorder recorder = new RequestCompressionRecorder();
        final ClientConfig config = ClientConfig.builder()
                .target(io.deephaven.uri.DeephavenTarget.of(java.net.URI.create("dh+plain://localhost:" + localPort)))
                .requestCompression(compression)
                .build();
        final ManagedChannel channel = ChannelHelper.channelBuilder(config)
                .intercept(recorder)
                .intercept(new TestAuthClientInterceptor(currentSession.getExpiration().token.toString()))
                .build();
        final int uploadTicket = nextTicket++;
        try (final FlightClient putClient = FlightGrpcUtils.createFlightClientWithSharedChannel(allocator, channel)) {
            // the Java client's own upload, as FlightSession.put sends it
            FlightClientHelper.put(putClient, FlightDescriptor.path("export", Integer.toString(uploadTicket)),
                    compressionTestNewTable(COMPRESSION_UPLOAD_ROWS), allocator);
        } finally {
            channel.shutdownNow();
            channel.awaitTermination(10, TimeUnit.SECONDS);
        }

        assertEquals(List.of(compression), recorder.sentEncodings);
        assertTrue(compression + " sent " + recorder.wireBytes + " bytes for " + recorder.uncompressedBytes,
                recorder.wireBytes.get() < recorder.uncompressedBytes.get());

        final CompletableFuture<Table> uploaded = new CompletableFuture<>();
        final SessionState.ExportObject<Table> export = currentSession.getExport(uploadTicket);
        currentSession.nonExport()
                .onErrorHandler(error -> uploaded.completeExceptionally(error))
                .require(export)
                .submit(() -> uploaded.complete(export.get()));
        io.deephaven.engine.testutil.TstUtils.assertTableEquals(expected, uploaded.get(30, TimeUnit.SECONDS));
    }

    @Test
    public void testServerAcceptsCompressedRequests() throws Exception {
        assertFalse("no compression types to test", CompressionCodecs.SUPPORTED.isEmpty());
        final Table table = compressionTestTable(COMPRESSION_UPLOAD_ROWS, null);
        for (final String compression : CompressionCodecs.SUPPORTED) {
            if (serverCompressionTypes().contains(compression)) {
                putWithRequestCompression(table, compression);
            } else {
                // gRPC fails the call before Deephaven sees it: the server has no decompressor for this type
                final FlightRuntimeException e = assertThrows(FlightRuntimeException.class,
                        () -> putWithRequestCompression(table, compression));
                assertEquals(compression, FlightStatusCode.UNIMPLEMENTED, e.status().code());
            }
        }
    }

    /**
     * Resolves a {@code dh+plain} URI for {@code table} with a {@link BarrageTableResolver}, the path one server takes
     * to fetch a remote table from another, checks the data, and returns the response encodings in call order.
     */
    private List<String> resolveRemoteTable(final Table table) throws Exception {
        final String tableName = "remoteCompressionTestTable";
        ExecutionContext.getContext().getQueryScope().putParam(tableName, table);

        final ResponseEncodingRecorder recorder = new ResponseEncodingRecorder();
        // the resolver's sessions do not close their channels, so keep them to shut down
        final List<ManagedChannel> channels = Collections.synchronizedList(new ArrayList<>());
        final ClientChannelFactory channelFactory = config -> {
            final ManagedChannel channel = ChannelHelper.channelBuilder(config).intercept(recorder).build();
            channels.add(channel);
            return channel;
        };
        final BarrageTableResolver resolver =
                new BarrageTableResolver(new SessionFactoryCreator(clientScheduler, allocator, channelFactory));
        try {
            final Table resolved = resolver.resolve(
                    java.net.URI.create("dh+plain://localhost:" + localPort + "/scope/" + tableName));
            io.deephaven.engine.testutil.TstUtils.assertTableEquals(table, resolved);
        } finally {
            closeSessions(resolver);
            for (final ManagedChannel channel : channels) {
                channel.shutdownNow();
                channel.awaitTermination(10, TimeUnit.SECONDS);
            }
        }
        return new ArrayList<>(recorder.encodings);
    }

    /**
     * Closes the sessions {@code resolver} opened. It caches them with no way to close them (deephaven-core#1482), so
     * this reads its private map.
     */
    private static void closeSessions(final BarrageTableResolver resolver) throws Exception {
        final java.lang.reflect.Field sessionsField = BarrageTableResolver.class.getDeclaredField("sessions");
        sessionsField.setAccessible(true);
        for (final Object session : ((Map<?, ?>) sessionsField.get(resolver)).values()) {
            ((BarrageSession) session).close();
        }
    }

    @Test
    public void testCompressionDisabledInConfiguration() {
        // the testCompressionDisabled task disables gzip and zstd in the server's configuration file; in that run,
        // testEverySupportedTypeCompressesResponses and testServerAcceptsCompressedRequests check that the server
        // neither sends nor accepts them
        Assume.assumeFalse("no compression type is disabled in this run",
                TransportCompression.DISABLED_TYPES.isEmpty());
        assertEquals(List.of("gzip", "zstd"), TransportCompression.DISABLED_TYPES);
    }

    @Test
    public void testRemoteTablesUseTheJavaClientDefaultCompression() throws Exception {
        // without -DBarrageTableResolver.acceptCompression, the resolver's sessions list every compression type
        assertEquals(List.of("DoExchange=" + sentEncoding("zstd", "gzip")),
                resolveRemoteTable(compressionTestTable("zstd,gzip")));
    }

    // endregion gRPC message compression
}
