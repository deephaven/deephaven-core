//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.server.jetty;

import com.google.protobuf.ByteString;
import io.deephaven.auth.AuthContext;
import io.deephaven.chunk.util.pools.ChunkPoolReleaseTracking;
import io.deephaven.engine.context.TestExecutionContext;
import io.deephaven.extensions.barrage.util.ArrowToTableConverter;
import io.deephaven.server.arrow.ArrowFlightUtil;
import io.deephaven.proto.backplane.grpc.ExportNotification;
import io.deephaven.proto.flight.util.FlightExportTicketHelper;
import io.deephaven.server.auth.AllowAllAuthorizationProvider;
import io.deephaven.server.session.ExportTicketResolver;
import io.deephaven.server.session.NoopTicketResolverAuthorization;
import io.deephaven.server.session.SessionService;
import io.deephaven.server.session.SessionState;
import io.deephaven.server.session.TicketResolver;
import io.deephaven.server.session.TicketRouter;
import io.deephaven.server.util.TestControlledScheduler;
import io.deephaven.time.DateTimeUtils;
import io.deephaven.util.SafeCloseable;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ServerCallStreamObserver;
import org.apache.arrow.flight.impl.Flight;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.VectorUnloader;
import org.apache.arrow.vector.ipc.WriteChannel;
import org.apache.arrow.vector.ipc.message.ArrowDictionaryBatch;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Set;
import java.util.UUID;
import java.util.function.BiConsumer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.fail;

/**
 * Verifies that {@link ArrowFlightUtil.DoPutObserver} returns the dictionary value chunks it decodes to the chunk pools
 * however the DoPut stream ends, and that an abandoned {@link ArrowToTableConverter} can release them too. Also
 * verifies that a DoPut stream decodes no upload data until its flight descriptor has been published, since publishing
 * the descriptor is the stream's authorization check.
 */
public class DoPutDictionaryReleaseTest {

    private static final AuthContext AUTH_CONTEXT = new AuthContext.SuperUser();
    private static final int EXPORT_ID = 1;
    private static final Flight.FlightDescriptor DESCRIPTOR = FlightExportTicketHelper.exportIdToDescriptor(EXPORT_ID);
    private static final Field DICTIONARY_FIELD = new Field("Sym",
            new FieldType(true, ArrowType.Utf8.INSTANCE,
                    new DictionaryEncoding(0L, false, new ArrowType.Int(32, true))),
            Collections.emptyList());

    private SafeCloseable executionContext;
    private TestControlledScheduler scheduler;
    private SessionState session;
    private TicketRouter ticketRouter;
    private BufferAllocator allocator;

    @Before
    public void setUp() {
        executionContext = TestExecutionContext.createForUnitTests().open();
        scheduler = new TestControlledScheduler();
        session = new SessionState(scheduler, new SessionService.ObfuscatingErrorTransformer(),
                TestExecutionContext::createForUnitTests, AUTH_CONTEXT) {
            {
                initializeExpiration(new SessionService.TokenExpiration(UUID.randomUUID(),
                        DateTimeUtils.epochMillis(DateTimeUtils.epochNanosToInstant(Long.MAX_VALUE)), this));
            }
        };
        allocator = new RootAllocator();
        ticketRouter = newTicketRouter(new NoopTicketResolverAuthorization());
    }

    private static TicketRouter newTicketRouter(final TicketResolver.Authorization authorization) {
        final AllowAllAuthorizationProvider authProvider = new AllowAllAuthorizationProvider() {
            @Override
            public TicketResolver.Authorization getTicketResolverAuthorization() {
                return authorization;
            }
        };
        return new TicketRouter(authProvider, Set.of(new ExportTicketResolver(authProvider)));
    }

    @After
    public void tearDown() {
        allocator.close();
        allocator = null;
        ticketRouter = null;
        session = null;
        scheduler = null;
        executionContext.close();
        executionContext = null;
    }

    @Test
    public void testOnCompletedReleasesDictionaries() throws IOException {
        runDoPutWithDictionary((doPut, observer) -> {
            doPut.onCompleted();
            scheduler.runUntilQueueEmpty();
            assertNull("the completed stream should not fail", observer.error);
            assertEquals(ExportNotification.State.EXPORTED, session.getExport(EXPORT_ID).getState());
        });
    }

    @Test
    public void testOnErrorReleasesDictionaries() throws IOException {
        runDoPutWithDictionary((doPut, observer) -> doPut.onError(new RuntimeException("client failed")));
    }

    @Test
    public void testOnCancelReleasesDictionaries() throws IOException {
        runDoPutWithDictionary((doPut, observer) -> {
            assertNotNull("DoPutObserver must register a cancel handler", observer.onCancelHandler);
            observer.onCancelHandler.run();
        });
    }

    @Test
    public void testSessionExpirationReleasesDictionaries() throws IOException {
        final InputStream lateDictionaryMessage = flightData(dictionaryBatchMessage("date"));
        runDoPutWithDictionary((doPut, observer) -> {
            // expiration closes the call, after which gRPC calls none of the observer's terminal methods
            session.onExpired();
            assertNull("the expired stream should release its result table", resultTableOf(doPut));
            // a message already on its way must not decode dictionaries that nothing would release
            doPut.onNext(lateDictionaryMessage);
        });
    }

    @Test
    public void testFailedMessageReleasesDictionaries() throws IOException {
        final InputStream unknownDictionaryMessage = flightData(dictionaryBatchMessage(99L, "date"));
        runDoPutWithDictionary((doPut, observer) -> {
            assertNotNull("the dictionary batch should have created the result table", resultTableOf(doPut));
            // gRPC closes the call when onNext throws, and calls none of the observer's terminal methods afterwards
            try {
                doPut.onNext(unknownDictionaryMessage);
                fail("Expected a dictionary batch for an id the schema does not have to be rejected");
            } catch (final RuntimeException expected) {
            }
            assertNull("the failed stream should release its result table", resultTableOf(doPut));
        });
    }

    @Test
    public void testSchemaWithoutDescriptorIsRejected() throws IOException {
        final CapturingServerCallObserver observer = new CapturingServerCallObserver();
        final ArrowFlightUtil.DoPutObserver doPut = newDoPut(ticketRouter, observer);
        try {
            doPut.onNext(flightData(schemaMessage()));
            fail("Expected a schema without a flight descriptor to be rejected");
        } catch (final StatusRuntimeException expected) {
            assertEquals(Status.Code.INVALID_ARGUMENT, expected.getStatus().getCode());
        }
        assertNull("no schema may be decoded before the descriptor is published", schemaOf(doPut));
        assertNull("no export may be published", session.getExportIfExists(EXPORT_ID));
        assertFalse("the failed stream should unregister from the session", session.removeOnCloseCallback(doPut));

        // the failed stream ignores later messages, including one that carries a descriptor
        doPut.onNext(flightData(schemaMessage(), DESCRIPTOR));
        assertNull("the abandoned stream should not decode a later schema", schemaOf(doPut));
        assertNull("the abandoned stream should not publish a later descriptor",
                session.getExportIfExists(EXPORT_ID));
    }

    @Test
    public void testDeniedPublishRejectsBeforeDecodingSchema() throws IOException {
        final TicketRouter denyingRouter = newTicketRouter(new NoopTicketResolverAuthorization() {
            @Override
            public void authorizePublishRequest(final TicketResolver ticketResolver,
                    final Flight.FlightDescriptor descriptor) {
                throw Status.PERMISSION_DENIED.withDescription("publish denied").asRuntimeException();
            }
        });
        final CapturingServerCallObserver observer = new CapturingServerCallObserver();
        final ArrowFlightUtil.DoPutObserver doPut = newDoPut(denyingRouter, observer);
        try {
            // the descriptor arrives with the schema, as Arrow Flight clients send it
            doPut.onNext(flightData(schemaMessage(), DESCRIPTOR));
            fail("Expected the denied publish to fail the stream");
        } catch (final StatusRuntimeException expected) {
            assertEquals(Status.Code.PERMISSION_DENIED, expected.getStatus().getCode());
        }
        assertNull("no schema may be decoded when the publish is denied", schemaOf(doPut));
        assertNull("no export may be published", session.getExportIfExists(EXPORT_ID));
    }

    @Test
    public void testOnCompletedWithoutSchemaFailsExport() {
        final CapturingServerCallObserver observer = new CapturingServerCallObserver();
        final ArrowFlightUtil.DoPutObserver doPut = newDoPut(ticketRouter, observer);
        doPut.onNext(Flight.FlightData.newBuilder().setFlightDescriptor(DESCRIPTOR).build().toByteString().newInput());
        try {
            doPut.onCompleted();
            fail("Expected onCompleted to reject a DoPut without a schema");
        } catch (final StatusRuntimeException expected) {
            assertEquals(Status.Code.INVALID_ARGUMENT, expected.getStatus().getCode());
        }
        scheduler.runUntilQueueEmpty();
        assertEquals("the export should fail with the onCompleted error", ExportNotification.State.FAILED,
                session.getExport(EXPORT_ID).getState());
        assertNotNull("the export failure should reach the call", observer.error);
        assertEquals(Status.Code.INVALID_ARGUMENT, Status.fromThrowable(observer.error).getCode());
        assertFalse("the failed stream should unregister from the session", session.removeOnCloseCallback(doPut));
    }

    private ArrowFlightUtil.DoPutObserver newDoPut(final TicketRouter router,
            final CapturingServerCallObserver observer) {
        return new ArrowFlightUtil.DoPutObserver(session, router, new SessionService.ObfuscatingErrorTransformer(),
                observer);
    }

    /** The converter's partial result table; it offers no other way to see that a failed stream released it. */
    private static Object resultTableOf(final ArrowToTableConverter converter) {
        return readField(ArrowToTableConverter.class, converter, "resultTable");
    }

    /** The DoPut stream's decoded schema; it offers no other way to see that a schema was decoded. */
    private static Object schemaOf(final ArrowFlightUtil.DoPutObserver doPut) {
        return readField(ArrowFlightUtil.DoPutObserver.class, doPut, "schema");
    }

    private static Object readField(final Class<?> declaringClass, final Object instance, final String name) {
        try {
            final java.lang.reflect.Field field = declaringClass.getDeclaredField(name);
            field.setAccessible(true);
            return field.get(instance);
        } catch (final ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    @Test
    public void testAbandonedConversionReleasesDictionaries() throws IOException {
        final byte[] schemaMessage = schemaMessage();
        final byte[] dictionaryMessage = dictionaryBatchMessage("apple", "banana", "cherry");

        ChunkPoolReleaseTracking.enableStrict();
        try {
            final ArrowToTableConverter converter = new ArrowToTableConverter();
            converter.setSchema(ByteBuffer.wrap(schemaMessage));
            converter.addRecordBatch(ByteBuffer.wrap(dictionaryMessage));
            // the caller gives up without calling onCompleted()
            converter.releaseDictionaries();
        } finally {
            ChunkPoolReleaseTracking.checkAndDisable();
        }
    }

    /**
     * Sends a schema with a dictionary-encoded column and a DictionaryBatch for it, ends the stream with
     * {@code endStream}, then checks that every pooled chunk taken meanwhile was given back.
     */
    private void runDoPutWithDictionary(
            final BiConsumer<ArrowFlightUtil.DoPutObserver, CapturingServerCallObserver> endStream)
            throws IOException {
        final InputStream schemaMessage = flightData(schemaMessage(), DESCRIPTOR);
        final InputStream dictionaryMessage = flightData(dictionaryBatchMessage("apple", "banana", "cherry"));

        ChunkPoolReleaseTracking.enableStrict();
        try {
            final CapturingServerCallObserver observer = new CapturingServerCallObserver();
            final ArrowFlightUtil.DoPutObserver doPut = newDoPut(ticketRouter, observer);
            doPut.onNext(schemaMessage);
            doPut.onNext(dictionaryMessage);
            endStream.accept(doPut, observer);
        } finally {
            ChunkPoolReleaseTracking.checkAndDisable();
        }
    }

    private static byte[] schemaMessage() throws IOException {
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        MessageSerializer.serialize(new WriteChannel(Channels.newChannel(out)),
                new Schema(Collections.singletonList(DICTIONARY_FIELD)));
        return out.toByteArray();
    }

    private byte[] dictionaryBatchMessage(final String... values) throws IOException {
        return dictionaryBatchMessage(0L, values);
    }

    private byte[] dictionaryBatchMessage(final long dictId, final String... values) throws IOException {
        try (final VarCharVector valuesVector = new VarCharVector("values", allocator)) {
            valuesVector.allocateNew();
            for (int ii = 0; ii < values.length; ++ii) {
                valuesVector.setSafe(ii, values[ii].getBytes(StandardCharsets.UTF_8));
            }
            valuesVector.setValueCount(values.length);
            try (final VectorSchemaRoot root = VectorSchemaRoot.of(valuesVector);
                    final ArrowDictionaryBatch dictionaryBatch =
                            new ArrowDictionaryBatch(dictId, new VectorUnloader(root).getRecordBatch(), false)) {
                final ByteArrayOutputStream out = new ByteArrayOutputStream();
                MessageSerializer.serialize(new WriteChannel(Channels.newChannel(out)), dictionaryBatch);
                return out.toByteArray();
            }
        }
    }

    /** Wraps an encapsulated Arrow IPC message in the FlightData a DoPut client would send. */
    private static InputStream flightData(final byte[] ipcMessage) {
        return flightData(ipcMessage, null);
    }

    /**
     * Wraps an encapsulated Arrow IPC message in the FlightData a DoPut client would send, with {@code descriptor} if
     * it is not null.
     */
    private static InputStream flightData(final byte[] ipcMessage, final Flight.FlightDescriptor descriptor) {
        // An encapsulated message is a continuation marker, the metadata length, the metadata, then the body.
        final ByteBuffer bb = ByteBuffer.wrap(ipcMessage).order(ByteOrder.LITTLE_ENDIAN);
        assertEquals("continuation marker", -1, bb.getInt(0));
        final int metadataLength = bb.getInt(4);
        final int bodyOffset = 8 + metadataLength;
        final Flight.FlightData.Builder builder = Flight.FlightData.newBuilder()
                .setDataHeader(ByteString.copyFrom(ipcMessage, 8, metadataLength))
                .setDataBody(ByteString.copyFrom(ipcMessage, bodyOffset, ipcMessage.length - bodyOffset));
        if (descriptor != null) {
            builder.setFlightDescriptor(descriptor);
        }
        return builder.build().toByteString().newInput();
    }

    private static final class CapturingServerCallObserver extends ServerCallStreamObserver<Flight.PutResult> {
        Runnable onCancelHandler;
        Throwable error;

        @Override
        public void onNext(final Flight.PutResult value) {}

        @Override
        public void onError(final Throwable t) {
            error = t;
        }

        @Override
        public void onCompleted() {}

        @Override
        public boolean isCancelled() {
            return false;
        }

        @Override
        public void setOnCancelHandler(final Runnable onCancelHandler) {
            this.onCancelHandler = onCancelHandler;
        }

        @Override
        public void setCompression(final String compression) {}

        @Override
        public boolean isReady() {
            return true;
        }

        @Override
        public void setOnReadyHandler(final Runnable onReadyHandler) {}

        @Override
        public void disableAutoInboundFlowControl() {}

        @Override
        public void request(final int count) {}

        @Override
        public void setMessageCompression(final boolean enable) {}
    }
}
