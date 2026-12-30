//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.server.arrow;

import com.google.rpc.Code;
import dagger.assisted.Assisted;
import dagger.assisted.AssistedFactory;
import dagger.assisted.AssistedInject;
import it.unimi.dsi.fastutil.bytes.Byte2ObjectMap;
import it.unimi.dsi.fastutil.bytes.Byte2ObjectOpenHashMap;
import io.deephaven.UncheckedDeephavenException;
import io.deephaven.barrage.flatbuf.BarrageMessageType;
import io.deephaven.barrage.flatbuf.BarrageSubscriptionRequest;
import io.deephaven.base.verify.Assert;
import io.deephaven.engine.liveness.SingletonLivenessManager;
import io.deephaven.engine.rowset.*;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.impl.BaseTable;
import io.deephaven.engine.table.impl.perf.QueryPerformanceNugget;
import io.deephaven.engine.table.impl.perf.QueryPerformanceRecorder;
import io.deephaven.engine.table.impl.util.BarrageMessage;
import io.deephaven.extensions.barrage.BarragePerformanceLog;
import io.deephaven.extensions.barrage.BarrageMessageWriter;
import io.deephaven.extensions.barrage.BarrageSubscriptionOptions;
import io.deephaven.extensions.barrage.chunk.InvalidWireDataException;
import io.deephaven.extensions.barrage.table.BarrageTable;
import io.deephaven.extensions.barrage.util.ArrowToTableConverter;
import io.deephaven.extensions.barrage.util.BarrageProtoUtil;
import io.deephaven.extensions.barrage.util.BarrageProtoUtil.MessageInfo;
import io.deephaven.extensions.barrage.util.BarrageUtil;
import io.deephaven.extensions.barrage.util.GrpcUtil;
import io.deephaven.internal.log.LoggerFactory;
import io.deephaven.io.logger.Logger;
import io.deephaven.proto.util.Exceptions;
import io.deephaven.server.session.SessionService;
import io.deephaven.server.session.SessionState;
import io.deephaven.server.session.TicketRouter;
import io.deephaven.util.SafeCloseable;
import io.deephaven.util.annotations.TestUseOnly;
import io.grpc.Context;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import org.apache.arrow.flatbuf.MessageHeader;
import org.apache.arrow.flatbuf.Schema;
import org.apache.arrow.flight.impl.Flight;
import org.jetbrains.annotations.NotNull;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.util.*;

public class ArrowFlightUtil {
    private static final Logger log = LoggerFactory.getLogger(ArrowFlightUtil.class);

    /**
     * Reports a message whose framing declares impossible sizes as {@code INVALID_ARGUMENT}, the status the converter
     * gives the record batches and dictionary batches inside a well-framed message.
     */
    private static StatusRuntimeException invalidMessage(final InvalidWireDataException err) {
        return Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT, "Invalid message: " + err.getMessage());
    }

    /**
     * Writes each message's streams to the call. Every method locks this adapter and then the delegate. That is the
     * order {@link GrpcUtil}'s methods take them in, since they lock the observer they are given before calling it, so
     * a thread that writes directly and a thread that writes through {@link GrpcUtil} cannot each hold one lock while
     * waiting for the other. A failed write can run the call's cancel handler on the writing thread, and that handler
     * reports the error through {@link GrpcUtil}.
     */
    private static class MessageViewAdapter implements StreamObserver<BarrageMessageWriter.MessageView> {
        private final StreamObserver<InputStream> delegate;

        private MessageViewAdapter(final StreamObserver<InputStream> delegate) {
            this.delegate = delegate;
        }

        public synchronized void onNext(final BarrageMessageWriter.MessageView value) {
            synchronized (delegate) {
                try {
                    value.forEachStream(delegate::onNext);
                } catch (IOException e) {
                    throw new UncheckedDeephavenException(e);
                }
            }
        }

        @Override
        public synchronized void onError(final Throwable t) {
            synchronized (delegate) {
                delegate.onError(t);
            }
        }

        @Override
        public synchronized void onCompleted() {
            synchronized (delegate) {
                delegate.onCompleted();
            }
        }
    }

    public static void DoGetCustom(
            final BarrageMessageWriter.Factory streamGeneratorFactory,
            final SessionState session,
            final TicketRouter ticketRouter,
            final Flight.Ticket request,
            final StreamObserver<InputStream> observer) {

        final String ticketLogName = ticketRouter.getLogNameFor(request, "table");
        final String description = "FlightService#DoGet(table=" + ticketLogName + ")";
        // holds the compression types the client accepts; the snapshot itself runs on the session executor, which does
        // not attach it
        final Context grpcContext = Context.current();
        final QueryPerformanceRecorder queryPerformanceRecorder = QueryPerformanceRecorder.newQuery(
                description, session.getSessionId(), QueryPerformanceNugget.DEFAULT_FACTORY);

        try (final SafeCloseable ignored = queryPerformanceRecorder.startQuery()) {
            final SessionState.ExportObject<?> tableExport =
                    ticketRouter.resolve(session, request, "table");

            final BarragePerformanceLog.SnapshotMetricsHelper metrics =
                    new BarragePerformanceLog.SnapshotMetricsHelper();

            final long queueStartTm = System.nanoTime();
            session.nonExport()
                    .queryPerformanceRecorder(queryPerformanceRecorder)
                    .require(tableExport)
                    .onError(observer)
                    .onSuccess(observer)
                    .submit(() -> {
                        metrics.queueNanos = System.nanoTime() - queueStartTm;
                        Object export = tableExport.get();
                        if (export instanceof Table) {
                            export = ((Table) export).coalesce();
                        }
                        if (!(export instanceof BaseTable)) {
                            throw Exceptions.statusRuntimeException(Code.FAILED_PRECONDITION, "Ticket ("
                                    + ticketLogName + ") is not a subscribable table.");
                        }
                        final BaseTable<?> table = (BaseTable<?>) export;
                        metrics.tableId = Integer.toHexString(System.identityHashCode(table));
                        metrics.tableKey = BarragePerformanceLog.getKeyFor(table);

                        grpcContext.run(() -> TransportCompression.apply(observer,
                                ClientAcceptCompressionInterceptor.acceptedCompression(), table, ticketLogName));

                        // create an adapter for the response observer
                        final StreamObserver<BarrageMessageWriter.MessageView> listener =
                                new MessageViewAdapter(observer);

                        // push the schema to the listener; the snapshot is written with this same schema
                        final org.apache.arrow.vector.types.pojo.Schema schema =
                                BarrageUtil.schemaFromTable(BarrageUtil.DEFAULT_SNAPSHOT_OPTIONS, table);
                        listener.onNext(streamGeneratorFactory.getSchemaView(schema::getSchema));

                        // shared code between `DoGet` and `BarrageSnapshotRequest`
                        BarrageUtil.createAndSendSnapshot(streamGeneratorFactory, table, null, null, false,
                                BarrageUtil.DEFAULT_SNAPSHOT_OPTIONS, schema, listener, metrics);
                    });
        }
    }

    /**
     * This is a stateful observer; a DoPut stream begins with its schema.
     */
    public static class DoPutObserver extends ArrowToTableConverter implements StreamObserver<InputStream>, Closeable {

        private final SessionState session;
        private final TicketRouter ticketRouter;
        private final SessionService.ErrorTransformer errorTransformer;
        private final StreamObserver<Flight.PutResult> observer;

        private SessionState.ExportBuilder<Table> resultExportBuilder;
        private Flight.FlightDescriptor flightDescriptor;
        private Schema schema;
        /**
         * Set when the stream is abandoned: its session expired, the client cancelled or failed the stream, or a
         * message or the stream's completion failed. The decoded dictionaries and the partial result table have been
         * released then, and later messages are ignored.
         */
        private boolean abandoned;

        public DoPutObserver(
                final SessionState session,
                final TicketRouter ticketRouter,
                final SessionService.ErrorTransformer errorTransformer,
                final StreamObserver<Flight.PutResult> observer) {
            this.session = session;
            this.ticketRouter = ticketRouter;
            this.errorTransformer = errorTransformer;
            this.observer = observer;

            this.session.addOnCloseCallback(this);
            if (observer instanceof ServerCallStreamObserver) {
                ((ServerCallStreamObserver<Flight.PutResult>) observer).setOnCancelHandler(this::onCancel);
            }
        }

        // this is the entry point for client-streams; synchronized against close(), which session expiration calls from
        // another thread
        @Override
        public synchronized void onNext(final InputStream request) {
            if (abandoned) {
                return;
            }
            try {
                processMessage(request);
            } catch (final RuntimeException err) {
                // gRPC closes the call when onNext throws, and calls neither onError nor onCompleted afterwards, so
                // clean up as onError does before the error propagates, and ignore any later message
                abandoned = true;
                failStream(err);
                throw err;
            }
        }

        /**
         * Releases the decoded dictionaries and the partial result table. Callers hold this observer's monitor, or run
         * where gRPC serializes the call's callbacks.
         */
        private void releaseStreamState() {
            releaseDictionaries();
            if (resultTable != null) {
                resultTable.dropReference();
                resultTable = null;
            }
        }

        private void processMessage(final InputStream request) {
            final MessageInfo mi;
            try {
                mi = BarrageProtoUtil.parseProtoMessage(request);
            } catch (final IOException err) {
                throw errorTransformer.transform(err);
            } catch (final InvalidWireDataException err) {
                throw invalidMessage(err);
            }

            if (mi.descriptor != null) {
                if (flightDescriptor != null) {
                    if (!flightDescriptor.equals(mi.descriptor)) {
                        throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                                "additional flight descriptor sent does not match original descriptor");
                    }
                } else {
                    flightDescriptor = mi.descriptor;
                    resultExportBuilder = ticketRouter
                            .<Table>publish(session, mi.descriptor, "Flight.Descriptor", null)
                            .onError(observer);
                }
            }

            if (mi.app_metadata != null
                    && mi.app_metadata.msgType() == BarrageMessageType.BarrageSerializationOptions) {
                options = BarrageSubscriptionOptions.of(BarrageSubscriptionRequest
                        .getRootAsBarrageSubscriptionRequest(mi.app_metadata.msgPayloadAsByteBuffer()));
            }

            if (mi.header == null) {
                return; // nothing to do!
            }

            // The descriptor's publish request is the stream's authorization check, so no upload data is decoded
            // before the descriptor has been published.
            if (flightDescriptor == null) {
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                        "Flight descriptor must be provided with or before the schema");
            }

            if (mi.header.headerType() == MessageHeader.Schema) {
                schema = parseArrowSchema(mi);
                return;
            }

            if (resultTable == null && schema != null) {
                configureWithSchema(schema);
            }
            if (resultTable == null) {
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                        "Schema must be processed before record-batch messages");
            }

            if (mi.header.headerType() == MessageHeader.DictionaryBatch) {
                addDictionaryBatch(mi);
                return;
            }

            if (mi.header.headerType() != MessageHeader.RecordBatch) {
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                        "Only schema/record-batch/dictionary-batch messages supported, instead got "
                                + MessageHeader.name(mi.header.headerType()));
            }

            final int numColumns = resultTable.getColumnSources().size();
            final BarrageMessage msg = createBarrageMessage(mi, numColumns);
            msg.rowsAdded = msg.length == 0
                    ? RowSetFactory.empty()
                    : RowSetFactory.fromRange(totalRowsRead, totalRowsRead + msg.length - 1);
            msg.rowsIncluded = msg.rowsAdded.copy();
            msg.modColumnData = BarrageMessage.ZERO_MOD_COLUMNS;
            totalRowsRead += msg.length;
            resultTable.handleBarrageMessage(msg);

            // no app_metadata to report; but ack the processing
            GrpcUtil.safelyOnNext(observer, Flight.PutResult.getDefaultInstance());
        }

        // synchronized against close(), which session expiration calls from another thread; both release the result
        // table, which the first of them to run must release alone
        private synchronized void onCancel() {
            if (abandoned) {
                return;
            }
            abandoned = true;
            releaseStreamState();
            if (resultExportBuilder != null) {
                // this thrown error propagates to observer
                resultExportBuilder.submit(() -> {
                    throw Exceptions.statusRuntimeException(Code.CANCELLED, "cancelled");
                });
                resultExportBuilder = null;
            }

            session.removeOnCloseCallback(this);
        }

        // synchronized against close(), which session expiration calls from another thread
        @Override
        public synchronized void onError(final Throwable t) {
            if (abandoned) {
                return;
            }
            // ok; we're done then
            abandoned = true;
            failStream(t);
        }

        /**
         * Releases what this stream holds, and fails its export with {@code t}, which propagates to the observer.
         * <p>
         * A {@link StatusRuntimeException} fails the export as is, so the observer reports its status and description;
         * wrapped, the export would report only an error id. When {@link #onNext} fails, the error it rethrows closes
         * the call as well, racing this export failure, so both must report the same status.
         */
        private void failStream(final Throwable t) {
            releaseStreamState();
            if (resultExportBuilder != null) {
                // this thrown error propagates to observer
                resultExportBuilder.submit(() -> {
                    if (t instanceof StatusRuntimeException) {
                        throw (StatusRuntimeException) t;
                    }
                    throw new UncheckedDeephavenException(t);
                });
                resultExportBuilder = null;
            }

            session.removeOnCloseCallback(this);
        }

        // synchronized against close(), which session expiration calls from another thread
        @Override
        public synchronized void onCompleted() {
            if (abandoned) {
                return;
            }
            try {
                completeStream();
            } catch (final RuntimeException err) {
                // as in onNext: release what the stream holds and fail its export before the error propagates
                abandoned = true;
                failStream(err);
                throw err;
            }
        }

        private void completeStream() {
            // the client sends no more batches, so no more dictionary-encoded columns are decoded
            releaseDictionaries();
            if (resultExportBuilder == null) {
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                        "Result flight descriptor never provided");
            }
            if (resultTable == null && schema != null) {
                configureWithSchema(schema);
            }
            if (resultTable == null) {
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                        "Result flight schema never provided");
            }

            final BarrageTable localResultTable = resultTable;
            resultTable = null;
            final SessionState.ExportBuilder<Table> localExportBuilder = resultExportBuilder;
            resultExportBuilder = null;

            // gRPC is about to remove its hard reference to this observer. We must keep the result table hard
            // referenced until the export is complete, so that the export can properly be satisfied. ExportObject's
            // LivenessManager enforces strong reachability.
            if (!localExportBuilder.getExport().tryManage(localResultTable)) {
                GrpcUtil.safelyError(observer, Code.DATA_LOSS, "Result export already destroyed");
                localResultTable.dropReference();
                session.removeOnCloseCallback(this);
                return;
            }
            localResultTable.dropReference();

            // let's finally export the table to our destination export
            localExportBuilder
                    .onSuccess(() -> GrpcUtil.safelyComplete(observer))
                    .submit(() -> {
                        session.removeOnCloseCallback(this);
                        return localResultTable;
                    });
        }

        @Override
        public void close() {
            // close() is intended to be invoked only though session expiration
            GrpcUtil.safelyError(observer, Code.UNAUTHENTICATED, "Session expired");
            // Once the call is closed, gRPC calls none of onError, onCancel or onCompleted, so release what the stream
            // holds here. Holding the monitor waits out a message being decoded, and abandoning the stream stops a
            // later message from decoding more.
            synchronized (this) {
                abandoned = true;
                releaseStreamState();
                // the session's expiration cancels the stream's export, so the export needs no failure of its own
                resultExportBuilder = null;
            }
        }
    }

    /**
     * Represents states for a DoExchange stream where the server must not close until the client has half closed.
     */
    enum HalfClosedState {
        /**
         * Client has not half-closed, server should not half close until the client has done so.
         */
        DONT_CLOSE,
        /**
         * Indicates that the client has half-closed, and the server should half close immediately after finishing
         * sending data.
         */
        CLIENT_HALF_CLOSED,

        /**
         * The server has no more data to send, but client hasn't half-closed.
         */
        FINISHED_SENDING,

        /**
         * Streaming finished and client half-closed.
         */
        CLOSED
    }

    /**
     * Helper class that maintains a subscription whether it was created by a bi-directional stream request or the
     * no-client-streaming request. If the SubscriptionRequest sets the sequence, then it treats sequence as a watermark
     * and will not send out-of-order requests (due to out-of-band requests). The client should already anticipate
     * subscription changes may be coalesced by the BarrageMessageProducer.
     */
    public static class DoExchangeMarshaller extends SingletonLivenessManager
            implements StreamObserver<InputStream>, Closeable {

        @AssistedFactory
        public interface Factory {
            DoExchangeMarshaller openExchange(SessionState session, StreamObserver<InputStream> observer);
        }

        private final String myPrefix;
        private final SessionState session;

        private final StreamObserver<BarrageMessageWriter.MessageView> listener;

        /** the unwrapped response observer, needed to choose the response compression */
        private final StreamObserver<InputStream> responseObserver;
        /**
         * the call's gRPC context, which holds the compression types the client accepts; captured at construction, on
         * the gRPC thread
         */
        private final Context grpcContext;

        private volatile boolean isClosed = false;

        private boolean isFirstMsg = true;

        private final TicketRouter ticketRouter;
        private final BarrageMessageWriter.Factory streamGeneratorFactory;
        private final SessionService.ErrorTransformer errorTransformer;


        /**
         * A map from the wire request type to the handler factory for a DoExchange request.
         */
        private final Byte2ObjectMap<ExchangeRequestHandlerFactory> requestHandlerFactories;


        /**
         * This is the set of marshallers that are consulted for each exported object when handling a DoExchange. The
         * marshallers are processed in order, with the first marshaller to claim an object the one responsible.
         */
        private final List<ExchangeMarshaller> marshallers;

        /**
         * Interface for the individual handlers for the DoExchange.
         */
        public interface Handler extends Closeable {
            void handleMessage(@NotNull MessageInfo message);
        }

        private Handler requestHandler = null;

        /**
         * This is only used for testing; never call this method outside of a unit test.
         */
        @TestUseOnly
        synchronized void setRequestHandler(final Handler handler) {
            Assert.eqNull(requestHandler, "requestHandler");
            requestHandler = handler;
        }

        @AssistedInject
        public DoExchangeMarshaller(
                final TicketRouter ticketRouter,
                final BarrageMessageWriter.Factory streamGeneratorFactory,
                final List<ExchangeMarshaller> exchangeMarshallers,
                final Set<ExchangeRequestHandlerFactory> requestHandlerFactories,
                final SessionService.ErrorTransformer errorTransformer,
                @Assisted final SessionState session,
                @Assisted final StreamObserver<InputStream> responseObserver) {

            this.myPrefix = "DoExchangeMarshaller{" + Integer.toHexString(System.identityHashCode(this)) + "}: ";
            this.ticketRouter = ticketRouter;
            this.streamGeneratorFactory = streamGeneratorFactory;
            this.session = session;
            this.listener = new MessageViewAdapter(responseObserver);
            this.responseObserver = responseObserver;
            this.grpcContext = Context.current();
            this.errorTransformer = errorTransformer;
            this.marshallers = exchangeMarshallers;

            this.requestHandlerFactories = new Byte2ObjectOpenHashMap<>(requestHandlerFactories.size());
            for (final ExchangeRequestHandlerFactory factory : requestHandlerFactories) {
                final ExchangeRequestHandlerFactory old = this.requestHandlerFactories.put(factory.type(), factory);
                if (old != null) {
                    throw new IllegalStateException("Cannot have multiple registered factories for type "
                            + factory.type() + ", existing=" + old + ", new=" + factory);
                }
            }

            this.session.addOnCloseCallback(this);
            if (responseObserver instanceof ServerCallStreamObserver) {
                ((ServerCallStreamObserver<InputStream>) responseObserver).setOnCancelHandler(this::onCancel);
            }
        }

        // this entry is used for client-streaming requests
        @Override
        public void onNext(final InputStream request) {
            final MessageInfo message;
            try {
                message = BarrageProtoUtil.parseProtoMessage(request);
            } catch (final IOException err) {
                throw errorTransformer.transform(err);
            } catch (final InvalidWireDataException err) {
                throw invalidMessage(err);
            }

            final Handler handler;
            synchronized (this) {

                // `FlightData` messages from Barrage clients will provide app_metadata describing the request but
                // official Flight implementations may force a NULL metadata field in the first message. In that
                // case, identify a valid Barrage connection by verifying the `FlightDescriptor.CMD` field contains
                // the `Barrage` magic bytes

                if (requestHandler != null) {
                    // rely on the handler to verify message type
                    handler = requestHandler;
                } else if (message.app_metadata != null) {
                    // handle the different message types that can come over DoExchange
                    final byte type = message.app_metadata.msgType();
                    final ExchangeRequestHandlerFactory factory = requestHandlerFactories.get(type);
                    if (factory == null) {
                        throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                                myPrefix + "received a message with unhandled BarrageMessageType: " + type);
                    }
                    requestHandler = factory.create(this, listener);
                    if (requestHandler == null) {
                        throw new IllegalStateException(
                                "ExchangeRequestHandlerFactory returned null for message of type " + type);
                    }
                    handler = requestHandler;
                } else {
                    // handle the possible error cases
                    if (!isFirstMsg) {
                        // only the first messages is allowed to have null metadata
                        throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                                myPrefix + "failed to receive Barrage request metadata");
                    }

                    isFirstMsg = false;
                    return;
                }
            }

            handler.handleMessage(message);
        }

        /**
         * Chooses the response compression for {@code export} from its allowed-compression attribute and the
         * compression types the client accepts. Must be called before the first response message is sent.
         *
         * @param marshallerForExport the marshaller that will send {@code export}
         * @param export the object being sent
         * @param logName a description of {@code export}, for log messages
         */
        public void applyCompression(
                final ExchangeMarshaller marshallerForExport,
                final Object export,
                final String logName) {
            // handlers call this on the session executor, which does not attach the call's context
            grpcContext.run(() -> TransportCompression.apply(responseObserver,
                    ClientAcceptCompressionInterceptor.acceptedCompression(),
                    marshallerForExport.attributesFor(export), logName));
        }

        public List<ExchangeMarshaller> getMarshallers() {
            return marshallers;
        }

        public boolean isClosed() {
            return isClosed;
        }

        public BarrageMessageWriter.Factory getStreamGeneratorFactory() {
            return streamGeneratorFactory;
        }

        public TicketRouter getTicketRouter() {
            return ticketRouter;
        }

        public SessionState getSession() {
            return session;
        }

        public void onCancel() {
            log.debug().append(myPrefix).append("cancel requested").endl();
            tryClose();
        }

        @Override
        public void onError(final Throwable t) {
            GrpcUtil.safelyError(listener, errorTransformer.transform(t));
            tryClose();
        }

        @Override
        public void onCompleted() {
            log.debug().append(myPrefix).append("client stream closed subscription").endl();
            tryClose();
        }

        @Override
        public void close() {
            synchronized (this) {
                if (isClosed) {
                    return;
                }

                isClosed = true;
            }

            try {
                if (requestHandler != null) {
                    requestHandler.close();
                }
            } catch (final IOException err) {
                throw errorTransformer.transform(err);
            }

            release();
        }

        private void tryClose() {
            if (session.removeOnCloseCallback(this)) {
                close();
            }
        }

    }
}
