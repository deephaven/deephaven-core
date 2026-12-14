//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.server.jetty;

import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.WireFormat;
import io.deephaven.auth.AuthContext;
import io.deephaven.engine.context.TestExecutionContext;
import io.deephaven.server.arrow.ArrowFlightUtil;
import io.deephaven.server.session.SessionService;
import io.deephaven.server.session.SessionState;
import io.deephaven.server.util.TestControlledScheduler;
import io.deephaven.time.DateTimeUtils;
import io.deephaven.util.SafeCloseable;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import org.apache.arrow.flight.impl.Flight;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.UUID;
import java.util.zip.DeflaterOutputStream;
import java.util.zip.InflaterInputStream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Verifies that {@link ArrowFlightUtil.DoPutObserver} reports a message whose framing declares an impossible body size
 * as {@code INVALID_ARGUMENT}, whether or not the message arrived compressed.
 */
public class DoPutMalformedMessageTest {

    private static final AuthContext AUTH_CONTEXT = new AuthContext.SuperUser();

    private SafeCloseable executionContext;
    private SessionState session;

    @Before
    public void setUp() {
        executionContext = TestExecutionContext.createForUnitTests().open();
        session = new SessionState(new TestControlledScheduler(), new SessionService.ObfuscatingErrorTransformer(),
                TestExecutionContext::createForUnitTests, AUTH_CONTEXT) {
            {
                initializeExpiration(new SessionService.TokenExpiration(UUID.randomUUID(),
                        DateTimeUtils.epochMillis(DateTimeUtils.epochNanosToInstant(Long.MAX_VALUE)), this));
            }
        };
    }

    @After
    public void tearDown() {
        session = null;
        executionContext.close();
        executionContext = null;
    }

    @Test
    public void testNegativeBodySizeIsInvalidArgument() throws IOException {
        final ArrowFlightUtil.DoPutObserver doPut = new ArrowFlightUtil.DoPutObserver(
                session, null, new SessionService.ObfuscatingErrorTransformer(), new IgnoringObserver());
        try {
            doPut.onNext(new ByteArrayInputStream(flightDataWithBodySize(-1)));
            fail("Expected a negative body size to be rejected");
        } catch (final StatusRuntimeException expected) {
            assertEquals(Status.Code.INVALID_ARGUMENT, expected.getStatus().getCode());
            assertTrue(expected.getStatus().getDescription(),
                    expected.getStatus().getDescription().contains("negative body size of -1"));
        }
    }

    @Test
    public void testCompressedBodyLargerThanTheMessageIsInvalidArgument() throws IOException {
        final ArrowFlightUtil.DoPutObserver doPut = new ArrowFlightUtil.DoPutObserver(
                session, null, new SessionService.ObfuscatingErrorTransformer(), new IgnoringObserver());
        // gRPC hands a compressed message to the marshaller as a decompressing stream, which does not know its length
        final ByteArrayOutputStream compressed = new ByteArrayOutputStream();
        try (final DeflaterOutputStream deflater = new DeflaterOutputStream(compressed)) {
            deflater.write(flightDataWithBodySize(1 << 30, 4));
        }
        try {
            doPut.onNext(new InflaterInputStream(new ByteArrayInputStream(compressed.toByteArray())));
            fail("Expected a body size larger than the message to be rejected");
        } catch (final StatusRuntimeException expected) {
            assertEquals(Status.Code.INVALID_ARGUMENT, expected.getStatus().getCode());
            assertTrue(expected.getStatus().getDescription(),
                    expected.getStatus().getDescription().contains("body of 1073741824 bytes, but only 4 remain"));
        }
    }

    /** FlightData whose data_body field declares {@code bodySize} bytes and carries none. */
    private static byte[] flightDataWithBodySize(final int bodySize) throws IOException {
        return flightDataWithBodySize(bodySize, 0);
    }

    /** FlightData whose data_body field declares {@code bodySize} bytes and carries {@code bodyBytes} zero bytes. */
    private static byte[] flightDataWithBodySize(final int bodySize, final int bodyBytes) throws IOException {
        final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        final CodedOutputStream out = CodedOutputStream.newInstance(bytes);
        out.writeTag(Flight.FlightData.DATA_BODY_FIELD_NUMBER, WireFormat.WIRETYPE_LENGTH_DELIMITED);
        out.writeInt32NoTag(bodySize);
        out.writeRawBytes(new byte[bodyBytes]);
        out.flush();
        return bytes.toByteArray();
    }

    private static final class IgnoringObserver implements StreamObserver<Flight.PutResult> {
        @Override
        public void onNext(final Flight.PutResult value) {}

        @Override
        public void onError(final Throwable t) {}

        @Override
        public void onCompleted() {}
    }
}
