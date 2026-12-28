//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.chunk;

/**
 * Thrown when an Arrow or Barrage message declares a count, length, offset, run end or dictionary index that the
 * message cannot satisfy, or carries a time value that does not fit in Deephaven's 64-bit nanoseconds. The peer that
 * sent the message is at fault, so a server rejects the request with {@code INVALID_ARGUMENT}.
 */
public class InvalidWireDataException extends IllegalArgumentException {
    public InvalidWireDataException(final String message) {
        super(message);
    }
}
