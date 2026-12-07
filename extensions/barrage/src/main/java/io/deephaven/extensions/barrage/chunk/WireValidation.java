//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.chunk;

/**
 * Checks the counts, lengths and offsets that an Arrow or Barrage message declares, before a reader allocates or copies
 * anything sized by them. Every check throws {@link InvalidWireDataException}.
 * <p>
 * A reader trusts a declared element count only once the buffers that carry those elements are known to be long enough,
 * and a buffer length only once the message body is known to hold it; the body check belongs to the code that frames
 * the message, such as {@code BarrageProtoUtil#extractBufferInfo}.
 */
public final class WireValidation {

    private WireValidation() {}

    /**
     * Checks a field node's element count and null count.
     *
     * @param length the element count the field node declares
     * @param nullCount the null count the field node declares
     * @return {@code length} as an {@code int}
     */
    public static int checkFieldNode(final long length, final long nullCount) {
        if (length < 0 || length > Integer.MAX_VALUE) {
            throw new InvalidWireDataException("field node declares an invalid length of " + length + " elements");
        }
        if (nullCount < 0 || nullCount > Integer.MAX_VALUE) {
            throw new InvalidWireDataException("field node declares an invalid null count of " + nullCount);
        }
        return (int) length;
    }

    /**
     * Checks that a buffer is long enough for the elements its field node declares.
     *
     * @param readerName the reader, for the message
     * @param bufferName the buffer, for the message
     * @param bufferLength the buffer length the message declares
     * @param bytesNeeded the bytes the declared elements occupy
     */
    public static void checkBufferHolds(
            final String readerName,
            final String bufferName,
            final long bufferLength,
            final long bytesNeeded) {
        if (bufferLength < bytesNeeded) {
            throw new InvalidWireDataException(readerName + ": the " + bufferName + " buffer holds " + bufferLength
                    + " bytes, but the declared elements need " + bytesNeeded);
        }
    }
}
