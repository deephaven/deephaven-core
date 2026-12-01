//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.authentication.psk;

import org.junit.Test;

import static org.junit.Assert.assertTrue;

public class PskAuthenticationHandlerTest {
    private static final int SAMPLES = 4;

    @Test
    public void generatedPskIsNotPredictable() {
        int recovered = 0;
        for (int i = 0; i < SAMPLES; i++) {
            final long value = Long.parseLong(PskAuthenticationHandler.generatePsk(), 36);
            // The key is the absolute value of the generated long, so try both signs.
            if (isJavaUtilRandomNextLong(value) || isJavaUtilRandomNextLong(-value)) {
                recovered++;
            }
        }
        assertTrue("generated PSKs come from java.util.Random: its 48-bit state was recovered from "
                + recovered + " of " + SAMPLES + " keys", recovered < SAMPLES);
    }

    /**
     * Returns whether {@code value} could be the output of {@link java.util.Random#nextLong()}, by searching the 16
     * state bits that the first half of the value does not reveal. A random long passes with probability 2^-16.
     */
    private static boolean isJavaUtilRandomNextLong(final long value) {
        final int low = (int) value;
        final long high = ((value - low) >>> 32) & 0xFFFF_FFFFL;
        for (long hidden = 0; hidden < (1 << 16); hidden++) {
            final long seed = (high << 16) | hidden;
            final long next = (seed * 0x5DEECE66DL + 0xBL) & ((1L << 48) - 1);
            if ((int) (next >>> 16) == low) {
                return true;
            }
        }
        return false;
    }
}
