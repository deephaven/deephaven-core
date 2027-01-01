//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.lang;

/**
 * Decodes and prints the bodies (the text between the quotes) of Java string and character literals in formulas that
 * {@link JavaExpressionParser} parsed, which has already translated unicode escapes (JLS 3.3). A printed body contains
 * no unicode escape, so the translation javac performs again on generated source cannot change it.
 */
public final class JavaLiterals {

    private JavaLiterals() {}

    /**
     * Decodes the escape sequences of JLS 3.10.7 in a literal body: {@code \b \s \t \n \f \r \" \' \\} and octal
     * escapes.
     *
     * @param body the text between a literal's quotes
     * @return the literal's value
     * @throws IllegalArgumentException for any other escape, including a unicode escape that remains after translation
     */
    public static String decode(final String body) {
        final StringBuilder value = new StringBuilder(body.length());
        for (int ii = 0; ii < body.length(); ++ii) {
            final char c = body.charAt(ii);
            if (c != '\\') {
                value.append(c);
                continue;
            }
            if (++ii == body.length()) {
                throw new IllegalArgumentException("Literal ends with a backslash: " + body);
            }
            final char escaped = body.charAt(ii);
            switch (escaped) {
                case 'b':
                    value.append('\b');
                    break;
                case 's':
                    value.append(' ');
                    break;
                case 't':
                    value.append('\t');
                    break;
                case 'n':
                    value.append('\n');
                    break;
                case 'f':
                    value.append('\f');
                    break;
                case 'r':
                    value.append('\r');
                    break;
                case '"':
                case '\'':
                case '\\':
                    value.append(escaped);
                    break;
                default:
                    if (escaped < '0' || escaped > '7') {
                        throw new IllegalArgumentException(
                                "Illegal escape sequence \\" + escaped + " in literal: " + body);
                    }
                    // OctalEscape: up to three digits, the first of which is 0-3 when there are three.
                    final int maxEnd = Math.min(body.length(), ii + (escaped <= '3' ? 3 : 2));
                    int end = ii + 1;
                    while (end < maxEnd && body.charAt(end) >= '0' && body.charAt(end) <= '7') {
                        ++end;
                    }
                    value.append((char) Integer.parseInt(body.substring(ii, end), 8));
                    ii = end - 1;
            }
        }
        return value.toString();
    }

    /**
     * Decodes a string literal body and prints it in canonical form.
     *
     * @param body the text between the literal's quotes
     * @return a body for the same value, escaping only {@code "}, {@code \} and control characters
     * @throws IllegalArgumentException if the body has an illegal escape
     */
    public static String canonicalStringBody(final String body) {
        return print(decode(body), '"');
    }

    /**
     * Decodes a character literal body and prints it in canonical form.
     *
     * @param body the text between the literal's quotes
     * @return a body for the same value, escaping only {@code '}, {@code \} and control characters
     * @throws IllegalArgumentException if the body has an illegal escape or is not exactly one character
     */
    public static String canonicalCharBody(final String body) {
        final String value = decode(body);
        if (value.length() != 1) {
            throw new IllegalArgumentException("Character literal is not one character: " + body);
        }
        return print(value, '\'');
    }

    /**
     * Decodes a character literal body and prints it for a formula the engine parses again from text, where the
     * time-literal scan takes any body longer than one character for a time literal.
     *
     * @param body the text between the literal's quotes
     * @return the character itself, or its canonical escape if it is {@code '}, {@code \}, CR or LF
     * @throws IllegalArgumentException if the body has an illegal escape or is not exactly one character
     */
    public static String reparsedCharBody(final String body) {
        final String canonical = canonicalCharBody(body);
        final char c = decode(canonical).charAt(0);
        return c == '\'' || c == '\\' || c == '\n' || c == '\r' ? canonical : String.valueOf(c);
    }

    /**
     * Checks that javac's unicode translation (JLS 3.3) leaves {@code source} unchanged: no backslash that is preceded
     * by an even number of contiguous backslashes is followed by {@code u}.
     *
     * @param source generated Java source
     * @throws IllegalStateException if {@code source} contains a unicode escape
     */
    public static void requireNoUnicodeEscape(final String source) {
        int backslashes = 0;
        for (int ii = 0; ii < source.length(); ++ii) {
            final char c = source.charAt(ii);
            if (c == '\\' && backslashes % 2 == 0 && ii + 1 < source.length() && source.charAt(ii + 1) == 'u') {
                throw new IllegalStateException("Generated source contains a unicode escape at index " + ii);
            }
            backslashes = c == '\\' ? backslashes + 1 : 0;
        }
    }

    private static String print(final String value, final char quote) {
        final StringBuilder body = new StringBuilder(value.length());
        for (int ii = 0; ii < value.length(); ++ii) {
            final char c = value.charAt(ii);
            if (c == quote || c == '\\') {
                body.append('\\').append(c);
            } else if (c == '\'') {
                // In a string: the time-literal scan reads raw text and would take a raw apostrophe for a quote.
                body.append("\\047");
            } else if (c == '\n') {
                body.append("\\n");
            } else if (c == '\r') {
                body.append("\\r");
            } else if (c == '\t') {
                body.append("\\t");
            } else if (c == '\b') {
                body.append("\\b");
            } else if (c == '\f') {
                body.append("\\f");
            } else if (c < 0x20 || c == 0x7f) {
                // Three octal digits, so that a following digit cannot extend the escape.
                body.append('\\').append((char) ('0' + (c >> 6))).append((char) ('0' + ((c >> 3) & 7)))
                        .append((char) ('0' + (c & 7)));
            } else {
                body.append(c);
            }
        }
        return body.toString();
    }
}
