//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.lang;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.Collection;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * TODO BEFORE MERGE: remove. Records what the parser produced for every expression, so two test runs can be diffed to
 * show the refactor leaves output unchanged. Off unless the {@code DH_PARSER_MANIFEST_DIR} environment variable names a
 * directory; each JVM then writes one file there. A line is: context hash, output hash, expression, all tab-separated.
 * The context covers the variables, their types and type arguments, the imports and the query-scope value types; the
 * output is the printed source and the result type, or the exception thrown. With {@code DH_PROBE_MANIFEST_TEXT} also
 * set, each JVM writes the expression and its output in full to a {@code text-<pid>.tsv} file beside it.
 */
final class ParserOutputManifest {

    private static final String DIR = System.getenv("DH_PARSER_MANIFEST_DIR");
    private static BufferedWriter writer;

    private ParserOutputManifest() {}

    static boolean enabled() {
        return DIR != null;
    }

    static void record(
            final String expression,
            final Collection<Package> packageImports,
            final Collection<Class<?>> classImports,
            final Collection<Class<?>> staticImports,
            final Map<String, Class<?>> variables,
            final Map<String, Class<?>[]> variableTypeArguments,
            final Map<String, Object> queryScopeVariables,
            final Collection<String> columnVariables,
            final String output) {
        final StringBuilder context = new StringBuilder();
        context.append("packages=").append(sortedNames(packageImports.stream().map(Package::getName)));
        context.append("\nclasses=").append(sortedNames(classImports.stream().map(Class::getName)));
        context.append("\nstatics=").append(sortedNames(staticImports.stream().map(Class::getName)));
        context.append("\nvariables=").append(new TreeMap<>(variables.entrySet().stream().collect(Collectors.toMap(
                Map.Entry::getKey, e -> e.getValue() == null ? "null" : e.getValue().getName()))));
        context.append("\ntypeArguments=").append(new TreeMap<>(variableTypeArguments.entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue() == null ? "null"
                        : Arrays.stream(e.getValue())
                                .map(c -> c == null ? "null" : c.getName()).collect(Collectors.joining(","))))));
        context.append("\nscopeValueTypes=").append(new TreeMap<>(queryScopeVariables.entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey,
                        e -> e.getValue() == null ? "null" : e.getValue().getClass().getName()))));
        context.append("\ncolumns=").append(sortedNames(columnVariables.stream()));
        write(hash(context.toString()) + '\t' + hash(output) + '\t' + escape(expression));
        if (System.getenv("DH_PROBE_MANIFEST_TEXT") != null) {
            synchronized (ParserOutputManifest.class) {
                try {
                    Files.writeString(Path.of(DIR).resolve("text-" + ProcessHandle.current().pid() + ".tsv"),
                            escape(expression) + '\t' + escape(output) + '\n', StandardCharsets.UTF_8,
                            StandardOpenOption.CREATE, StandardOpenOption.APPEND);
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        }
    }

    /**
     * {@code message} without stack frame lines, which JavaParser's syntax errors embed and which change with the
     * parser's line numbers.
     */
    static String withoutStackFrames(final String message) {
        return Arrays.stream(message.split("\n"))
                .filter(line -> !line.matches("\\s*(at\\s+)?[\\w$.]+\\.[\\w$<>]+\\([^()]*\\)\\s*"))
                .collect(Collectors.joining("\n"));
    }

    private static String sortedNames(final java.util.stream.Stream<String> names) {
        return names.sorted().collect(Collectors.joining(","));
    }

    private static String hash(final String text) {
        try {
            final byte[] digest = MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8));
            final StringBuilder hex = new StringBuilder(16);
            for (int i = 0; i < 8; i++) {
                hex.append(Character.forDigit((digest[i] >> 4) & 0xF, 16))
                        .append(Character.forDigit(digest[i] & 0xF, 16));
            }
            return hex.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String escape(final String text) {
        return text.replace("\\", "\\\\").replace("\t", "\\t").replace("\n", "\\n").replace("\r", "\\r");
    }

    private static synchronized void write(final String line) {
        try {
            if (writer == null) {
                final Path dir = Path.of(DIR);
                Files.createDirectories(dir);
                writer = Files.newBufferedWriter(dir.resolve("parser-" + ProcessHandle.current().pid() + ".tsv"),
                        StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            }
            writer.write(line);
            writer.newLine();
            writer.flush();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
