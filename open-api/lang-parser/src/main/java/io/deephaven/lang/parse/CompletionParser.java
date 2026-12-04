//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.lang.parse;

import io.deephaven.internal.log.LoggerFactory;
import io.deephaven.io.logger.Logger;
import io.deephaven.lang.generated.Chunker;
import io.deephaven.lang.generated.ChunkerDocument;
import io.deephaven.lang.generated.ParseException;
import io.deephaven.proto.backplane.script.grpc.ChangeDocumentRequest;
import io.deephaven.proto.backplane.script.grpc.DocumentRange;

import java.io.Closeable;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A specialized parser for autocompletion; maybe better to call it a chunker than a parser...
 *
 * Open documents are parsed in the background, on an executor whose bounded set of threads is shared by every document.
 * A document longer than the maximum length is not parsed, and a document that the parser fails on, by throwing
 * anything at all (such as a {@link StackOverflowError} for deeply nested input), is not parsed again; either way the
 * document gets no parsed completions until it changes.
 */
public class CompletionParser implements Closeable {

    private static final Logger LOGGER = LoggerFactory.getLogger(CompletionParser.class);

    /**
     * The longest document, in characters, that is parsed by default.
     */
    public static final int DEFAULT_MAX_DOCUMENT_LENGTH = 1_000_000;

    /**
     * The number of threads in the executor that a {@link CompletionParser} created with no arguments uses.
     */
    public static final int DEFAULT_PARSE_THREADS =
            Math.max(1, Math.min(4, Runtime.getRuntime().availableProcessors()));

    private static final class DefaultExecutorHolder {
        private static final ExecutorService EXECUTOR = newParseExecutor(DEFAULT_PARSE_THREADS);
    }

    /**
     * Turns the text of a document into a {@link ParsedDocument}.
     */
    @FunctionalInterface
    interface DocumentParser {
        ParsedDocument parse(String text) throws ParseException;
    }

    private final Map<String, PendingParse> docs = new ConcurrentHashMap<>();
    private final Executor executor;
    private final DocumentParser documentParser;
    private final int maxDocumentLength;

    /**
     * Create a parser that parses on an executor shared by every such parser, with the default limits.
     */
    public CompletionParser() {
        this(DefaultExecutorHolder.EXECUTOR, DEFAULT_MAX_DOCUMENT_LENGTH);
    }

    /**
     * Create a parser.
     *
     * @param executor runs the parses of open documents, on threads of its own rather than the caller's
     * @param maxDocumentLength the longest document, in characters, to parse
     */
    public CompletionParser(final Executor executor, final int maxDocumentLength) {
        this(executor, maxDocumentLength, text -> new ParsedDocument(new Chunker(text).Document(), text));
    }

    CompletionParser(final Executor executor, final int maxDocumentLength, final DocumentParser documentParser) {
        if (maxDocumentLength < 0) {
            throw new IllegalArgumentException("maxDocumentLength must not be negative, not " + maxDocumentLength);
        }
        this.executor = executor;
        this.maxDocumentLength = maxDocumentLength;
        this.documentParser = documentParser;
    }

    /**
     * Create an executor for parsing documents, with a fixed number of daemon threads. Idle threads exit, and are
     * created again when there is work.
     *
     * @param threads the most threads that parse at once
     * @return a new executor
     */
    public static ExecutorService newParseExecutor(final int threads) {
        final AtomicInteger threadCount = new AtomicInteger();
        final ThreadFactory threadFactory = runnable -> {
            final Thread thread = new Thread(runnable,
                    CompletionParser.class.getSimpleName() + "-" + threadCount.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
        final ThreadPoolExecutor executor = new ThreadPoolExecutor(threads, threads, 60, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(), threadFactory);
        executor.allowCoreThreadTimeOut(true);
        return executor;
    }

    public static String updateDocumentChanges(final String uri, final int version, String document,
            final List<ChangeDocumentRequest.TextDocumentContentChangeEvent> changes) {
        for (ChangeDocumentRequest.TextDocumentContentChangeEventOrBuilder change : changes) {
            DocumentRange range = change.getRange();
            int length = change.getRangeLength();

            int offset = LspTools.getOffsetFromPosition(document, range.getStart());
            if (offset < 0) {
                if (LOGGER.isWarnEnabled()) {
                    LOGGER.warn()
                            .append("Invalid change in document ")
                            .append(uri)
                            .append("[")
                            .append(version)
                            .append("] @")
                            .append(range.getStart().getLine())
                            .append(":")
                            .append(range.getStart().getCharacter())
                            .endl();
                }
                return null;
            }

            String prefix = offset > 0 && offset <= document.length() ? document.substring(0, offset) : "";
            String suffix = offset + length < document.length() ? document.substring(offset + length) : "";
            document = prefix + change.getText() + suffix;
        }
        return document;
    }

    public ParsedDocument parse(String document) throws ParseException {
        Chunker chunker = new Chunker(document);
        final ChunkerDocument doc = chunker.Document();
        return new ParsedDocument(doc, document);
    }

    public void open(final String text, final String uri, final String version) {
        if (LOGGER.isTraceEnabled()) {
            LOGGER.trace()
                    .append("Opening document ")
                    .append(uri)
                    .append("[")
                    .append(version)
                    .append("] ->\n")
                    .append(text)
                    .endl();
        }
        startParse(uri)
                .requestParse(String.valueOf(version), text, false);
    }

    private PendingParse startParse(String uri) {
        return docs.computeIfAbsent(uri, k -> new PendingParse(uri, executor, documentParser, maxDocumentLength));
    }

    public void update(final String uri, final int version,
            final List<ChangeDocumentRequest.TextDocumentContentChangeEvent> changes) {
        if (LOGGER.isTraceEnabled()) {
            LOGGER.trace()
                    .append("Updating document ")
                    .append(uri)
                    .append(" [")
                    .append(version)
                    .append("] all docs: ")
                    .append(docs.keySet().toString())
                    .append(" changes: ")
                    .append(changes.toString())
                    .endl();
        }
        PendingParse doc = docs.get(uri);
        final boolean forceParse;
        if (doc == null) {
            doc = startParse(uri);
            forceParse = false;
        } else {
            // let the parser know that we have an incoming change, so it can clear out its worker thread asap
            doc.invalidate();
            forceParse = true;
        }
        String document = doc.getText();
        document = updateDocumentChanges(uri, version, document, changes);
        if (document == null) {
            return;
        }
        doc.requestParse(Integer.toString(version), document, forceParse);
        if (LOGGER.isTraceEnabled()) {
            LOGGER.trace()
                    .append("Finished updating ")
                    .append(uri)
                    .append(" [")
                    .append(version)
                    .append("]")
                    .endl();
        }
    }

    public void remove(String uri) {
        final PendingParse was = docs.remove(uri);
        if (was != null) {
            was.cancel();
        }
    }

    public String getText(String uri) {
        final PendingParse doc = docs.get(uri);
        if (doc == null) {
            throw new IllegalStateException("Unable to find parsed document " + uri);
        }
        return doc.getText();
    }

    public ParsedDocument finish(String uri) {
        final PendingParse doc = docs.get(uri);
        if (doc == null) {
            throw new IllegalStateException("Unable to find parsed document " + uri);
        }
        return doc.finishParse()
                .orElseThrow(() -> new IllegalStateException("Unable to complete document parsing for " + uri));
    }

    @Override
    public void close() {
        docs.keySet().forEach(this::remove);
    }
}
