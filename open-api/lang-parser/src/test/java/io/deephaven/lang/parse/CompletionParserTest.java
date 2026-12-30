//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.lang.parse;

import io.deephaven.lang.api.ParseCancelled;
import io.deephaven.lang.generated.Chunker;
import io.deephaven.lang.generated.ParseException;
import io.deephaven.lang.shared.lsp.CompletionCancelled;
import io.deephaven.proto.backplane.script.grpc.ChangeDocumentRequest;
import io.deephaven.proto.backplane.script.grpc.DocumentRange;
import io.deephaven.proto.backplane.script.grpc.Position;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class CompletionParserTest {

    private final List<ExecutorService> pools = new ArrayList<>();
    private final List<Throwable> escaped = Collections.synchronizedList(new ArrayList<>());

    @AfterEach
    public void tearDown() {
        pools.forEach(ExecutorService::shutdownNow);
    }

    /**
     * @return an executor over a new parse executor of {@code threads} threads, which records whatever escapes a task
     */
    private Executor recordingExecutor(final int threads) {
        final ExecutorService pool = CompletionParser.newParseExecutor(threads);
        pools.add(pool);
        return task -> pool.execute(() -> {
            try {
                task.run();
            } catch (Throwable t) {
                escaped.add(t);
            }
        });
    }

    private static ParsedDocument chunk(final String text) throws ParseException {
        return new ParsedDocument(new Chunker(text).Document(), text);
    }

    @Test
    public void runtimeExceptionFromParserIsContained() {
        final AtomicInteger badParses = new AtomicInteger();
        final CompletionParser parser = new CompletionParser(recordingExecutor(1),
                CompletionParser.DEFAULT_MAX_DOCUMENT_LENGTH, text -> {
                    if (text.contains("boom")) {
                        badParses.incrementAndGet();
                        throw new IllegalStateException("parser bug");
                    }
                    return chunk(text);
                });

        parser.open("boom", "bad", "1");
        parser.open("t.where()", "good", "1");

        assertUnparsed(parser, "bad");
        assertEquals("t.where()", parser.finish("good").getSource());

        // the failed version is not parsed again until the document changes
        assertUnparsed(parser, "bad");
        assertEquals(1, badParses.get());
        parser.open("t.update()", "bad", "2");
        assertEquals("t.update()", parser.finish("bad").getSource());

        // other documents keep parsing on the same thread
        parser.open("t.view()", "other", "1");
        assertEquals("t.view()", parser.finish("other").getSource());
        assertTrue(escaped.isEmpty(), () -> "escaped: " + escaped);
        parser.close();
    }

    @Test
    public void errorFromParserIsContained() {
        final CompletionParser parser = new CompletionParser(recordingExecutor(1),
                CompletionParser.DEFAULT_MAX_DOCUMENT_LENGTH, text -> {
                    if (text.contains("boom")) {
                        throw new AssertionError("parser error");
                    }
                    return chunk(text);
                });

        parser.open("boom", "bad", "1");
        assertUnparsed(parser, "bad");
        parser.open("t.where()", "good", "1");
        assertEquals("t.where()", parser.finish("good").getSource());
        assertTrue(escaped.isEmpty(), () -> "escaped: " + escaped);
        parser.close();
    }

    @Test
    public void manyDocumentsShareBoundedThreads() {
        final int threads = 2;
        final Set<Thread> parseThreads = ConcurrentHashMap.newKeySet();
        final CompletionParser parser = new CompletionParser(recordingExecutor(threads),
                CompletionParser.DEFAULT_MAX_DOCUMENT_LENGTH, text -> {
                    parseThreads.add(Thread.currentThread());
                    return chunk(text);
                });

        final int documents = 200;
        for (int ii = 0; ii < documents; ii++) {
            parser.open("t" + ii + ".where()", "doc" + ii, "1");
        }
        for (int ii = 0; ii < documents; ii++) {
            assertEquals("t" + ii + ".where()", parser.finish("doc" + ii).getSource());
        }
        assertTrue(parseThreads.size() <= threads, () -> "parse threads: " + parseThreads);
        for (final Thread thread : parseThreads) {
            assertTrue(thread.getName().startsWith(CompletionParser.class.getSimpleName() + "-"), thread::getName);
            assertTrue(thread.isDaemon());
        }
        assertTrue(escaped.isEmpty(), () -> "escaped: " + escaped);
        parser.close();
    }

    @Test
    public void documentPastMaxLengthIsNotParsed() {
        final AtomicInteger parses = new AtomicInteger();
        final CompletionParser parser = new CompletionParser(recordingExecutor(1), 10, text -> {
            parses.incrementAndGet();
            return chunk(text);
        });

        parser.open("t.where(a)", "doc", "1");
        assertEquals("t.where(a)", parser.finish("doc").getSource());
        assertEquals(1, parses.get());

        parser.open("t.where(ab)", "doc", "2");
        assertUnparsed(parser, "doc");
        assertEquals(1, parses.get());

        parser.open("t.view(a)", "doc", "3");
        assertEquals("t.view(a)", parser.finish("doc").getSource());
        assertEquals(2, parses.get());
        assertTrue(escaped.isEmpty(), () -> "escaped: " + escaped);
        parser.close();
    }

    @Test
    public void stackOverflowFromDeepNestingIsContained() {
        final CompletionParser parser =
                new CompletionParser(recordingExecutor(1), CompletionParser.DEFAULT_MAX_DOCUMENT_LENGTH);
        final int levels = 100_000;
        final String[] documents = {
                "(".repeat(levels),
                "(".repeat(levels) + ")".repeat(levels),
                "[".repeat(levels),
                "{".repeat(levels),
                "a(".repeat(levels),
                "a" + ".b".repeat(levels),
                "1+".repeat(levels) + "1",
                "x=".repeat(levels) + "1",
                "a<".repeat(levels),
                "\"${".repeat(levels),
                "new a(".repeat(levels),
                "if(a){".repeat(levels),
        };
        for (int ii = 0; ii < documents.length; ii++) {
            parser.open(documents[ii], "deep" + ii, "1");
            assertUnparsed(parser, "deep" + ii);
        }

        // modest nesting still parses on the same thread
        final String nested = "f(".repeat(300) + ")".repeat(300);
        parser.open(nested, "nested", "1");
        assertEquals(nested, parser.finish("nested").getSource());
        assertTrue(escaped.isEmpty(), () -> "escaped: " + escaped);
        parser.close();
    }

    @Test
    public void newVersionCancelsRunningParseOnly() throws InterruptedException {
        final CountDownLatch slowStarted = new CountDownLatch(1);
        final CountDownLatch neverReleased = new CountDownLatch(1);
        final AtomicInteger cancelled = new AtomicInteger();
        final CompletionParser parser = new CompletionParser(recordingExecutor(1),
                CompletionParser.DEFAULT_MAX_DOCUMENT_LENGTH, text -> {
                    if (text.startsWith("slow")) {
                        slowStarted.countDown();
                        try {
                            neverReleased.await();
                        } catch (InterruptedException e) {
                            cancelled.incrementAndGet();
                            throw new ParseCancelled();
                        }
                    }
                    if (Thread.currentThread().isInterrupted()) {
                        throw new AssertionError("interrupted parsing " + text);
                    }
                    return chunk(text);
                });

        parser.open("slow1", "a", "1");
        assertTrue(slowStarted.await(30, TimeUnit.SECONDS));
        // queued behind document a on the only thread
        parser.open("t.where()", "b", "1");
        parser.open("t.update()", "a", "2");

        assertEquals("t.update()", parser.finish("a").getSource());
        assertEquals("t.where()", parser.finish("b").getSource());
        assertEquals(1, cancelled.get());
        assertTrue(escaped.isEmpty(), () -> "escaped: " + escaped);
        parser.close();
    }

    @Test
    public void removeCancelsRunningParseAndFreesThread() throws InterruptedException {
        final CountDownLatch slowStarted = new CountDownLatch(1);
        final CountDownLatch neverReleased = new CountDownLatch(1);
        final CompletionParser parser = new CompletionParser(recordingExecutor(1),
                CompletionParser.DEFAULT_MAX_DOCUMENT_LENGTH, text -> {
                    if (text.startsWith("slow")) {
                        slowStarted.countDown();
                        try {
                            neverReleased.await();
                        } catch (InterruptedException e) {
                            throw new ParseCancelled();
                        }
                    }
                    return chunk(text);
                });

        parser.open("slow", "a", "1");
        assertTrue(slowStarted.await(30, TimeUnit.SECONDS));
        parser.remove("a");
        parser.open("t.where()", "b", "1");
        assertEquals("t.where()", parser.finish("b").getSource());
        assertTrue(escaped.isEmpty(), () -> "escaped: " + escaped);
        parser.close();
    }

    @Test
    public void removeReleasesTextOfQueuedDocument() throws InterruptedException {
        final CountDownLatch slowStarted = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final CompletionParser parser = new CompletionParser(recordingExecutor(1),
                CompletionParser.DEFAULT_MAX_DOCUMENT_LENGTH, text -> {
                    if (text.startsWith("slow")) {
                        slowStarted.countDown();
                        try {
                            release.await();
                        } catch (InterruptedException e) {
                            throw new ParseCancelled();
                        }
                    }
                    return chunk(text);
                });

        parser.open("slow", "busy", "1");
        assertTrue(slowStarted.await(30, TimeUnit.SECONDS));
        // the only thread is busy, so this document's parse task stays queued
        final WeakReference<String> text = openUnreferenced(parser, "queued");
        parser.remove("queued");
        for (int ii = 0; ii < 50 && text.get() != null; ii++) {
            System.gc();
            Thread.sleep(10);
        }
        assertNull(text.get(), "closed document's text is still reachable");

        release.countDown();
        assertEquals("slow", parser.finish("busy").getSource());
        assertTrue(escaped.isEmpty(), () -> "escaped: " + escaped);
        parser.close();
    }

    @Test
    public void unappliedEditCancelsCompletionWaitingOnQueuedParse() throws Exception {
        final CountDownLatch slowStarted = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final CompletionParser parser = new CompletionParser(recordingExecutor(1),
                CompletionParser.DEFAULT_MAX_DOCUMENT_LENGTH, text -> {
                    if (text.startsWith("slow")) {
                        slowStarted.countDown();
                        try {
                            release.await();
                        } catch (InterruptedException e) {
                            throw new ParseCancelled();
                        }
                    }
                    return chunk(text);
                });

        parser.open("slow", "busy", "1");
        assertTrue(slowStarted.await(30, TimeUnit.SECONDS));
        // the only thread is busy, so this document's parse stays queued
        parser.open("t.where()", "queued", "1");

        final CompletableFuture<ParsedDocument> completion = new CompletableFuture<>();
        final Thread waiter = new Thread(() -> {
            try {
                completion.complete(parser.finish("queued"));
            } catch (Throwable t) {
                completion.completeExceptionally(t);
            }
        }, "completion-waiter");
        waiter.setDaemon(true);
        waiter.start();
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (waiter.getState() != Thread.State.WAITING && System.nanoTime() < deadline) {
            Thread.sleep(1);
        }
        assertEquals(Thread.State.WAITING, waiter.getState());

        // an edit to a line the document does not have cannot be applied, so no new parse is requested
        final ChangeDocumentRequest.TextDocumentContentChangeEvent unapplied =
                ChangeDocumentRequest.TextDocumentContentChangeEvent.newBuilder()
                        .setRange(DocumentRange.newBuilder()
                                .setStart(Position.newBuilder().setLine(5).setCharacter(0))
                                .setEnd(Position.newBuilder().setLine(5).setCharacter(0)))
                        .setText("x")
                        .build();
        parser.update("queued", 2, List.of(unapplied));

        final ExecutionException failure =
                assertThrows(ExecutionException.class, () -> completion.get(30, TimeUnit.SECONDS));
        assertTrue(failure.getCause() instanceof CompletionCancelled, () -> "failed with " + failure.getCause());

        release.countDown();
        assertEquals("slow", parser.finish("busy").getSource());
        assertTrue(escaped.isEmpty(), () -> "escaped: " + escaped);
        parser.close();
    }

    /**
     * Open a document whose text nothing in the test refers to.
     */
    private static WeakReference<String> openUnreferenced(final CompletionParser parser, final String uri) {
        final String text = "t.where(\"" + "x".repeat(100_000) + "\")";
        parser.open(text, uri, "1");
        return new WeakReference<>(text);
    }

    private static void assertUnparsed(final CompletionParser parser, final String uri) {
        final IllegalStateException failure = assertThrows(IllegalStateException.class, () -> parser.finish(uri));
        assertEquals("Unable to complete document parsing for " + uri, failure.getMessage());
    }
}
