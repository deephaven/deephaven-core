//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.lang.parse;

import io.deephaven.internal.log.LoggerFactory;
import io.deephaven.io.logger.Logger;
import io.deephaven.lang.api.ParseCancelled;
import io.deephaven.lang.generated.ParseException;
import io.deephaven.lang.generated.TokenMgrException;
import io.deephaven.lang.shared.lsp.CompletionCancelled;
import org.jetbrains.annotations.NotNull;

import java.util.Optional;
import java.util.concurrent.Executor;

/**
 * An object to represent the operation of parsing documents from users.
 *
 * Because we update the server with new document state as the user types, we don't want to get a deluge of stale parse
 * operations sucking down CPU.
 *
 * Only one version (the newest) of a given document will be parsed; all others will be cancelled.
 *
 * Parses run as tasks on an {@link Executor} that is shared by many documents, at most one task per document at a time.
 * A parse is cancelled by interrupting the thread that runs it; that thread is only interrupted while it is parsing
 * this document, so the interrupt never reaches another document's task.
 */
public class PendingParse {

    /**
     * A logger. For logging things.
     */
    private static final Logger LOGGER = LoggerFactory.getLogger(PendingParse.class);

    /**
     * A ParseJob represents a unit of work for our parser. Note that we only ever want to parse / use the newest
     * ParseJob, and only when there is no new parse job incoming, as completion requests must only ever be issued when
     * the document is stable (if the document is changing, then any completion request is stale, as the user is typing
     * new code).
     */
    private final class ParseJob {

        /**
         * monaco-supplied version string. We use this to sanity check that we're not parsing an old document. We
         * _should_ do some testing that Ctrl+Z does not re-issue an old version identifier.
         */
        private final String version;
        /**
         * The text of the document. Monaco only sends us diffs of changes, and our parser is not (yet) incremental, so
         * we rebuild the whole document from the text of the previous state of the document.
         */
        private final String text;

        /**
         * The final parsed result. Only non-null after a parse operation has completed. Note that we only ever read
         * this field inside a synchronized() block, so no need for volatile here.
         */
        private ParsedDocument result;

        private ParseJob(@NotNull final String version, @NotNull final String text) {
            this.text = text;
            this.version = version;
        }

        /**
         * Attempt to perform a document parse.
         *
         * @return true if parsing was successful, false if it failed or the document is longer than the maximum, and
         *         null if we were interrupted.
         */
        private Boolean parse() {
            if (text.length() > maxDocumentLength) {
                if (LOGGER.isWarnEnabled()) {
                    LOGGER.warn()
                            .append("Parser for ").append(uri)
                            .append(": Not parsing version ").append(version)
                            .append(", whose length ").append(text.length())
                            .append(" exceeds the maximum of ").append(maxDocumentLength)
                            .endl();
                }
                return false;
            }
            try {
                result = documentParser.parse(text);
                return true;
            } catch (ParseCancelled expected) {
                // Cancelled, nothing to do here
                return null;
            } catch (TokenMgrException | ParseException e) {
                if (LOGGER.isWarnEnabled()) {
                    LOGGER.warn()
                            .append("Parser for ").append(uri)
                            .append(": Encountered parse exception ").append(e)
                            .append(" while parsing ").append(text)
                            .endl();
                }
                return false;
            } catch (Throwable t) {
                // Anything else is a parser bug, or a StackOverflowError from deeply nested input. The parser holds
                // no state outside this parse, and completions are optional, so treat the document as unparseable
                // rather than let the failure escape the parse task and reach the fatal error reporter.
                LOGGER.error()
                        .append("Parser for ").append(uri)
                        .append(": Unexpected failure while parsing version ").append(version)
                        .append(": ").append(t)
                        .endl();
                return false;
            }
        }
    }

    /**
     * The unique identifier for the document we are responsible for parsing.
     */
    private final String uri;

    /**
     * Runs our parse tasks; shared with other documents.
     */
    private final Executor executor;

    /**
     * Turns document text into a {@link ParsedDocument}.
     */
    private final CompletionParser.DocumentParser documentParser;

    /**
     * The longest document, in characters, that we parse.
     */
    private final int maxDocumentLength;

    /**
     * Guards our parse state, and is the monitor that completion requests wait on for a parse to finish.
     */
    private final Object lock = new Object();

    /**
     * Set whenever the document is mutated and we need to reparse. This is volatile so we can read the `String text`
     * inside it without acquiring any locks.
     */
    private volatile ParseJob targetState;
    /**
     * Set when a parse has completed either successfully or unsuccessfully. We use this to prevent re-parsing a
     * document so invalid that the parser blows up.
     */
    private ParseJob lastParseState;
    /**
     * Set when the parse has completed successfully. We only ever return a valid result when completedState ==
     * lastParseState == targetState, as this means "parse has completed successfully, and document has not been
     * mutated.
     */
    private ParseJob completedState;

    /**
     * True while a parse task for this document is queued on or running in the executor.
     */
    private boolean taskScheduled;
    /**
     * The thread that is parsing this document, or null when no parse is running. Only this thread is interrupted to
     * cancel a parse.
     */
    private Thread parsingThread;

    /**
     * Always true while user is connected to IDE session. False once user disconnects and we need to stop working.
     */
    private volatile boolean alive;
    /**
     * Set to false when we know a document change is incoming, but a new parse has not been requested. Used to keep the
     * parser from starting stale work while we are waiting.
     */
    private volatile boolean valid;

    PendingParse(
            @NotNull final String uri,
            @NotNull final Executor executor,
            @NotNull final CompletionParser.DocumentParser documentParser,
            final int maxDocumentLength) {
        this.uri = uri;
        this.executor = executor;
        this.documentParser = documentParser;
        this.maxDocumentLength = maxDocumentLength;
        alive = true;
    }

    /**
     * @return the job a parse task should run next, or null if there is nothing to parse
     */
    private ParseJob nextJob() {
        // we'll set lastParseState if a parse completes, whether with success or failure.
        // targetState _might_ get processed more than once, if a superfluous interrupt is issued.
        final ParseJob localTargetState = targetState;
        if (alive && valid && localTargetState != null && localTargetState != lastParseState) {
            return localTargetState;
        }
        return null;
    }

    /**
     * Queue a parse task if there is work to do and no task is already queued or running. Must be called while holding
     * {@link #lock}.
     */
    private void scheduleIfNeeded() {
        if (taskScheduled || nextJob() == null) {
            return;
        }
        taskScheduled = true;
        try {
            executor.execute(this::runParse);
        } catch (RuntimeException e) {
            taskScheduled = false;
            throw e;
        }
    }

    /**
     * Interrupt the thread parsing this document, if one is. Must be called while holding {@link #lock}.
     */
    private void interruptParser() {
        if (parsingThread != null) {
            parsingThread.interrupt();
        }
    }

    /**
     * A parse task: parse the newest version of the document, then queue another task if the document has changed in
     * the meantime. Each task parses one version, so that documents that share the executor take turns.
     */
    private void runParse() {
        final ParseJob pending;
        synchronized (lock) {
            pending = nextJob();
            if (pending == null) {
                taskScheduled = false;
                return;
            }
            parsingThread = Thread.currentThread();
        }
        // Perform the parsing. This is a potentially expensive operation.
        // we'll return true if parse succeeded, false if failed, and null if interrupted.
        final Boolean success = pending.parse();
        synchronized (lock) {
            parsingThread = null;
            // Clear an interrupt meant for this parse, so it cannot reach the executor's next task. Interrupts are
            // only issued while holding the lock and parsingThread is set, so none can arrive after this.
            // noinspection ResultOfMethodCallIgnored
            Thread.interrupted();
            if (!alive) {
                // the document was closed while we parsed; keep none of its state
            } else if (Boolean.TRUE.equals(success)) {
                // pending state was successfully parsed, signal that it has a completed document, and should not be
                // run again
                completedState = lastParseState = pending;
            } else if (Boolean.FALSE.equals(success)) {
                // signal that the pending state cannot be parsed, so don't try again until the document changes.
                lastParseState = pending;
            }
            taskScheduled = false;
            scheduleIfNeeded();
            // wake up anyone waiting on us (in finishParse())
            // note that if the parse was cancelled, we still want to wake up pending completion requests,
            // since they are no longer valid and should be cancelled.
            lock.notifyAll();
        }
    }

    /**
     * Called when the document has been updated and we need to reparse the latest document text.
     *
     * @param version The monaco-supplied version string. Monatomically increasing (TODO: test editor undo operations)
     * @param text The full text of the document
     * @param force A boolean to signal if we should forcibly parse, ignoring current state.
     */
    void requestParse(@NotNull final String version, @NotNull final String text, final boolean force) {
        final ParseJob localTargetState;
        // hm, if we fail the version check, we should actually send a message to the client, and tell them
        // to send us the full document text so that we can get into a good state. Failing the check means our
        // document diff application has likely resulted in a malformed document.
        // TODO: test if we _can_ even get into a bad state
        if (force || (localTargetState = targetState) == null || localTargetState.version.compareTo(version) < 0) {
            synchronized (lock) {
                if (!alive) {
                    // closed documents hold no text and are not parsed
                    return;
                }
                // interrupt, in case the parser is running a stale job, we want it to die (it checks interrupt
                // state). It's unlikely this will do much, since we already interrupted in invalidate(), but it's
                // possible to need this if there's three edits in flight at once; invalidate() cancels the first, we
                // cancel the second, and then we queue up the third, current request, below.
                interruptParser();
                // set the targetState so the next parse task picks up the work we want. We do this inside the
                // synchronized block, so the logic in finishParse() can consider targetState atomic (we only *read*
                // targetState field outside of a synchronized block).
                targetState = new ParseJob(version, text);
                // allows parse attempts to occur. We set valid=false when we invalidate() a parse upon receiving
                // document updates.
                valid = true;
                // if a task is already queued or running, it queues the next one when it finishes
                scheduleIfNeeded();
                lock.notifyAll();
            }
        }
    }

    /**
     * Called inside CompletionQuery to request / block on a parsed document.
     *
     * @return Optional.empty() if we have either failed a parse, or never parsed a document (tells calling code to
     *         fallback to V1 autocomplete). Optional.of(validDocument) iff we have successfully parsed a document and
     *         no new changes have arrived.
     * @throws CompletionCancelled if the document was mutate while we were blocking.
     */
    Optional<ParsedDocument> finishParse() {
        final ParseJob localTargetState = targetState;
        // I don't like big synchronized blocks, but the only "expensive" thing we do in here is some logging.
        synchronized (lock) {
            // loop while alive, valid, and not finished parsing.
            while (alive && valid && localTargetState != lastParseState) {
                if (localTargetState != targetState) {
                    // if the document changed while we were waiting on a parse, the current
                    // completion request is no longer valid, even though parsing _has_ completed.
                    // This can happen if a very large document has issued a completion request,
                    // but the user kept typing; we want to fail the current request quickly.
                    if (LOGGER.isInfoEnabled()) {
                        LOGGER.info()
                                .append("Document changed while awaiting parsing; failing current request ")
                                .append(localTargetState.version)
                                .endl();
                    }
                    // this exception tells calling code that it should immediately fail,
                    // rather than fall back to the V1 parser.
                    throw new CompletionCancelled();
                }
                try {
                    lock.wait();
                } catch (InterruptedException failure) {
                    if (LOGGER.isWarnEnabled()) {
                        LOGGER.warn()
                                .append("Unexpected interruption of document parser")
                                .append(failure)
                                .endl();
                    }
                    Thread.currentThread().interrupt(); // percolate interruption
                    throw new CompletionCancelled(); // calling code will catch this to fail-fast (does not allow
                                                     // fallback).
                }
            } // end while(){} loop

            // we have been woken up. Either parsing has finished, or the document has been mutated under us.
            if (!alive) {
                // user closed tab while we were working. give up.
                throw new CompletionCancelled();
            }
            if (!valid) {
                // there is a document edit incoming. Do not finish this completion request.
                throw new CompletionCancelled();
            }
            if (completedState == null) {
                // We have never successfully parsed the document; let calling code fallback to V1 parser
                return Optional.empty();
            }
            if (lastParseState == targetState) {
                // The parse operation completed w/ success or failure, and the document has not been mutated under us.
                if (completedState == lastParseState) {
                    // The parse completed successfully, and the document is uptodate. Use the result to perform
                    // completion.
                    return Optional.of(completedState.result);
                }
                // The parse failed, but the document is uptodate. Allow fallback to V1 parser.
                return Optional.empty();
            }
            // The parse completed successfully, but the document is no longer uptodate.
            // Throw a cancellation so we don't even finish the autocomplete query
            throw new CompletionCancelled();
        }
    }

    /**
     * Called when the document is closed or the user session is ended, and we need to shutdown.
     *
     * The document's text and parse results are released at once: a parse task for this document may still be queued on
     * the shared executor, and it should not keep the text alive until a thread reaches it.
     */
    public void cancel() {
        synchronized (lock) {
            alive = false;
            interruptParser();
            targetState = null;
            lastParseState = null;
            completedState = null;
            lock.notifyAll();
        }
    }

    /**
     * @return The full document text of the last-received document edit.
     */
    public String getText() {
        final ParseJob localTargetState = targetState;
        return localTargetState == null ? "" : localTargetState.text;
    }

    /**
     * Called when the document has been updated, but before we are ready to submit new text to be parsed.
     *
     * We'll just interrupt the parser, so it has time to cancel any work before our caller submits the new work. Note
     * that we don't update the targetState field, since we use it to return the current text.
     *
     * Our caller must call getText() above and then apply diffs to create new document text before it can call
     * .requestParse(). Calling invalidate() gives the parse task a little extra time to realize that it is processing
     * stale input and throw ParseCancelled(), so the executor can be ready to immediately start work when
     * .requestParse() is called.
     */
    public void invalidate() {
        valid = false;
        synchronized (lock) {
            interruptParser();
            // A completion request may be waiting on a parse that has not started, so there is no parse to interrupt
            // and nothing else to wake it; and if the edit cannot be applied, requestParse() is never called. Wake it,
            // so that it sees the document is invalid and cancels.
            lock.notifyAll();
        }
    }
}
