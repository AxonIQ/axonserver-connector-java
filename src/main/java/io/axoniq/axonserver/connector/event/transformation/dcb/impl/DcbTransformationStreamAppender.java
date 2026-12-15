/*
 * Copyright (c) 2020-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.axonserver.connector.event.transformation.dcb.impl;

import io.axoniq.axonserver.connector.event.transformation.dcb.DcbAppender;
import io.axoniq.axonserver.connector.event.transformation.dcb.impl.DcbEventTransformationService.TransformationStream;
import io.axoniq.axonserver.connector.event.transformation.impl.TransformationStreamCompletedException;
import io.axoniq.axonserver.connector.impl.StreamClosedException;
import io.axoniq.axonserver.grpc.event.dcb.Event;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * {@link DcbAppender} that sends the transformation actions over a {@link TransformationStream}. Each action gets the
 * next transformation sequence; {@link #complete()} returns the last sequence once Axon Server has acknowledged every
 * action.
 *
 * @author Marc Gathier
 * @since 2026.2.0
 */
public class DcbTransformationStreamAppender implements DcbAppender {

    private final TransformationStream transformationStream;
    private final AtomicLong sequence;
    private final AtomicInteger unacknowledged = new AtomicInteger();
    private final AtomicBoolean completeRequested = new AtomicBoolean();
    private final CompletableFuture<Long> result = new CompletableFuture<>();

    /**
     * Constructs a {@link DcbTransformationStreamAppender}.
     *
     * @param transformationStream the {@link TransformationStream} used to communicate with Axon Server
     * @param currentSequence      the last sequence of the transformation before this appender adds actions
     */
    DcbTransformationStreamAppender(TransformationStream transformationStream, long currentSequence) {
        this.transformationStream = transformationStream;
        this.sequence = new AtomicLong(currentSequence);
        this.transformationStream.onCompletedByServer(result::completeExceptionally);
    }

    @Override
    public CompletableFuture<DcbAppender> deleteEvent(long eventSequence) {
        long seq = nextSequence();
        return track(transformationStream.deleteEvent(eventSequence, seq));
    }

    @Override
    public CompletableFuture<DcbAppender> replaceEvent(long eventSequence, Event replacement) {
        long seq = nextSequence();
        return track(transformationStream.replaceEvent(eventSequence, replacement, seq));
    }

    /**
     * Requests completion of the stream once Axon Server has acknowledged all actions appended so far. No actions can
     * be appended after this method is invoked.
     *
     * @return a {@link CompletableFuture} of the last sequence of the transformation, completing when Axon Server has
     * acknowledged all actions
     */
    public CompletableFuture<Long> complete() {
        completeRequested.set(true);
        checkDone();
        return result;
    }

    /**
     * Cancels the stream, failing the result of {@link #complete()} with the given {@code cause}.
     *
     * @param cause the reason for cancelling
     */
    void cancel(Throwable cause) {
        completeRequested.set(true);
        if (result.completeExceptionally(cause)) {
            transformationStream.cancel(cause);
        }
    }

    private long nextSequence() {
        if (result.isCompletedExceptionally()) {
            throw new StreamClosedException(failureOf(result));
        }
        if (completeRequested.get()) {
            throw new TransformationStreamCompletedException("The transformation stream has already been completed");
        }
        unacknowledged.incrementAndGet();
        return sequence.incrementAndGet();
    }

    /**
     * Tracks the outcome of an action. A failed action cancels the stream, as the transformation misses the action,
     * which fails the result of {@link #complete()} instead of leaving it waiting for an acknowledgement forever.
     */
    private CompletableFuture<DcbAppender> track(CompletableFuture<Void> action) {
        return action.whenComplete((unused, error) -> {
                         unacknowledged.decrementAndGet();
                         if (error != null) {
                             cancel(error);
                         } else {
                             checkDone();
                         }
                     })
                     .thenApply(unused -> this);
    }

    private void checkDone() {
        if (completeRequested.get() && unacknowledged.get() == 0 && result.complete(sequence.get())) {
            transformationStream.complete();
        }
    }

    private static Throwable failureOf(CompletableFuture<?> future) {
        try {
            future.get();
            return null;
        } catch (ExecutionException e) {
            return e.getCause();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return e;
        }
    }
}
