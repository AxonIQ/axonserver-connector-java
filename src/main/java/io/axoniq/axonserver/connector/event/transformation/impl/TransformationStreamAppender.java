/*
 * Copyright (c) 2020-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.axonserver.connector.event.transformation.impl;

import io.axoniq.axonserver.connector.event.transformation.Appender;
import io.axoniq.axonserver.connector.event.transformation.impl.EventTransformationService.TransformationStream;
import io.axoniq.axonserver.connector.impl.StreamClosedException;
import io.axoniq.axonserver.grpc.event.Event;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * {@link Appender} implementation that uses the {@link TransformationStream} to interact with Axon Server
 *
 * @author Sara Pellegrini
 * @since 2023.1.0
 */
public class TransformationStreamAppender implements Appender {

    private final AtomicLong sequence;
    private final AtomicInteger unacknowledged = new AtomicInteger();
    private final AtomicBoolean completeRequested = new AtomicBoolean();
    private final TransformationStream transformationStream;
    private final CompletableFuture<Long> result = new CompletableFuture<>();

    /**
     * Constructs a {@link TransformationStreamAppender} based on the specified parameters.
     *
     * @param transformationStream the {@link TransformationStream} used to communicate with Axon Server
     * @param currentSequence      the current last sequence, used as a validation that no transformation action has
     *                             been lost
     */
    TransformationStreamAppender(TransformationStream transformationStream, long currentSequence) {
        this.transformationStream = transformationStream;
        this.sequence = new AtomicLong(currentSequence);
        this.transformationStream.onCompletedByServer(result::completeExceptionally);
    }

    @Override
    public CompletableFuture<Appender> deleteEvent(long token) {
        long seq = nextSequence();
        return transformationStream.deleteEvent(token, seq).thenApply(unused -> acknowledged());
    }

    @Override
    public CompletableFuture<Appender> replaceEvent(long token, Event replacement) {
        long seq = nextSequence();
        return transformationStream.replaceEvent(token, replacement, seq).thenApply(unused -> acknowledged());
    }

    /**
     * Returns a {@link CompletableFuture} that completes when Axon Server has acknowledged every change request
     * appended so far, containing the last sequence of the transformation. Once that happens, the stream is
     * completed. No change requests can be appended after this method is invoked.
     *
     * @return a {@link CompletableFuture} that completes when all the change requests have been acknowledged,
     * containing the updated last sequence of the event transformation.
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

    private Appender acknowledged() {
        unacknowledged.decrementAndGet();
        checkDone();
        return this;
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
