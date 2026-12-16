/*
 * Copyright (c) 2020-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.axonserver.connector.event.transformation.dcb.impl;

import io.axoniq.axonserver.connector.event.transformation.EventTransformation;
import io.axoniq.axonserver.grpc.event.dcb.Event;

import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

/**
 * Service to interact with Axon Server regarding the event transformations of a Dynamic Consistency Boundary (DCB)
 * based event store.
 *
 * @author Marc Gathier
 * @since 2026.2.0
 */
public interface DcbEventTransformationService {

    /**
     * Returns all existing transformations.
     *
     * @return a {@link CompletableFuture} of the transformations
     */
    CompletableFuture<Iterable<EventTransformation>> transformations();

    /**
     * Returns the transformation with the given {@code id}. The returned {@link CompletableFuture} completes
     * exceptionally with an {@link IllegalStateException} when no such transformation exists.
     *
     * @param id the identifier of the transformation to return
     * @return a {@link CompletableFuture} of the transformation with the given {@code id}
     */
    CompletableFuture<EventTransformation> transformationById(String id);

    /**
     * Creates a new transformation.
     *
     * @param description the description of the transformation to create
     * @return a {@link CompletableFuture} of the identifier of the new transformation
     */
    CompletableFuture<String> newTransformation(String description);

    /**
     * Opens a {@link TransformationStream} to the transformation with the given {@code transformationId}, used to
     * register the required changes.
     *
     * @param transformationId the identifier of the transformation
     * @return the {@link TransformationStream}
     */
    TransformationStream transformationStream(String transformationId);

    /**
     * Requests Axon Server to apply the transformation with the given {@code transformationId}.
     *
     * @param transformationId the identifier of the transformation to apply
     * @param sequence         the expected last sequence of the transformation, used to check that no change request
     *                         has been lost
     * @return a {@link CompletableFuture} that completes when Axon Server has received the request
     */
    CompletableFuture<Void> startApplying(String transformationId, long sequence);

    /**
     * Requests Axon Server to cancel the transformation with the given {@code transformationId}.
     *
     * @param transformationId the identifier of the transformation to cancel
     * @return a {@link CompletableFuture} that completes when Axon Server has received the request
     */
    CompletableFuture<Void> cancel(String transformationId);

    /**
     * Requests Axon Server to compact the event store, deleting all obsolete versions of transformed events.
     *
     * @return a {@link CompletableFuture} that completes when Axon Server has received the request
     */
    CompletableFuture<Void> startCompacting();

    /**
     * The stream to a transformation, used to register the required event changes.
     */
    interface TransformationStream {

        /**
         * Registers the request to delete the event at the given {@code eventSequence}.
         *
         * @param eventSequence          the sequence of the event in the event store to delete
         * @param transformationSequence the sequence of this action within the transformation, used to check that no
         *                               earlier change request has been lost
         * @return a {@link CompletableFuture} that completes when Axon Server has registered the request
         */
        CompletableFuture<Void> deleteEvent(long eventSequence, long transformationSequence);

        /**
         * Registers the request to replace the event at the given {@code eventSequence} with the given
         * {@code replacement}.
         *
         * @param eventSequence          the sequence of the event in the event store to replace
         * @param replacement            the new version of the event
         * @param transformationSequence the sequence of this action within the transformation, used to check that no
         *                               earlier change request has been lost
         * @return a {@link CompletableFuture} that completes when Axon Server has registered the request
         */
        CompletableFuture<Void> replaceEvent(long eventSequence, Event replacement, long transformationSequence);

        /**
         * Completes the stream from the client side.
         */
        void complete();

        /**
         * Cancels the stream from the client side, failing all pending requests with the given {@code cause}.
         *
         * @param cause the reason for cancelling the stream
         */
        void cancel(Throwable cause);

        /**
         * Registers a callback invoked when Axon Server closes the stream before the client completed it.
         *
         * @param onCompleted the callback, receiving the reason the stream was closed
         */
        void onCompletedByServer(Consumer<Throwable> onCompleted);
    }
}
