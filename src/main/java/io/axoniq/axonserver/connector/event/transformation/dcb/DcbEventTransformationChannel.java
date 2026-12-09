/*
 * Copyright (c) 2020-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.axonserver.connector.event.transformation.dcb;

import io.axoniq.axonserver.connector.event.transformation.EventTransformation;

import java.util.concurrent.CompletableFuture;

/**
 * Communication channel for event transformations in a Dynamic Consistency Boundary (DCB) based event store. Obtain
 * it through {@link io.axoniq.axonserver.connector.event.DcbEventChannel#eventTransformationChannel()}.
 *
 * @author Marc Gathier
 * @since 2026.2.0
 */
public interface DcbEventTransformationChannel {

    /**
     * Returns all transformations of the context.
     *
     * @return a {@link CompletableFuture} of all transformations
     */
    CompletableFuture<Iterable<EventTransformation>> transformations();

    /**
     * Returns the active transformation. The returned {@link CompletableFuture} completes exceptionally with an
     * {@link IllegalStateException} when there is no active transformation.
     *
     * @return a {@link CompletableFuture} of the active transformation
     */
    CompletableFuture<DcbActiveTransformation> activeTransformation();

    /**
     * Starts a new transformation to register event changes in.
     *
     * @param description the description of the transformation to start
     * @return a {@link CompletableFuture} of the new active transformation
     */
    CompletableFuture<DcbActiveTransformation> newTransformation(String description);

    /**
     * Starts compacting the event store: Axon Server permanently deletes the obsolete versions of transformed events,
     * to save storage space.
     *
     * @return a {@link CompletableFuture} that completes when Axon Server has received the request
     */
    CompletableFuture<Void> startCompacting();

    /**
     * Creates a new transformation, registers all changes from the given {@code transformer} and requests the
     * transformation to be applied, in a single invocation.
     *
     * @param description the description of the transformation
     * @param transformer the transformer used to register the required changes
     * @return a {@link CompletableFuture} of the transformation, completing when Axon Server has received the request
     * to apply it
     */
    default CompletableFuture<EventTransformation> transform(String description, DcbTransformer transformer) {
        return newTransformation(description)
                .thenCompose(transformation -> transformation.transform(transformer))
                .thenCompose(DcbActiveTransformation::startApplying);
    }
}
