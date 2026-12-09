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
 * Interacts with the active transformation of a Dynamic Consistency Boundary (DCB) based event store.
 *
 * @author Marc Gathier
 * @since 2026.2.0
 */
public interface DcbActiveTransformation {

    /**
     * Uses the given {@link DcbTransformer} to collect the requested changes and register them in the active
     * transformation.
     *
     * @param transformer the {@link DcbTransformer} used to append the required changes to the active transformation
     * @return a {@link CompletableFuture} of the active transformation that completes when Axon Server has registered
     * all changes
     */
    CompletableFuture<DcbActiveTransformation> transform(DcbTransformer transformer);

    /**
     * Requests the transformation to be applied. After this method is invoked, it is no longer possible to cancel the
     * transformation or to register new changes in it. Axon Server applies the transformation to the event store
     * asynchronously.
     * <p>
     * The returned {@link CompletableFuture} completes when Axon Server has received the request. It does not wait
     * for the apply process to finish, which may take a long time for large transformations.
     *
     * @return a {@link CompletableFuture} of the transformation, completing when Axon Server has received the request
     */
    CompletableFuture<EventTransformation> startApplying();

    /**
     * Cancels the active transformation. After this method is invoked, it is no longer possible to apply the
     * transformation or to register new changes in it.
     *
     * @return a {@link CompletableFuture} of the transformation, completing when Axon Server has received the request
     */
    CompletableFuture<EventTransformation> cancel();
}
