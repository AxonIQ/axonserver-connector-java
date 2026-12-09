/*
 * Copyright (c) 2020-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.axonserver.connector.event.transformation.dcb;

import io.axoniq.axonserver.grpc.event.dcb.Event;

import java.util.concurrent.CompletableFuture;

/**
 * Appends transformation actions to a transformation of a Dynamic Consistency Boundary (DCB) based event store.
 * Events are identified by their sequence in the event store.
 *
 * @author Marc Gathier
 * @since 2026.2.0
 */
public interface DcbAppender {

    /**
     * Appends to the transformation the request to delete the event at the given {@code sequence}.
     *
     * @param sequence the sequence of the event in the event store to be deleted
     * @return a {@link CompletableFuture} of the appender, completing when Axon Server has registered the request
     */
    CompletableFuture<DcbAppender> deleteEvent(long sequence);

    /**
     * Appends to the transformation the request to replace the event at the given {@code sequence} with the given
     * {@code replacement}.
     *
     * @param sequence    the sequence of the event in the event store to be replaced
     * @param replacement the new event used to replace the original one
     * @return a {@link CompletableFuture} of the appender, completing when Axon Server has registered the request
     */
    CompletableFuture<DcbAppender> replaceEvent(long sequence, Event replacement);
}
