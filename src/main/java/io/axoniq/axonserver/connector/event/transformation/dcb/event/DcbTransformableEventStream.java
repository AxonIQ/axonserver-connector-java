/*
 * Copyright (c) 2020-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.axonserver.connector.event.transformation.dcb.event;

import io.axoniq.axonserver.grpc.event.dcb.SequencedEvent;

import java.util.function.Predicate;

/**
 * Stream of events of a Dynamic Consistency Boundary (DCB) based event store that can be filtered and transformed.
 *
 * @author Marc Gathier
 * @since 2026.2.0
 */
public interface DcbTransformableEventStream {

    /**
     * Filters events based on the given {@code predicate}.
     *
     * @param predicate the predicate used to filter events
     * @return the filtered stream
     */
    DcbTransformableEventStream filter(Predicate<SequencedEvent> predicate);

    /**
     * Transforms the events of this stream with the given {@code eventTransformer}.
     *
     * @param transformationDescription the description of the transformation
     * @param eventTransformer          the transformer invoked for each event
     * @return the executor that runs the transformation
     */
    DcbEventTransformationExecutor transform(String transformationDescription, DcbEventTransformer eventTransformer);
}
