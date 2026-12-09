/*
 * Copyright (c) 2020-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.axonserver.connector.event.transformation.dcb.event;

import io.axoniq.axonserver.connector.event.transformation.EventTransformation;
import io.axoniq.axonserver.connector.event.transformation.dcb.DcbEventTransformationChannel;

import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

/**
 * Executes a transformation of a Dynamic Consistency Boundary (DCB) based event store, ending with the request to
 * apply it.
 *
 * @author Marc Gathier
 * @since 2026.2.0
 */
@FunctionalInterface
public interface DcbEventTransformationExecutor {

    /**
     * Executes the transformation and requests it to be applied.
     *
     * @param channelSupplier supplies the {@link DcbEventTransformationChannel}
     * @return a {@link CompletableFuture} that completes when Axon Server has accepted the request to apply
     */
    CompletableFuture<EventTransformation> execute(Supplier<DcbEventTransformationChannel> channelSupplier);
}
