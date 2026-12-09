/*
 * Copyright (c) 2020-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.axonserver.connector.event.transformation.dcb.impl;

import io.axoniq.axonserver.connector.event.transformation.EventTransformation;
import io.axoniq.axonserver.connector.event.transformation.dcb.DcbActiveTransformation;
import io.axoniq.axonserver.connector.event.transformation.dcb.DcbEventTransformationChannel;

import java.util.concurrent.CompletableFuture;
import java.util.stream.StreamSupport;

import static io.axoniq.axonserver.connector.event.transformation.EventTransformation.State.ACTIVE;

/**
 * Implementation of the {@link DcbEventTransformationChannel} that uses a {@link DcbEventTransformationService} to
 * interact with Axon Server.
 *
 * @author Marc Gathier
 * @since 2026.2.0
 */
public class DcbEventTransformationChannelImpl implements DcbEventTransformationChannel {

    private static final long INITIAL_SEQUENCE = -1L;
    private final DcbEventTransformationService service;

    /**
     * Constructs a {@link DcbEventTransformationChannelImpl}.
     *
     * @param service the {@link DcbEventTransformationService} used to communicate with Axon Server
     */
    public DcbEventTransformationChannelImpl(DcbEventTransformationService service) {
        this.service = service;
    }

    @Override
    public CompletableFuture<Iterable<EventTransformation>> transformations() {
        return service.transformations();
    }

    @Override
    public CompletableFuture<DcbActiveTransformation> activeTransformation() {
        return service.transformations()
                      .thenApply(transformations -> StreamSupport
                              .stream(transformations.spliterator(), false)
                              .filter(t -> ACTIVE.equals(t.state()))
                              .findFirst()
                              .map(t -> activeTransformation(t.id(), t.lastSequence()))
                              .orElseThrow(() -> new IllegalStateException("There is no active transformation")));
    }

    @Override
    public CompletableFuture<DcbActiveTransformation> newTransformation(String description) {
        return service.newTransformation(description)
                      .thenApply(id -> activeTransformation(id, INITIAL_SEQUENCE));
    }

    @Override
    public CompletableFuture<Void> startCompacting() {
        return service.startCompacting();
    }

    private DcbActiveTransformation activeTransformation(String id, long currentSequence) {
        return new DefaultDcbActiveTransformation(id, currentSequence, service);
    }
}
