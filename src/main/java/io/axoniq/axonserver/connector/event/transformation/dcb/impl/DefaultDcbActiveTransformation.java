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
import io.axoniq.axonserver.connector.event.transformation.dcb.DcbTransformer;

import java.util.concurrent.CompletableFuture;

/**
 * Default implementation of the {@link DcbActiveTransformation}.
 *
 * @author Marc Gathier
 * @since 2026.2.0
 */
public class DefaultDcbActiveTransformation implements DcbActiveTransformation {

    private final String transformationId;
    private final long currentSequence;
    private final DcbEventTransformationService service;

    /**
     * Constructs a {@link DefaultDcbActiveTransformation}.
     *
     * @param transformationId the identifier of the active transformation
     * @param currentSequence  the last sequence of the transformation, used to check that no action has been lost
     * @param service          the {@link DcbEventTransformationService} used to communicate with Axon Server
     */
    DefaultDcbActiveTransformation(String transformationId,
                                   long currentSequence,
                                   DcbEventTransformationService service) {
        this.transformationId = transformationId;
        this.currentSequence = currentSequence;
        this.service = service;
    }

    @Override
    public CompletableFuture<DcbActiveTransformation> transform(DcbTransformer transformer) {
        DcbTransformationStreamAppender appender =
                new DcbTransformationStreamAppender(service.transformationStream(transformationId), currentSequence);
        try {
            transformer.transform(appender);
        } catch (RuntimeException e) {
            appender.cancel(e);
        }
        return appender.complete()
                       .thenApply(seq -> new DefaultDcbActiveTransformation(transformationId, seq, service));
    }

    @Override
    public CompletableFuture<EventTransformation> startApplying() {
        return service.startApplying(transformationId, currentSequence)
                      .thenCompose(unused -> service.transformationById(transformationId));
    }

    @Override
    public CompletableFuture<EventTransformation> cancel() {
        return service.cancel(transformationId)
                      .thenCompose(unused -> service.transformationById(transformationId));
    }
}
