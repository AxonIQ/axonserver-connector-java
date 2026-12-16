/*
 * Copyright (c) 2020-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.axonserver.connector.event.transformation.dcb;

/**
 * Functional interface to implement to register transformation actions into a transformation of a Dynamic Consistency
 * Boundary (DCB) based event store.
 *
 * @author Marc Gathier
 * @since 2026.2.0
 */
@FunctionalInterface
public interface DcbTransformer {

    /**
     * Registers the requested event changes through the given {@code appender}.
     *
     * @param appender the appender used to register the transformation actions into the transformation, providing the
     *                 methods to delete and replace events
     */
    void transform(DcbAppender appender);
}
