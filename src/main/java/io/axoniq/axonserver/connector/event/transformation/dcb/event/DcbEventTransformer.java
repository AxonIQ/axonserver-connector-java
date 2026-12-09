/*
 * Copyright (c) 2020-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.axonserver.connector.event.transformation.dcb.event;

import io.axoniq.axonserver.connector.event.transformation.dcb.DcbAppender;
import io.axoniq.axonserver.grpc.event.dcb.SequencedEvent;

import java.util.function.BiConsumer;

/**
 * Transforms a given event of a Dynamic Consistency Boundary (DCB) based event store by invoking operations on the
 * {@link DcbAppender}.
 *
 * @author Marc Gathier
 * @since 2026.2.0
 */
@FunctionalInterface
public interface DcbEventTransformer extends BiConsumer<SequencedEvent, DcbAppender> {

}
