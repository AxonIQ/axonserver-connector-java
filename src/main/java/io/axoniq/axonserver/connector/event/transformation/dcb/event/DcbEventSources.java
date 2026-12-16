/*
 * Copyright (c) 2020-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.axonserver.connector.event.transformation.dcb.event;

import io.axoniq.axonserver.connector.event.DcbEventChannel;
import io.axoniq.axonserver.connector.event.transformation.dcb.event.impl.DcbTransformableEventIterable;
import io.axoniq.axonserver.connector.event.transformation.dcb.event.stream.SequenceRangeEvents;
import io.axoniq.axonserver.grpc.event.dcb.SequencedEvent;

import java.util.function.Supplier;

/**
 * Provides ways to create a {@link DcbTransformableEventStream}.
 *
 * @author Marc Gathier
 * @since 2026.2.0
 */
public final class DcbEventSources {

    private DcbEventSources() {
    }

    /**
     * Creates a {@link DcbTransformableEventStream} from the given {@link Iterable} of events.
     *
     * @param events the events
     * @return a {@link DcbTransformableEventStream} of the given events
     */
    public static DcbTransformableEventStream fromIterable(Iterable<SequencedEvent> events) {
        return new DcbTransformableEventIterable(events);
    }

    /**
     * Creates a {@link DcbTransformableEventStream} of the events with a sequence from {@code first} to {@code last},
     * both inclusive, read through the {@link DcbEventChannel} the given supplier provides.
     *
     * @param eventChannelSupplier supplies the {@link DcbEventChannel}
     * @param first                the sequence of the first event to include
     * @param last                 the sequence of the last event to include
     * @return a {@link DcbTransformableEventStream} of the events in the range
     */
    public static DcbTransformableEventStream range(Supplier<DcbEventChannel> eventChannelSupplier,
                                                    long first,
                                                    long last) {
        return fromIterable(new SequenceRangeEvents(eventChannelSupplier, first, last));
    }
}
