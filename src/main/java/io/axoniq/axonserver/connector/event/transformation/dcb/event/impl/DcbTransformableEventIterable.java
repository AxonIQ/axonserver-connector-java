/*
 * Copyright (c) 2020-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.axonserver.connector.event.transformation.dcb.event.impl;

import io.axoniq.axonserver.connector.event.transformation.dcb.event.DcbEventTransformationExecutor;
import io.axoniq.axonserver.connector.event.transformation.dcb.event.DcbEventTransformer;
import io.axoniq.axonserver.connector.event.transformation.dcb.event.DcbTransformableEventStream;
import io.axoniq.axonserver.grpc.event.dcb.SequencedEvent;

import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.function.Predicate;

/**
 * {@link DcbTransformableEventStream} based on an {@link Iterable}.
 *
 * @author Marc Gathier
 * @since 2026.2.0
 */
public class DcbTransformableEventIterable implements DcbTransformableEventStream {

    private final Iterable<SequencedEvent> events;

    /**
     * Constructs a {@link DcbTransformableEventIterable} over the given {@code events}.
     *
     * @param events the events of this stream
     */
    public DcbTransformableEventIterable(Iterable<SequencedEvent> events) {
        this.events = events;
    }

    @Override
    public DcbTransformableEventStream filter(Predicate<SequencedEvent> predicate) {
        return new DcbTransformableEventIterable(() -> new FilteringIterator(events.iterator(), predicate));
    }

    @Override
    public DcbEventTransformationExecutor transform(String transformationDescription,
                                                    DcbEventTransformer eventTransformer) {
        return channelSupplier -> channelSupplier.get().transform(
                transformationDescription,
                appender -> events.forEach(event -> eventTransformer.accept(event, appender))
        );
    }

    private static class FilteringIterator implements Iterator<SequencedEvent> {

        private final Iterator<SequencedEvent> delegate;
        private final Predicate<SequencedEvent> predicate;
        private SequencedEvent next;

        private FilteringIterator(Iterator<SequencedEvent> delegate, Predicate<SequencedEvent> predicate) {
            this.delegate = delegate;
            this.predicate = predicate;
        }

        @Override
        public boolean hasNext() {
            while (next == null && delegate.hasNext()) {
                SequencedEvent candidate = delegate.next();
                if (predicate.test(candidate)) {
                    next = candidate;
                }
            }
            return next != null;
        }

        @Override
        public SequencedEvent next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            SequencedEvent current = next;
            next = null;
            return current;
        }
    }
}
