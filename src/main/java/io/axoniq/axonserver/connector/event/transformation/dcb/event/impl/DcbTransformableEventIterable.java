/*
 * Copyright (c) 2020-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.axonserver.connector.event.transformation.dcb.event.impl;

import io.axoniq.axonserver.connector.event.transformation.dcb.DcbActiveTransformation;
import io.axoniq.axonserver.connector.event.transformation.dcb.DcbAppender;
import io.axoniq.axonserver.connector.event.transformation.dcb.DcbEventTransformationChannel;
import io.axoniq.axonserver.connector.event.transformation.dcb.event.DcbEventTransformationExecutor;
import io.axoniq.axonserver.connector.event.transformation.dcb.event.DcbEventTransformer;
import io.axoniq.axonserver.connector.event.transformation.dcb.event.DcbTransformableEventStream;
import io.axoniq.axonserver.grpc.event.dcb.SequencedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

/**
 * {@link DcbTransformableEventStream} based on an {@link Iterable}.
 *
 * @author Marc Gathier
 * @since 2026.2.0
 */
public class DcbTransformableEventIterable implements DcbTransformableEventStream {

    private static final Logger logger = LoggerFactory.getLogger(DcbTransformableEventIterable.class);
    private static final AtomicInteger THREAD_COUNTER = new AtomicInteger();
    private static final ThreadFactory TRANSFORMER_THREAD_FACTORY = DcbTransformableEventIterable::newTransformerThread;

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
        return channelSupplier -> {
            DcbEventTransformationChannel channel = channelSupplier.get();
            // Reading the events blocks, so run the transformer on a dedicated thread instead of on the thread that
            // completes the creation of the transformation, which is typically a gRPC thread.
            ExecutorService executor = Executors.newSingleThreadExecutor(TRANSFORMER_THREAD_FACTORY);
            return channel.newTransformation(transformationDescription)
                          .thenComposeAsync(
                                  transformation -> transformation.transform(
                                          appender -> transform(eventTransformer, appender)),
                                  executor)
                          .thenCompose(DcbActiveTransformation::startApplying)
                          .whenComplete((result, error) -> executor.shutdown());
        };
    }

    private void transform(DcbEventTransformer eventTransformer, DcbAppender appender) {
        Iterator<SequencedEvent> iterator = events.iterator();
        try {
            while (iterator.hasNext()) {
                eventTransformer.accept(iterator.next(), appender);
            }
        } finally {
            close(iterator);
        }
    }

    private static void close(Iterator<SequencedEvent> iterator) {
        if (iterator instanceof AutoCloseable) {
            try {
                ((AutoCloseable) iterator).close();
            } catch (Exception e) {
                logger.warn("Failed to close the event iterator.", e);
            }
        }
    }

    private static Thread newTransformerThread(Runnable runnable) {
        Thread thread = new Thread(runnable, "DcbEventTransformer-" + THREAD_COUNTER.incrementAndGet());
        thread.setDaemon(true);
        return thread;
    }

    private static class FilteringIterator implements Iterator<SequencedEvent>, AutoCloseable {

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

        @Override
        public void close() {
            DcbTransformableEventIterable.close(delegate);
        }
    }
}
