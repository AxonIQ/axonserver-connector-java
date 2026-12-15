/*
 * Copyright (c) 2020-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.axonserver.connector.event.transformation.dcb.event.stream;

import io.axoniq.axonserver.connector.ResultStream;
import io.axoniq.axonserver.connector.event.DcbEventChannel;
import io.axoniq.axonserver.grpc.event.dcb.SequencedEvent;
import io.axoniq.axonserver.grpc.event.dcb.StreamEventsRequest;
import io.axoniq.axonserver.grpc.event.dcb.StreamEventsResponse;

import java.util.Collections;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.concurrent.ExecutionException;
import java.util.function.Supplier;

/**
 * {@link Iterable} of the events of a Dynamic Consistency Boundary (DCB) based event store with a sequence between a
 * first and a last sequence, both inclusive. When the last sequence is beyond the last event in the event store, the
 * iteration ends at the last event in the event store at the time the iterator is created. Each iterator opens its own
 * stream to Axon Server, and closes it once the last sequence has been read. Iterators are {@link AutoCloseable}, to
 * allow closing the stream when the iteration is abandoned before the last sequence.
 *
 * @author Marc Gathier
 * @since 2026.2.0
 */
public class SequenceRangeEvents implements Iterable<SequencedEvent> {

    private static final int BUFFER_SIZE = 64;

    private final Supplier<DcbEventChannel> eventChannel;
    private final long firstSequence;
    private final long lastSequence;

    /**
     * Constructs a {@link SequenceRangeEvents}.
     *
     * @param eventChannel  supplies the channel used to stream events from Axon Server
     * @param firstSequence the sequence of the first event to include
     * @param lastSequence  the sequence of the last event to include
     */
    public SequenceRangeEvents(Supplier<DcbEventChannel> eventChannel, long firstSequence, long lastSequence) {
        this.eventChannel = eventChannel;
        this.firstSequence = firstSequence;
        this.lastSequence = lastSequence;
    }

    @Override
    public Iterator<SequencedEvent> iterator() {
        if (firstSequence > lastSequence) {
            return Collections.emptyIterator();
        }
        DcbEventChannel channel = eventChannel.get();
        // the stream tails the event store, so never wait for events beyond the current last event
        long last = Math.min(lastSequence, lastEventSequence(channel));
        if (firstSequence > last) {
            return Collections.emptyIterator();
        }
        StreamEventsRequest request = StreamEventsRequest.newBuilder()
                                                         .setFromSequence(firstSequence)
                                                         .build();
        return new RangeIterator(channel.stream(request, BUFFER_SIZE), last);
    }

    private static long lastEventSequence(DcbEventChannel channel) {
        try {
            return channel.head().get().getSequence() - 1;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while retrieving the head of the event store", e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("Unable to retrieve the head of the event store", e.getCause());
        }
    }

    private static class RangeIterator implements Iterator<SequencedEvent>, AutoCloseable {

        private final ResultStream<StreamEventsResponse> stream;
        private final long lastSequence;
        private SequencedEvent next;
        private boolean done;

        private RangeIterator(ResultStream<StreamEventsResponse> stream, long lastSequence) {
            this.stream = stream;
            this.lastSequence = lastSequence;
        }

        @Override
        public void close() {
            done = true;
            next = null;
            stream.close();
        }

        @Override
        public boolean hasNext() {
            if (next != null) {
                return true;
            }
            if (done) {
                return false;
            }
            SequencedEvent candidate = take();
            if (candidate.getSequence() >= lastSequence) {
                done = true;
                stream.close();
                if (candidate.getSequence() > lastSequence) {
                    return false;
                }
            }
            next = candidate;
            return true;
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

        private SequencedEvent take() {
            try {
                return stream.next().getEvent();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                stream.close();
                throw new IllegalStateException("Interrupted while reading events", e);
            } catch (RuntimeException e) {
                stream.close();
                throw e;
            }
        }
    }
}
