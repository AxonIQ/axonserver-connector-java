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
import io.axoniq.axonserver.grpc.event.dcb.GetHeadResponse;
import io.axoniq.axonserver.grpc.event.dcb.SequencedEvent;
import io.axoniq.axonserver.grpc.event.dcb.StreamEventsRequest;
import io.axoniq.axonserver.grpc.event.dcb.StreamEventsResponse;
import org.junit.jupiter.api.*;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class SequenceRangeEventsTest {

    private DcbEventChannel channel;
    private ResultStream<StreamEventsResponse> stream;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() throws InterruptedException {
        channel = mock(DcbEventChannel.class);
        stream = mock(ResultStream.class);
        when(channel.stream(any(StreamEventsRequest.class), anyInt())).thenReturn(stream);
        // the stream tails the event store: after the last event, next() would block, so fail the test instead
        when(stream.next()).thenReturn(response(3), response(4), response(5))
                           .thenThrow(new AssertionError("read beyond the last event"));
    }

    @Test
    void iterationEndsAtTheLastEventWhenTheLastSequenceIsBeyondTheHead() {
        head(6);

        assertEquals(List.of(3L, 4L, 5L), sequences(new SequenceRangeEvents(() -> channel, 3, 100)));
        verify(stream).close();
    }

    @Test
    void iterationEndsAtTheLastSequenceWhenItIsBeforeTheHead() {
        head(6);

        assertEquals(List.of(3L, 4L), sequences(new SequenceRangeEvents(() -> channel, 3, 4)));
        verify(stream).close();
    }

    @Test
    void noStreamIsOpenedWhenTheFirstSequenceIsBeyondTheLastEvent() {
        head(3);

        assertFalse(new SequenceRangeEvents(() -> channel, 3, 100).iterator().hasNext());
        verify(channel, never()).stream(any(StreamEventsRequest.class), anyInt());
    }

    @Test
    void closingTheIteratorClosesTheStream() throws Exception {
        head(6);

        Iterator<SequencedEvent> iterator = new SequenceRangeEvents(() -> channel, 3, 5).iterator();
        assertEquals(3L, iterator.next().getSequence());
        ((AutoCloseable) iterator).close();

        verify(stream).close();
        assertFalse(iterator.hasNext());
    }

    private void head(long sequence) {
        when(channel.head()).thenReturn(CompletableFuture.completedFuture(
                GetHeadResponse.newBuilder().setSequence(sequence).build()));
    }

    private static StreamEventsResponse response(long sequence) {
        return StreamEventsResponse.newBuilder()
                                   .setEvent(SequencedEvent.newBuilder().setSequence(sequence))
                                   .build();
    }

    private static List<Long> sequences(Iterable<SequencedEvent> events) {
        List<Long> sequences = new ArrayList<>();
        events.forEach(event -> sequences.add(event.getSequence()));
        return sequences;
    }
}
