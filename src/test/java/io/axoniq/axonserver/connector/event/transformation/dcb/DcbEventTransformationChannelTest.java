/*
 * Copyright (c) 2020-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.axonserver.connector.event.transformation.dcb;

import com.google.protobuf.ByteString;
import io.axoniq.axonserver.connector.event.transformation.EventTransformation;
import io.axoniq.axonserver.connector.event.transformation.dcb.event.DcbEventSources;
import io.axoniq.axonserver.connector.event.transformation.dcb.impl.DcbEventTransformationChannelImpl;
import io.axoniq.axonserver.connector.event.transformation.dcb.impl.DcbEventTransformationService;
import io.axoniq.axonserver.connector.event.transformation.dcb.impl.grpc.GrpcDcbTransformationStream;
import io.axoniq.axonserver.grpc.event.dcb.Event;
import io.axoniq.axonserver.grpc.event.dcb.SequencedEvent;
import io.axoniq.axonserver.grpc.event.dcb.TransformRequest;
import io.axoniq.axonserver.grpc.event.dcb.TransformRequestAck;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.*;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

import static io.axoniq.axonserver.connector.event.transformation.EventTransformation.State.ACTIVE;
import static io.axoniq.axonserver.connector.event.transformation.EventTransformation.State.APPLIED;
import static io.axoniq.axonserver.connector.event.transformation.EventTransformation.State.APPLYING;
import static io.axoniq.axonserver.connector.event.transformation.EventTransformation.State.CANCELLED;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests the DCB event transformation client against a fake Axon Server behind the {@code TransformEvents} stream.
 */
class DcbEventTransformationChannelTest {

    private FakeServer server;
    private FakeService service;
    private DcbEventTransformationChannel testSubject;

    @BeforeEach
    void setUp() {
        server = new FakeServer();
        service = new FakeService(server);
        testSubject = new DcbEventTransformationChannelImpl(service);
    }

    @Test
    void transformSendsActionsWithConsecutiveSequencesAndAppliesWithLastSequence() throws Exception {
        EventTransformation result = testSubject.transform("my transformation", appender -> {
            appender.deleteEvent(10);
            appender.replaceEvent(11, event("replacement"));
        }).get(1, TimeUnit.SECONDS);

        assertEquals("my transformation", service.description);
        assertEquals(2, server.received.size());

        TransformRequest delete = server.received.get(0);
        assertEquals(FakeService.ID, delete.getTransformationId().getId());
        assertEquals(0, delete.getSequence());
        assertEquals(10, delete.getDeleteEvent().getToken());

        TransformRequest replace = server.received.get(1);
        assertEquals(1, replace.getSequence());
        assertEquals(11, replace.getReplaceEvent().getToken());
        assertEquals("replacement", replace.getReplaceEvent().getEvent().getName());

        assertTrue(server.clientCompleted, "client should complete the stream once all actions are acknowledged");
        assertEquals(1L, service.appliedWithSequence);
        assertEquals(APPLYING, result.state());
    }

    @Test
    void activeTransformationContinuesFromItsLastSequence() throws Exception {
        service.transformations.add(transformation("old", APPLIED, 3));
        service.transformations.add(transformation(FakeService.ID, ACTIVE, 5));

        testSubject.activeTransformation()
                   .thenCompose(active -> active.transform(appender -> appender.deleteEvent(42)))
                   .thenCompose(DcbActiveTransformation::startApplying)
                   .get(1, TimeUnit.SECONDS);

        assertEquals(6, server.received.get(0).getSequence());
        assertEquals(6L, service.appliedWithSequence);
    }

    @Test
    void transformWithoutActionsOnExistingTransformationCompletes() throws Exception {
        service.transformations.add(transformation(FakeService.ID, ACTIVE, 5));

        testSubject.activeTransformation()
                   .thenCompose(active -> active.transform(appender -> {
                   }))
                   .thenCompose(DcbActiveTransformation::startApplying)
                   .get(1, TimeUnit.SECONDS);

        assertTrue(server.received.isEmpty());
        assertEquals(5L, service.appliedWithSequence);
    }

    @Test
    void activeTransformationFailsWhenThereIsNone() {
        service.transformations.add(transformation("old", CANCELLED, 3));

        ExecutionException e = assertThrows(ExecutionException.class,
                                            () -> testSubject.activeTransformation().get(1, TimeUnit.SECONDS));
        assertInstanceOf(IllegalStateException.class, e.getCause());
    }

    @Test
    void transformCompletesOnlyAfterAllActionsAreAcknowledged() throws Exception {
        server.autoAck = false;

        CompletableFuture<DcbActiveTransformation> result =
                testSubject.newTransformation("manual acks")
                           .thenCompose(active -> active.transform(appender -> {
                               appender.deleteEvent(1);
                               appender.deleteEvent(2);
                           }));

        server.ack(1);
        assertFalse(result.isDone());
        assertFalse(server.clientCompleted);

        server.ack(0);
        result.get(1, TimeUnit.SECONDS);
        assertTrue(server.clientCompleted);
    }

    @Test
    void serverErrorFailsTransformAndRejectsFurtherActions() {
        server.autoAck = false;
        List<DcbAppender> appenders = new ArrayList<>();

        CompletableFuture<DcbActiveTransformation> result =
                testSubject.newTransformation("failing")
                           .thenCompose(active -> active.transform(appender -> {
                               appenders.add(appender);
                               appender.deleteEvent(1);
                           }));
        server.acks.onError(Status.INVALID_ARGUMENT.withDescription("bad sequence").asRuntimeException());

        ExecutionException e = assertThrows(ExecutionException.class, () -> result.get(1, TimeUnit.SECONDS));
        assertTrue(e.getCause().getMessage().contains("bad sequence"));
        assertThrows(RuntimeException.class, () -> appenders.get(0).deleteEvent(2));
    }

    @Test
    void unexpectedServerCompletionFailsTransform() {
        server.autoAck = false;

        CompletableFuture<DcbActiveTransformation> result =
                testSubject.newTransformation("completed early")
                           .thenCompose(active -> active.transform(appender -> appender.deleteEvent(1)));
        server.acks.onCompleted();

        assertThrows(ExecutionException.class, () -> result.get(1, TimeUnit.SECONDS));
    }

    @Test
    void transformerExceptionCancelsTheStream() {
        IllegalArgumentException failure = new IllegalArgumentException("transformer failed");

        CompletableFuture<DcbActiveTransformation> result =
                testSubject.newTransformation("throwing")
                           .thenCompose(active -> active.transform(appender -> {
                               appender.deleteEvent(1);
                               throw failure;
                           }));

        ExecutionException e = assertThrows(ExecutionException.class, () -> result.get(1, TimeUnit.SECONDS));
        assertSame(failure, e.getCause());
        assertSame(failure, server.clientError);
        assertFalse(server.clientCompleted);
    }

    @Test
    void cancelRequestsCancellationOfTheTransformation() throws Exception {
        EventTransformation result = testSubject.newTransformation("to cancel")
                                                .thenCompose(DcbActiveTransformation::cancel)
                                                .get(1, TimeUnit.SECONDS);

        assertTrue(service.cancelled);
        assertEquals(CANCELLED, result.state());
    }

    @Test
    void eventSourcesTransformOnlyTheFilteredEvents() throws Exception {
        List<SequencedEvent> events = LongStream.range(0, 6)
                                                .mapToObj(seq -> SequencedEvent.newBuilder()
                                                                               .setSequence(seq)
                                                                               .setEvent(event("event-" + seq))
                                                                               .build())
                                                .collect(Collectors.toList());

        DcbEventSources.fromIterable(events)
                       .filter(e -> e.getSequence() % 2 == 0)
                       .transform("delete even", (event, appender) -> appender.deleteEvent(event.getSequence()))
                       .execute(() -> testSubject)
                       .get(1, TimeUnit.SECONDS);

        assertEquals(List.of(0L, 2L, 4L),
                     server.received.stream()
                                    .map(r -> r.getDeleteEvent().getToken())
                                    .collect(Collectors.toList()));
        assertEquals(2L, service.appliedWithSequence);
    }

    @Test
    void failureToSendAnActionFailsTransformInsteadOfWaitingForItsAcknowledgement() {
        server.failOnNext = true;

        CompletableFuture<DcbActiveTransformation> result =
                testSubject.newTransformation("send fails")
                           .thenCompose(active -> active.transform(appender -> appender.deleteEvent(1)));

        ExecutionException e = assertThrows(ExecutionException.class, () -> result.get(1, TimeUnit.SECONDS));
        assertEquals("send failed", e.getCause().getMessage());
        assertFalse(server.clientCompleted);
    }

    @Test
    void eventSourcesCloseTheIteratorWhenTheTransformerFails() {
        CloseableIterator iterator = new CloseableIterator(LongStream.range(0, 6)
                                                                     .mapToObj(this::sequencedEvent)
                                                                     .iterator());

        CompletableFuture<EventTransformation> result =
                DcbEventSources.fromIterable(() -> iterator)
                               .filter(e -> true)
                               .transform("throwing", (event, appender) -> {
                                   if (event.getSequence() == 2) {
                                       throw new IllegalStateException("transformer failed");
                                   }
                                   appender.deleteEvent(event.getSequence());
                               })
                               .execute(() -> testSubject);

        ExecutionException e = assertThrows(ExecutionException.class, () -> result.get(1, TimeUnit.SECONDS));
        assertEquals("transformer failed", e.getCause().getMessage());
        assertTrue(iterator.closed, "iterator should be closed when the transformer fails");
        assertNull(service.appliedWithSequence);
    }

    @Test
    void eventSourcesTransformOnADedicatedThread() throws Exception {
        List<String> threads = new CopyOnWriteArrayList<>();

        DcbEventSources.fromIterable(List.of(sequencedEvent(0)))
                       .transform("record thread", (event, appender) -> {
                           threads.add(Thread.currentThread().getName());
                           appender.deleteEvent(event.getSequence());
                       })
                       .execute(() -> testSubject)
                       .get(1, TimeUnit.SECONDS);

        assertEquals(1, threads.size());
        assertTrue(threads.get(0).startsWith("DcbEventTransformer-"), threads.get(0));
    }

    private SequencedEvent sequencedEvent(long sequence) {
        return SequencedEvent.newBuilder()
                             .setSequence(sequence)
                             .setEvent(event("event-" + sequence))
                             .build();
    }

    private static class CloseableIterator implements Iterator<SequencedEvent>, AutoCloseable {

        private final Iterator<SequencedEvent> delegate;
        private volatile boolean closed;

        private CloseableIterator(Iterator<SequencedEvent> delegate) {
            this.delegate = delegate;
        }

        @Override
        public boolean hasNext() {
            return delegate.hasNext();
        }

        @Override
        public SequencedEvent next() {
            return delegate.next();
        }

        @Override
        public void close() {
            closed = true;
        }
    }

    private static Event event(String name) {
        return Event.newBuilder()
                    .setIdentifier(name)
                    .setName(name)
                    .setPayload(ByteString.copyFromUtf8(name))
                    .build();
    }

    private static EventTransformation transformation(String id, EventTransformation.State state, long sequence) {
        return new EventTransformation() {
            @Override
            public String id() {
                return id;
            }

            @Override
            public String description() {
                return "description of " + id;
            }

            @Override
            public Long lastSequence() {
                return sequence;
            }

            @Override
            public State state() {
                return state;
            }
        };
    }

    /**
     * The server side of the {@code TransformEvents} stream.
     */
    private static class FakeServer {

        private final List<TransformRequest> received = new CopyOnWriteArrayList<>();
        private volatile boolean autoAck = true;
        private volatile boolean failOnNext;
        private volatile boolean clientCompleted;
        private volatile Throwable clientError;
        private StreamObserver<TransformRequestAck> acks;

        StreamObserver<TransformRequest> open(StreamObserver<TransformRequestAck> acks) {
            this.acks = acks;
            return new StreamObserver<>() {
                @Override
                public void onNext(TransformRequest request) {
                    if (failOnNext) {
                        throw new IllegalStateException("send failed");
                    }
                    received.add(request);
                    if (autoAck) {
                        ack(request.getSequence());
                    }
                }

                @Override
                public void onError(Throwable t) {
                    clientError = t;
                }

                @Override
                public void onCompleted() {
                    clientCompleted = true;
                    acks.onCompleted();
                }
            };
        }

        void ack(long sequence) {
            acks.onNext(TransformRequestAck.newBuilder().setSequence(sequence).build());
        }
    }

    private static class FakeService implements DcbEventTransformationService {

        static final String ID = "transformation-1";

        private final FakeServer server;
        private final List<EventTransformation> transformations = new ArrayList<>();
        private String description;
        private Long appliedWithSequence;
        private boolean cancelled;

        FakeService(FakeServer server) {
            this.server = server;
        }

        @Override
        public CompletableFuture<Iterable<EventTransformation>> transformations() {
            return CompletableFuture.completedFuture(transformations);
        }

        @Override
        public CompletableFuture<EventTransformation> transformationById(String id) {
            EventTransformation.State state = cancelled ? CANCELLED : APPLYING;
            return CompletableFuture.completedFuture(transformation(id, state, appliedWithSequence == null
                    ? -1 : appliedWithSequence));
        }

        @Override
        public CompletableFuture<String> newTransformation(String description) {
            this.description = description;
            return CompletableFuture.completedFuture(ID);
        }

        @Override
        public TransformationStream transformationStream(String transformationId) {
            return new GrpcDcbTransformationStream(transformationId, server::open);
        }

        @Override
        public CompletableFuture<Void> startApplying(String transformationId, long sequence) {
            this.appliedWithSequence = sequence;
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> cancel(String transformationId) {
            this.cancelled = true;
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> startCompacting() {
            return CompletableFuture.completedFuture(null);
        }
    }
}
