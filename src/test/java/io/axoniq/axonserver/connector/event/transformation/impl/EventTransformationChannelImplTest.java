/*
 * Copyright (c) 2020-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.axonserver.connector.event.transformation.impl;

import com.google.protobuf.ByteString;
import io.axoniq.axonserver.connector.event.transformation.ActiveTransformation;
import io.axoniq.axonserver.connector.event.transformation.Appender;
import io.axoniq.axonserver.connector.event.transformation.EventTransformation;
import io.axoniq.axonserver.connector.event.transformation.impl.grpc.GrpcTransformationStream;
import io.axoniq.axonserver.grpc.SerializedObject;
import io.axoniq.axonserver.grpc.event.Event;
import io.axoniq.axonserver.grpc.event.TransformRequest;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static io.axoniq.axonserver.connector.event.transformation.EventTransformation.State.ACTIVE;
import static io.axoniq.axonserver.connector.event.transformation.EventTransformation.State.APPLYING;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests the event transformation client against a fake Axon Server behind the {@code TransformEvents} stream.
 */
class EventTransformationChannelImplTest {

    private FakeServer server;
    private FakeService service;
    private EventTransformationChannelImpl testSubject;

    @BeforeEach
    void setUp() {
        server = new FakeServer();
        service = new FakeService(server);
        testSubject = new EventTransformationChannelImpl(null, null, null, service);
    }

    @Test
    void transformCompletesTheStreamOnceAllActionsAreAcknowledged() throws Exception {
        EventTransformation result = testSubject.transform("my transformation", appender -> {
            appender.deleteEvent(10);
            appender.replaceEvent(11, event("replacement"));
        }).get(1, TimeUnit.SECONDS);

        assertEquals(2, server.received.size());
        assertEquals(0, server.received.get(0).getSequence());
        assertEquals(10, server.received.get(0).getDeleteEvent().getToken());
        assertEquals(1, server.received.get(1).getSequence());
        assertEquals(11, server.received.get(1).getReplaceEvent().getToken());
        assertTrue(server.clientCompleted, "client should complete the stream");
        assertEquals(1L, service.appliedWithSequence);
        assertEquals(APPLYING, result.state());
    }

    @Test
    void transformWithoutActionsOnExistingTransformationCompletes() throws Exception {
        service.transformations.add(transformation(ACTIVE, 5));

        testSubject.activeTransformation()
                   .thenCompose(active -> active.transform(appender -> {
                   }))
                   .thenCompose(ActiveTransformation::startApplying)
                   .get(1, TimeUnit.SECONDS);

        assertTrue(server.received.isEmpty());
        assertTrue(server.clientCompleted);
        assertEquals(5L, service.appliedWithSequence);
    }

    @Test
    void activeTransformationContinuesFromItsLastSequence() throws Exception {
        service.transformations.add(transformation(ACTIVE, 5));

        testSubject.activeTransformation()
                   .thenCompose(active -> active.transform(appender -> appender.deleteEvent(42)))
                   .thenCompose(ActiveTransformation::startApplying)
                   .get(1, TimeUnit.SECONDS);

        assertEquals(6, server.received.get(0).getSequence());
        assertEquals(6L, service.appliedWithSequence);
    }

    @Test
    void transformWaitsForEveryAcknowledgement() throws Exception {
        server.autoAck = false;

        CompletableFuture<ActiveTransformation> result =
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
        List<Appender> appenders = new ArrayList<>();

        CompletableFuture<ActiveTransformation> result =
                testSubject.newTransformation("failing")
                           .thenCompose(active -> active.transform(appender -> {
                               appenders.add(appender);
                               appender.deleteEvent(1);
                           }));
        server.fail(Status.INVALID_ARGUMENT.withDescription("bad sequence").asRuntimeException());

        ExecutionException e = assertThrows(ExecutionException.class, () -> result.get(1, TimeUnit.SECONDS));
        assertTrue(e.getCause().getMessage().contains("bad sequence"));
        assertThrows(RuntimeException.class, () -> appenders.get(0).deleteEvent(2));
        assertThrows(RuntimeException.class, () -> appenders.get(0).replaceEvent(2, event("too late")));
    }

    @Test
    void replaceEventOnClosedStreamIsRejected() {
        GrpcTransformationStream stream = (GrpcTransformationStream) service.transformationStream("id");
        server.fail(Status.UNAVAILABLE.asRuntimeException());

        assertThrows(RuntimeException.class, () -> stream.replaceEvent(1, event("too late"), 0));
        assertEquals(0, server.received.size());
    }

    @Test
    void unexpectedServerCompletionFailsTransform() {
        server.autoAck = false;

        CompletableFuture<ActiveTransformation> result =
                testSubject.newTransformation("completed early")
                           .thenCompose(active -> active.transform(appender -> appender.deleteEvent(1)));
        server.completeStream();

        assertThrows(ExecutionException.class, () -> result.get(1, TimeUnit.SECONDS));
    }

    @Test
    void transformerExceptionCancelsTheStream() {
        IllegalArgumentException failure = new IllegalArgumentException("transformer failed");

        CompletableFuture<ActiveTransformation> result =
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

    private static Event event(String payload) {
        return Event.newBuilder()
                    .setPayload(SerializedObject.newBuilder().setData(ByteString.copyFromUtf8(payload)))
                    .build();
    }

    private static EventTransformation transformation(EventTransformation.State state, long sequence) {
        return new EventTransformation() {
            @Override
            public String id() {
                return FakeService.ID;
            }

            @Override
            public String description() {
                return "description";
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
     * The server side of the {@code TransformEvents} stream. Like Axon Server, it completes the stream once the client
     * has completed it.
     */
    private static class FakeServer {

        private final List<TransformRequest> received = new CopyOnWriteArrayList<>();
        private volatile boolean autoAck = true;
        private volatile boolean clientCompleted;
        private volatile Throwable clientError;
        private Consumer<Long> ackListener;
        private Consumer<Throwable> closeListener;

        GrpcTransformationStream open(String transformationId) {
            StreamObserver<TransformRequest> requests = new StreamObserver<>() {
                @Override
                public void onNext(TransformRequest request) {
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
                    completeStream();
                }
            };
            return new GrpcTransformationStream(transformationId,
                                                requests,
                                                listener -> ackListener = listener,
                                                listener -> closeListener = listener);
        }

        void ack(long sequence) {
            ackListener.accept(sequence);
        }

        void fail(Throwable error) {
            closeListener.accept(error);
        }

        void completeStream() {
            closeListener.accept(null);
        }
    }

    private static class FakeService implements EventTransformationService {

        static final String ID = "transformation-1";

        private final FakeServer server;
        private final List<EventTransformation> transformations = new ArrayList<>();
        private Long appliedWithSequence;

        FakeService(FakeServer server) {
            this.server = server;
        }

        @Override
        public CompletableFuture<Iterable<EventTransformation>> transformations() {
            return CompletableFuture.completedFuture(transformations);
        }

        @Override
        public CompletableFuture<EventTransformation> transformationById(String id) {
            return CompletableFuture.completedFuture(transformation(APPLYING, appliedWithSequence));
        }

        @Override
        public CompletableFuture<String> newTransformation(String description) {
            return CompletableFuture.completedFuture(ID);
        }

        @Override
        public TransformationStream transformationStream(String transformationId) {
            return server.open(transformationId);
        }

        @Override
        public CompletableFuture<Void> startApplying(String transformationId, Long sequence) {
            this.appliedWithSequence = sequence;
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> cancel(String transformationId) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> startCompacting() {
            return CompletableFuture.completedFuture(null);
        }
    }
}
