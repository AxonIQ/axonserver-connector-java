/*
 * Copyright (c) 2020-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.axonserver.connector.event.transformation.dcb.impl.grpc;

import io.axoniq.axonserver.connector.event.transformation.dcb.impl.DcbEventTransformationService.TransformationStream;
import io.axoniq.axonserver.connector.event.transformation.impl.TransformationStreamCompletedException;
import io.axoniq.axonserver.connector.event.transformation.impl.grpc.NonTransientException;
import io.axoniq.axonserver.connector.impl.StreamClosedException;
import io.axoniq.axonserver.grpc.event.dcb.DeletedEvent;
import io.axoniq.axonserver.grpc.event.dcb.Event;
import io.axoniq.axonserver.grpc.event.dcb.TransformRequest;
import io.axoniq.axonserver.grpc.event.dcb.TransformRequestAck;
import io.axoniq.axonserver.grpc.event.dcb.TransformationId;
import io.axoniq.axonserver.grpc.event.dcb.TransformedEvent;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * {@link TransformationStream} on top of the {@code TransformEvents} RPC of the {@code DcbEventTransformationService}.
 * Each request is tracked until Axon Server acknowledges its transformation sequence.
 *
 * @author Marc Gathier
 * @since 2026.2.0
 */
public class GrpcDcbTransformationStream implements TransformationStream {

    private static final Logger logger = LoggerFactory.getLogger(GrpcDcbTransformationStream.class);

    private final TransformationId transformationId;
    private final Map<Long, CompletableFuture<Void>> pendingRequests = new ConcurrentHashMap<>();
    private final AtomicReference<Consumer<Throwable>> onCompletedByServer = new AtomicReference<>(error -> {
    });
    private final AtomicReference<Throwable> closed = new AtomicReference<>();
    private final AtomicBoolean completedByClient = new AtomicBoolean();
    private final StreamObserver<TransformRequest> requestStream;

    /**
     * Constructs a {@link GrpcDcbTransformationStream} and opens the underlying call.
     *
     * @param transformationId the identifier of the transformation to register actions in
     * @param streamOpener     opens the call, given the observer for the acknowledgements, and returns the observer
     *                         to send requests to
     */
    public GrpcDcbTransformationStream(
            String transformationId,
            Function<StreamObserver<TransformRequestAck>, StreamObserver<TransformRequest>> streamOpener
    ) {
        this.transformationId = TransformationId.newBuilder().setId(transformationId).build();
        this.requestStream = streamOpener.apply(new AckObserver());
    }

    @Override
    public CompletableFuture<Void> deleteEvent(long eventSequence, long transformationSequence) {
        logger.trace("Sending delete of event {} to Axon Server.", eventSequence);
        return send(TransformRequest.newBuilder()
                                    .setTransformationId(transformationId)
                                    .setSequence(transformationSequence)
                                    .setDeleteEvent(DeletedEvent.newBuilder().setToken(eventSequence))
                                    .build());
    }

    @Override
    public CompletableFuture<Void> replaceEvent(long eventSequence, Event replacement, long transformationSequence) {
        logger.trace("Sending replacement of event {} to Axon Server.", eventSequence);
        return send(TransformRequest.newBuilder()
                                    .setTransformationId(transformationId)
                                    .setSequence(transformationSequence)
                                    .setReplaceEvent(TransformedEvent.newBuilder()
                                                                     .setToken(eventSequence)
                                                                     .setEvent(replacement))
                                    .build());
    }

    private CompletableFuture<Void> send(TransformRequest request) {
        checkOpen();
        CompletableFuture<Void> result = new CompletableFuture<>();
        pendingRequests.put(request.getSequence(), result);
        try {
            synchronized (requestStream) {
                requestStream.onNext(request);
            }
        } catch (RuntimeException e) {
            pendingRequests.remove(request.getSequence());
            result.completeExceptionally(e);
        }
        return result;
    }

    private void checkOpen() {
        Throwable cause = closed.get();
        if (cause != null) {
            throw new StreamClosedException(cause);
        }
    }

    @Override
    public void complete() {
        if (completedByClient.compareAndSet(false, true)) {
            closed.compareAndSet(null, new TransformationStreamCompletedException("Completed by the client"));
            synchronized (requestStream) {
                requestStream.onCompleted();
            }
        }
    }

    @Override
    public void cancel(Throwable cause) {
        if (completedByClient.compareAndSet(false, true)) {
            closed.compareAndSet(null, cause);
            failPending(cause);
            synchronized (requestStream) {
                requestStream.onError(cause);
            }
        }
    }

    @Override
    public void onCompletedByServer(Consumer<Throwable> onCompleted) {
        onCompletedByServer.set(onCompleted);
    }

    private void closedByServer(Throwable error) {
        closed.compareAndSet(null, error);
        failPending(error);
        onCompletedByServer.get().accept(error);
    }

    private void failPending(Throwable error) {
        pendingRequests.keySet().forEach(sequence -> {
            CompletableFuture<Void> pending = pendingRequests.remove(sequence);
            if (pending != null) {
                pending.completeExceptionally(error);
            }
        });
    }

    private class AckObserver implements StreamObserver<TransformRequestAck> {

        @Override
        public void onNext(TransformRequestAck ack) {
            logger.trace("Acknowledgement received for transformation sequence {}.", ack.getSequence());
            CompletableFuture<Void> pending = pendingRequests.remove(ack.getSequence());
            if (pending != null) {
                pending.complete(null);
            }
        }

        @Override
        public void onError(Throwable t) {
            if (completedByClient.get() && pendingRequests.isEmpty()) {
                logger.debug("Transformation stream closed by server after client completed it.", t);
            } else {
                logger.warn("Transformation stream failed by server.", t);
            }
            closedByServer(t);
        }

        @Override
        public void onCompleted() {
            if (completedByClient.get() && pendingRequests.isEmpty()) {
                logger.trace("Transformation stream completed.");
                return;
            }
            String message = "The server unexpectedly completed the transformation stream";
            logger.warn(message);
            closedByServer(new NonTransientException(message));
        }
    }
}
