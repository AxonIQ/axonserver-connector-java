/*
 * Copyright (c) 2020-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.axonserver.connector.event.transformation.impl.grpc;

import io.axoniq.axonserver.connector.event.transformation.impl.EventTransformationService.TransformationStream;
import io.axoniq.axonserver.connector.impl.StreamClosedException;
import io.axoniq.axonserver.grpc.event.DeletedEvent;
import io.axoniq.axonserver.grpc.event.Event;
import io.axoniq.axonserver.grpc.event.TransformRequest;
import io.axoniq.axonserver.grpc.event.TransformationId;
import io.axoniq.axonserver.grpc.event.TransformedEvent;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import javax.annotation.Nonnull;

/**
 * @author Sara Pellegrini
 * @since 2023.0.0
 */
public class GrpcTransformationStream implements TransformationStream {

    private final Logger logger = LoggerFactory.getLogger(GrpcTransformationStream.class);
    private final String transformationId;
    private final Map<Long, CompletableFuture<Void>> pendingRequests = new ConcurrentHashMap<>();
    private final StreamObserver<TransformRequest> requestStreamObserver;
    private final AtomicReference<Consumer<Throwable>> onCompletedByServerListener = new AtomicReference<>();
    private final AtomicReference<Throwable> completed = new AtomicReference<>();
    private final AtomicBoolean completedByClient = new AtomicBoolean();

    /**
     * Constructs a {@link GrpcTransformationStream}.
     *
     * @param transformationId        the identifier of the transformation
     * @param requestStreamObserver   the observer to send the transformation requests to
     * @param ackListenerRegistration registers the listener for acknowledged transformation sequences
     * @param onCompleteRegistration  registers the listener for the server closing the stream, receiving the error
     *                                when the server failed the stream, or {@code null} when it completed it
     */
    public GrpcTransformationStream(String transformationId,
                                    StreamObserver<TransformRequest> requestStreamObserver,
                                    Consumer<Consumer<Long>> ackListenerRegistration,
                                    Consumer<Consumer<Throwable>> onCompleteRegistration) {
        this.transformationId = transformationId;
        this.requestStreamObserver = requestStreamObserver;
        ackListenerRegistration.accept(this::onTransformationActionAck);
        onCompleteRegistration.accept(this::completedByServer);
    }

    @Nonnull
    private static TransformedEvent transformedEvent(long token, Event event) {
        return TransformedEvent.newBuilder()
                               .setEvent(event)
                               .setToken(token)
                               .build();
    }

    @Override
    public CompletableFuture<Void> deleteEvent(long token, long sequence) {
        checkCompleted();
        CompletableFuture<Void> completableFuture = new CompletableFuture<>();
        pendingRequests.put(sequence, completableFuture);
        logger.trace("Sending delete event {} to Axon Server.", token);
        requestStreamObserver.onNext(TransformRequest.newBuilder()
                                                     .setTransformationId(transformationId())
                                                     .setSequence(sequence)
                                                     .setDeleteEvent(deleteEvent(token))
                                                     .build());
        return completableFuture;
    }

    private DeletedEvent deleteEvent(long token) {
        return DeletedEvent.newBuilder()
                           .setToken(token)
                           .build();
    }

    private void checkCompleted() {
        Throwable throwable = this.completed.get();
        if (throwable != null) {
            throw new StreamClosedException(throwable);
        }
    }

    @Override
    public CompletableFuture<Void> replaceEvent(long token, Event event, long sequence) {
        checkCompleted();
        CompletableFuture<Void> completableFuture = new CompletableFuture<>();
        pendingRequests.put(sequence, completableFuture);
        logger.trace("Sending replace event {} to Axon Server.", token);
        requestStreamObserver.onNext(TransformRequest.newBuilder()
                                                     .setTransformationId(transformationId())
                                                     .setSequence(sequence)
                                                     .setReplaceEvent(transformedEvent(token, event))
                                                     .build());
        return completableFuture;
    }

    @Nonnull
    private TransformationId transformationId() {
        return TransformationId.newBuilder()
                               .setId(transformationId)
                               .build();
    }

    @Override
    public void complete() {
        if (completedByClient.compareAndSet(false, true)) {
            completed.compareAndSet(null, new RuntimeException("Completed by the client"));
            requestStreamObserver.onCompleted();
        }
    }

    @Override
    public void cancel(Throwable cause) {
        if (completedByClient.compareAndSet(false, true)) {
            completed.compareAndSet(null, cause);
            completePending(cause);
            requestStreamObserver.onError(cause);
        }
    }

    @Override
    public void onCompletedByServer(Consumer<Throwable> onCompleted) {
        onCompletedByServerListener.set(onCompleted);
    }

    private void completedByServer(Throwable error) {
        boolean expected = completedByClient.get() && pendingRequests.isEmpty();
        if (error == null) {
            if (expected) {
                logger.trace("Transformation stream completed by server.");
                return;
            }
            String message = "The server unexpectedly completed the transformation stream";
            logger.warn(message);
            error = new NonTransientException(message);
        } else if (expected) {
            logger.debug("Transformation stream failed by server after the client completed it.", error);
        } else {
            logger.warn("Transformation stream failed by server.", error);
        }
        completed.compareAndSet(null, error);
        completePending(error);
        Consumer<Throwable> completedByServerCallback = onCompletedByServerListener.get();
        if (completedByServerCallback != null) {
            completedByServerCallback.accept(error);
        }
    }

    private void completePending(Throwable error) {
        pendingRequests.forEach((sequence, result) -> {
            result.completeExceptionally(error);
            pendingRequests.remove(sequence);
        });
    }

    private void onTransformationActionAck(long sequence) {
        logger.trace("Acknowledge received for transformation sequence {}. ", sequence);
        pendingRequests.computeIfPresent(sequence,
                                         (key, appendOperation) -> {
                                             appendOperation.complete(null);
                                             return null; //this removes the key from the map
                                         });
    }
}
