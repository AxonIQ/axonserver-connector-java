/*
 * Copyright (c) 2020-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.axonserver.connector.event.transformation.dcb.impl.grpc;

import io.axoniq.axonserver.connector.AxonServerException;
import io.axoniq.axonserver.connector.ErrorCategory;
import io.axoniq.axonserver.connector.event.transformation.EventTransformation;
import io.axoniq.axonserver.connector.event.transformation.dcb.impl.DcbEventTransformationService;
import io.axoniq.axonserver.connector.impl.FutureListStreamObserver;
import io.axoniq.axonserver.connector.impl.FutureStreamObserver;
import io.axoniq.axonserver.grpc.event.dcb.ApplyTransformationRequest;
import io.axoniq.axonserver.grpc.event.dcb.CompactionRequest;
import io.axoniq.axonserver.grpc.event.dcb.DcbEventTransformationServiceGrpc;
import io.axoniq.axonserver.grpc.event.dcb.DcbEventTransformationServiceGrpc.DcbEventTransformationServiceStub;
import io.axoniq.axonserver.grpc.event.dcb.Empty;
import io.axoniq.axonserver.grpc.event.dcb.StartTransformationRequest;
import io.axoniq.axonserver.grpc.event.dcb.Transformation;
import io.axoniq.axonserver.grpc.event.dcb.TransformationId;
import io.grpc.Channel;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

/**
 * {@link DcbEventTransformationService} that calls the {@code DcbEventTransformationService} RPCs of Axon Server.
 *
 * @author Marc Gathier
 * @since 2026.2.0
 */
public class GrpcDcbEventTransformationService implements DcbEventTransformationService {

    private final DcbEventTransformationServiceStub stub;

    /**
     * Constructs a {@link GrpcDcbEventTransformationService} that sends its calls over the given {@code channel}.
     *
     * @param channel the channel to Axon Server
     */
    public GrpcDcbEventTransformationService(Channel channel) {
        this(DcbEventTransformationServiceGrpc.newStub(channel));
    }

    /**
     * Constructs a {@link GrpcDcbEventTransformationService} using the given {@code stub}.
     *
     * @param stub the stub used to call Axon Server
     */
    public GrpcDcbEventTransformationService(DcbEventTransformationServiceStub stub) {
        this.stub = stub;
    }

    @Override
    public CompletableFuture<Iterable<EventTransformation>> transformations() {
        FutureListStreamObserver<Transformation> responseObserver = new FutureListStreamObserver<>();
        stub.transformations(Empty.getDefaultInstance(), responseObserver);
        return responseObserver.thenApply(GrpcDcbEventTransformationService::toEventTransformations);
    }

    private static Iterable<EventTransformation> toEventTransformations(List<Transformation> transformations) {
        return transformations.stream()
                              .map(GrpcDcbEventTransformation::new)
                              .collect(Collectors.toList());
    }

    @Override
    public CompletableFuture<EventTransformation> transformationById(String id) {
        return transformations().thenApply(
                transformations -> StreamSupport.stream(transformations.spliterator(), false)
                                                .filter(t -> id.equals(t.id()))
                                                .findFirst()
                                                .orElseThrow(() -> new IllegalStateException(
                                                        "Transformation " + id + " not found")));
    }

    @Override
    public CompletableFuture<String> newTransformation(String description) {
        FutureStreamObserver<TransformationId> responseObserver = new FutureStreamObserver<>(new AxonServerException(
                ErrorCategory.OTHER,
                "An unknown error occurred while starting transformation. No response received from Server.",
                ""
        ));
        stub.startTransformation(StartTransformationRequest.newBuilder().setDescription(description).build(),
                                 responseObserver);
        return responseObserver.thenApply(TransformationId::getId);
    }

    @Override
    public TransformationStream transformationStream(String transformationId) {
        return new GrpcDcbTransformationStream(transformationId, stub::transformEvents);
    }

    @Override
    public CompletableFuture<Void> startApplying(String transformationId, long sequence) {
        FutureStreamObserver<Empty> responseObserver = new FutureStreamObserver<>(Empty.getDefaultInstance());
        stub.applyTransformation(ApplyTransformationRequest.newBuilder()
                                                           .setTransformationId(transformationId(transformationId))
                                                           .setLastSequence(sequence)
                                                           .build(),
                                 responseObserver);
        return responseObserver.thenAccept(empty -> {
        });
    }

    @Override
    public CompletableFuture<Void> cancel(String transformationId) {
        FutureStreamObserver<Empty> responseObserver = new FutureStreamObserver<>(Empty.getDefaultInstance());
        stub.cancelTransformation(transformationId(transformationId), responseObserver);
        return responseObserver.thenAccept(empty -> {
        });
    }

    @Override
    public CompletableFuture<Void> startCompacting() {
        FutureStreamObserver<Empty> responseObserver = new FutureStreamObserver<>(Empty.getDefaultInstance());
        stub.compact(CompactionRequest.getDefaultInstance(), responseObserver);
        return responseObserver.thenAccept(empty -> {
        });
    }

    private static TransformationId transformationId(String id) {
        return TransformationId.newBuilder().setId(id).build();
    }
}
