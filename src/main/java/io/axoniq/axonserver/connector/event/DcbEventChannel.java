/*
 * Copyright (c) 2020-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.axonserver.connector.event;

import io.axoniq.axonserver.connector.ResultStream;
import io.axoniq.axonserver.connector.event.transformation.dcb.DcbEventTransformationChannel;
import io.axoniq.axonserver.grpc.InstructionAck;
import io.axoniq.axonserver.grpc.event.dcb.AddTagsResponse;
import io.axoniq.axonserver.grpc.event.dcb.AppendEventsResponse;
import io.axoniq.axonserver.grpc.event.dcb.ConsistencyCondition;
import io.axoniq.axonserver.grpc.event.dcb.Event;
import io.axoniq.axonserver.grpc.event.dcb.GetHeadResponse;
import io.axoniq.axonserver.grpc.event.dcb.GetSequenceAtResponse;
import io.axoniq.axonserver.grpc.event.dcb.GetTagsResponse;
import io.axoniq.axonserver.grpc.event.dcb.GetTailResponse;
import io.axoniq.axonserver.grpc.event.dcb.RemoveTagsResponse;
import io.axoniq.axonserver.grpc.event.dcb.SnapshottedSourceEventsResponse;
import io.axoniq.axonserver.grpc.event.dcb.SnapshottedSourceRequest;
import io.axoniq.axonserver.grpc.event.dcb.SourceWithSnapshotRequest;
import io.axoniq.axonserver.grpc.event.dcb.SourceWithSnapshotResponse;
import io.axoniq.axonserver.grpc.event.dcb.SourceEventsRequest;
import io.axoniq.axonserver.grpc.event.dcb.SourceEventsResponse;
import io.axoniq.axonserver.grpc.event.dcb.StreamEventsRequest;
import io.axoniq.axonserver.grpc.event.dcb.StreamEventsResponse;
import io.axoniq.axonserver.grpc.event.dcb.Tag;
import io.axoniq.axonserver.grpc.event.dcb.TaggedEvent;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.CompletableFuture;
import javax.annotation.Nullable;

/**
 * Communication channel for Event related interaction with Axon Server based on the Dynamic Consistency Boundaries
 * concept.
 *
 * @author Milan Savic
 * @since 2025.1.0
 */
public interface DcbEventChannel {

    /**
     * Starts a new transaction to unconditionally append events.
     *
     * @return the transaction reference onto which to register events to append
     */
    AppendEventsTransaction startTransaction();

    /**
     * Starts a new transaction to conditionally append events.
     *
     * @param condition the Consistency Condition used to validate the Transaction. Axon Server will validate this
     *                  condition against the  Event Store and based on the validation outcome will accept or reject the
     *                  transaction.
     * @return the transaction reference onto which to register events to append
     */
    AppendEventsTransaction startTransaction(ConsistencyCondition condition);


    /**
     * Appends a {@code Collection} of {@code taggedEvents} and returns the completableFuture which contains the
     * {@code AppendEventsResponse} when awaited.
     *
     * @param taggedEvents the collection of events to be appended
     * @return the future that completes once the Axon Server commits this Transaction, containing the append events
     * response as a result.
     */
    default CompletableFuture<AppendEventsResponse> append(Collection<TaggedEvent> taggedEvents) {
        if (taggedEvents == null || taggedEvents.isEmpty()) {
            return noEmptyEvents();
        }
        return this.startTransaction()
                   .appendAll(taggedEvents)
                   .commit();
    }

    /**
     * Appends a {@code Collection} of {@code taggedEvents} with {@code ConsistencyCondition} and returns the
     * completableFuture which contains the {@code AppendEventsResponse} when awaited.
     *
     * @param taggedEvents the collection of events to be appended
     * @param condition    the Consistency Condition used to validate the Transaction. Axon Server will validate this
     *                     condition against the  Event Store and based on the validation outcome will accept or reject
     *                     the transaction.
     * @return the future that completes once the Axon Server commits this Transaction, containing the append events
     * response as a result.
     */
    default CompletableFuture<AppendEventsResponse> append(Collection<TaggedEvent> taggedEvents,
                                                           ConsistencyCondition condition) {
        if (taggedEvents == null || taggedEvents.isEmpty()) {
            return noEmptyEvents();
        }
        return this.startTransaction(condition)
                   .appendAll(taggedEvents)
                   .commit();
    }

    /**
     * Appends variable number of {@code taggedEvents} with {@code ConsistencyCondition} and returns the
     * completableFuture which contains the {@code AppendEventsResponse} when awaited.
     *
     * @param taggedEvents the 1..n of events to be appended
     * @param condition    the Consistency Condition used to validate the Transaction. Axon Server will validate this
     *                     condition against the  Event Store and based on the validation outcome will accept or reject
     *                     the transaction.
     * @return the future that completes once the Axon Server commits this Transaction, containing the append events
     * response as a result.
     */
    default CompletableFuture<AppendEventsResponse> append(ConsistencyCondition condition,
                                                           TaggedEvent... taggedEvents) {
        return this.append(Arrays.asList(taggedEvents), condition);
    }

    /**
     * Appends variable number of {@code taggedEvents} and returns the completableFuture which contains the
     * {@code AppendEventsResponse} when awaited.
     *
     * @param taggedEvents the 1..n of events to be appended
     * @return the future that completes once the Axon Server commits this Transaction, containing the append events
     * response as a result.
     */
    default CompletableFuture<AppendEventsResponse> append(TaggedEvent... taggedEvents) {
        return this.append(Arrays.asList(taggedEvents));
    }

    private static CompletableFuture<AppendEventsResponse> noEmptyEvents() {
        return CompletableFuture.failedFuture(new IllegalArgumentException("taggedEvents must not be null or empty"));
    }

    /**
     * Opens an infinite stream of events, for sequentially consuming events from Axon Server, using the given
     * {@code request} and keeping a local buffer of 64 events. When consuming 16 events, the client will request
     * additional events to keep the buffer filled.
     * <p>
     * The stream of events starts immediately upon the invocation of this method, making the first events available for
     * consumption as soon as they have arrived from Axon Server.
     * </p>
     *
     * @param request the request used to filter events
     * @return an infinite stream of events
     * @see #stream(StreamEventsRequest, int) to configure the buffer size
     */
    default ResultStream<StreamEventsResponse> stream(StreamEventsRequest request) {
        return stream(request, 64);
    }

    /**
     * Opens an infinite stream of events, for sequentially consuming events from Axon Server, using the given
     * {@code request} and keeping a local buffer of {@code bufferSize}. When consuming 1/8th of the buffer size (with a
     * minimum of 16), the client will request additional events to keep the buffer filled.
     * <p>
     * A value for {@code bufferSize} smaller than 64 events will result in a buffer of 64.
     * </p>
     * <p>
     * The stream of events starts immediately upon the invocation of this method, making the first events available for
     * consumption as soon as they have arrived from Axon Server.
     * </p>
     *
     * @param request    the request used to filter events
     * @param bufferSize the number of events to buffer locally
     * @return an infinite stream of events
     * @see #stream(StreamEventsRequest, int, int) to configure the refill frequency
     */
    default ResultStream<StreamEventsResponse> stream(StreamEventsRequest request, int bufferSize) {
        return stream(request, bufferSize, Math.max(bufferSize >> 3, 16));
    }

    /**
     * Opens an infinite stream of events, for sequentially consuming events from Axon Server, using the given
     * {@code request} and keeping a local buffer of {@code bufferSize}, which is refilled after consuming
     * {@code refillBatch} events.
     * <p>
     * A value for {@code bufferSize} smaller than 64 events will result in a buffer of 64. A value for
     * {@code refillBatch} smaller than 16 will result in a refill batch of 16. A value larger than the
     * {@code bufferSize} will be reduced to match the given {@code bufferSize}. While this will work, it is not
     * recommended. The {@code refillBatch} should be sufficiently small to allow for a constant flow of events to
     * consume.
     * </p>
     * <p>
     * The stream of events starts immediately upon the invocation of this method, making the first events available for
     * consumption as soon as they have arrived from Axon Server.
     * </p>
     *
     * @param request     the request used to filter events
     * @param bufferSize  the number of events to buffer locally
     * @param refillBatch the number of events to be consumed prior to refilling the buffer
     * @return an infinite stream of events
     */
    ResultStream<StreamEventsResponse> stream(StreamEventsRequest request, int bufferSize, int refillBatch);

    /**
     * Provides a finite stream of events used to eventsource a model.
     *
     * @param request the query used to filter out events for sourcing
     * @return the response containing events to source a model and a consistency marker to be used when trying to
     * append new events to the event store
     */
    ResultStream<SourceEventsResponse> source(SourceEventsRequest request);

    /**
     * Provides a finite stream of events used to source a model, optionally preceded by the latest snapshot stored
     * under the snapshot key in the given {@code request}.
     *
     * @param request the query used to filter events for sourcing and identify the snapshot to prefix the stream with
     * @return the response containing an optional snapshot, events to source a model, and a consistency marker to be
     * used when trying to append new events to the event store
     * @deprecated superseded by {@link #sourceWithSnapshot(SourceWithSnapshotRequest)}. Axon Server no longer
     * implements the RPC behind this method and answers it with {@code UNIMPLEMENTED}; it resumed sourcing one past
     * the snapshot's sequence, skipping any event at that sequence, and so could not be corrected in place.
     */
    @Deprecated
    ResultStream<SnapshottedSourceEventsResponse> source(SnapshottedSourceRequest request);

    /**
     * Provides a finite stream of events used to source a model, optionally preceded by the latest snapshot stored
     * under one of the snapshot queries in the given {@code request}. Queries are tried strictly in order, and
     * the first snapshot found is emitted first, followed by the events with a sequence greater than or equal to
     * that snapshot's sequence. When no snapshot is found, this behaves like {@link #source(SourceEventsRequest)},
     * sourcing from the beginning.
     * <p>
     * Only an Axon Server node advertising {@code dcb:snapshot-aware-sourcing} provides this RPC.
     *
     * @param request the query used to filter events for sourcing and identify the snapshot to prefix the stream with
     * @return the response containing an optional snapshot, events to source a model, and a consistency marker to be
     * used when trying to append new events to the event store
     */
    ResultStream<SourceWithSnapshotResponse> sourceWithSnapshot(SourceWithSnapshotRequest request);

    /**
     * Provides tags for an event at the given global sequence.
     *
     * @param sequence the sequence of an event
     * @return the tags fo the event
     */
    CompletableFuture<GetTagsResponse> tagsFor(long sequence);

    /**
     * Assigns tags to the event identified by its sequence.
     *
     * @param sequence the sequence of an event
     * @param tags     the tags to add to the event
     * @return a CompletableFuture containing the response
     */
    CompletableFuture<AddTagsResponse> addTags(long sequence, Collection<Tag> tags);

    /**
     * Removes tags from the event identified by its sequence.
     *
     * @param sequence the sequence of an event
     * @param tags     the tags to remove from the event
     * @return a CompletableFuture containing the response
     */
    CompletableFuture<RemoveTagsResponse> removeTags(long sequence, Collection<Tag> tags);

    /**
     * Provides the head of the event store.
     *
     * @return the head of the event store
     */
    CompletableFuture<GetHeadResponse> head();

    /**
     * Provides the tail of the event store.
     *
     * @return the tail of the event store
     */
    CompletableFuture<GetTailResponse> tail();

    /**
     * Provides the sequence number of the event closest to the given timestamp. If the timestamp is before the first
     * event, returns the tail sequence. If the timestamp is after the last event, returns the head sequence.
     *
     * @param timestamp the timestamp containing the timestamp to find the sequence for
     * @return the sequence at the given timestamp
     */
    CompletableFuture<GetSequenceAtResponse> getSequenceAt(Instant timestamp);


    /**
     * Schedule the given {@code event} to be published after given {@code triggerDuration}. The returned value can be
     * used to cancel the schedule, or to reschedule the event to another time.
     *
     * @param triggerDuration the amount of time to wait to publish the event
     * @param event           the event to publish
     * @return a token used to cancel the schedule
     */
    default CompletableFuture<String> scheduleEvent(Duration triggerDuration, Event event) {
        return scheduleEvent(Instant.now().plus(triggerDuration), event);
    }

    /**
     * Schedule the given {@code event} to be published at given {@code scheduleTime}. The returned value can be used to
     * cancel the schedule, or to reschedule the event to another time.
     *
     * @param scheduleTime The scheduleTime at which to publish the event
     * @param event        The event to publish
     * @return a token used to cancel the schedule
     */
    CompletableFuture<String> scheduleEvent(Instant scheduleTime, Event event);

    /**
     * Cancels the scheduled publication of an event for which the given {@code scheduleToken} was returned.
     *
     * @param scheduleToken the token provided when scheduling the event to be cancelled
     * @return a future reference to the result of the instruction
     */
    CompletableFuture<InstructionAck> cancelSchedule(String scheduleToken);

    /**
     * Reschedules the scheduled event with the given {@code scheduleToken} and reschedule it
     * to be published after given {@code triggerDuration}. If no event is provided, the original event will be
     * rescheduled.
     *
     * @param scheduleToken   the token of the event to cancel
     * @param triggerDuration the point amount of time to wait to publish the event
     * @param event           an optional new event to publish
     * @return a future reference to the token for the new schedule
     */
    default CompletableFuture<String> reschedule(String scheduleToken, Duration triggerDuration, Event event) {
        return reschedule(scheduleToken, Instant.now().plus(triggerDuration), event);
    }

    /**
     * Reschedules the scheduled event with the given {@code scheduleToken} and reschedule it
     * to be published at given {@code scheduleTime}. If no event is provided, the original event will be
     * rescheduled.
     *
     * @param scheduleToken the token of the event to cancel
     * @param scheduleTime  the point in time to publish the event
     * @param event         an optional new event to publish
     * @return a future reference to the token for the new schedule
     */
    CompletableFuture<String> reschedule(String scheduleToken, Instant scheduleTime, @Nullable Event event);

    /**
     * Provides the channel to transform events in this event store: to replace or delete events, identified by their
     * sequence, and to compact the event store afterwards.
     *
     * @return the {@link DcbEventTransformationChannel} for this event store
     */
    DcbEventTransformationChannel eventTransformationChannel();

    /**
     * Provides operations to interact with a Transaction to append events and a condition onto the Event Store.
     */
    interface AppendEventsTransaction {

        /**
         * Appends this {@code taggedEvent} to this transaction.
         *
         * @param taggedEvent the event to be appended
         * @return this Transaction for fluency
         */
        AppendEventsTransaction append(TaggedEvent taggedEvent);

        /**
         * Appends all events from the collection of {@code taggedEvents} to this transaction
         *
         * @param taggedEvents the collection of events to be appended
         * @return this Transaction for fluency
         */
        default AppendEventsTransaction appendAll(Collection<TaggedEvent> taggedEvents) {
            taggedEvents.forEach(this::append);
            return this;
        }

        /**
         * Commits this Transaction.
         *
         * @return the future that completes once the Axon Server commits this Transaction, containing the append events
         * response as a result.
         */
        CompletableFuture<AppendEventsResponse> commit();

        /**
         * Rolls back the transaction.
         */
        void rollback();
    }
}
