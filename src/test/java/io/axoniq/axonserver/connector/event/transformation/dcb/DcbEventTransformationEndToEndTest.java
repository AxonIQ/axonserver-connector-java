/*
 * Copyright (c) 2020-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.axonserver.connector.event.transformation.dcb;

import com.google.protobuf.ByteString;
import io.axoniq.axonserver.connector.AbstractAxonServerIntegrationTest;
import io.axoniq.axonserver.connector.AxonServerConnection;
import io.axoniq.axonserver.connector.AxonServerConnectionFactory;
import io.axoniq.axonserver.connector.event.DcbEventChannel;
import io.axoniq.axonserver.connector.event.transformation.EventTransformation;
import io.axoniq.axonserver.connector.event.transformation.dcb.event.DcbEventSources;
import io.axoniq.axonserver.connector.event.transformation.dcb.event.stream.SequenceRangeEvents;
import io.axoniq.axonserver.grpc.event.dcb.AppendEventsResponse;
import io.axoniq.axonserver.grpc.event.dcb.Event;
import io.axoniq.axonserver.grpc.event.dcb.SequencedEvent;
import io.axoniq.axonserver.grpc.event.dcb.TaggedEvent;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static io.axoniq.axonserver.connector.event.transformation.EventTransformation.State.APPLIED;
import static io.axoniq.axonserver.connector.event.transformation.EventTransformation.State.CANCELLED;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.*;

/**
 * End-to-end tests of event transformation on a DCB context. Skipped when the Axon Server under test does not
 * provide the {@code DcbEventTransformationService}.
 */
class DcbEventTransformationEndToEndTest extends AbstractAxonServerIntegrationTest {

    private static final int COUNT = 100;
    private static final String ORIGINAL_PREFIX = "event ";
    private static final String TRANSFORMED_PREFIX = "Transformed event ";
    private static final String DELETED_EVENT_NAME = "empty";

    private AxonServerConnectionFactory client;
    private AxonServerConnection connection;
    private long firstSequence;

    @Override
    protected boolean dcbContext() {
        return true;
    }

    @BeforeEach
    void setUp() throws Exception {
        client = AxonServerConnectionFactory.forClient("dcb-event-transformer")
                                            .connectTimeout(1500, MILLISECONDS)
                                            .reconnectInterval(500, MILLISECONDS)
                                            .routingServers(axonServerAddress)
                                            .build();
        connection = client.connect("default");
        assumeDcbTransformationSupported();
        firstSequence = appendEvents();
    }

    @AfterEach
    void tearDown() {
        connection.disconnect();
        client.shutdown();
    }

    @Test
    void deleteAll() throws Exception {
        EventTransformation transformation =
                transformationChannel().transform("Delete all", appender -> {
                    for (int i = 0; i < COUNT; i++) {
                        appender.deleteEvent(sequence(i));
                    }
                }).get(30, SECONDS);

        waitForTransformationState(transformation.id(), APPLIED);
        readEvents().forEach(this::assertEventDeleted);
    }

    @Test
    void replaceAll() throws Exception {
        EventTransformation transformation =
                transformationChannel().newTransformation("Replace all")
                                       .thenCompose(active -> active.transform(appender -> {
                                           for (int i = 0; i < COUNT; i++) {
                                               appender.replaceEvent(sequence(i), event(i, TRANSFORMED_PREFIX));
                                           }
                                       }))
                                       .thenCompose(DcbActiveTransformation::startApplying)
                                       .get(30, SECONDS);

        assertEquals(COUNT - 1, transformation.lastSequence());
        waitForTransformationState(transformation.id(), APPLIED);
        readEvents().forEach(this::assertEventTransformed);
    }

    @Test
    void transformInSeveralStepsOnTheActiveTransformation() throws Exception {
        int half = COUNT / 2;
        transformationChannel().newTransformation("Replace in two steps")
                               .thenCompose(active -> active.transform(appender -> {
                                   for (int i = 0; i < half; i++) {
                                       appender.replaceEvent(sequence(i), event(i, TRANSFORMED_PREFIX));
                                   }
                               }))
                               .get(30, SECONDS);

        EventTransformation transformation =
                transformationChannel().activeTransformation()
                                       .thenCompose(active -> active.transform(appender -> {
                                           for (int i = half; i < COUNT; i++) {
                                               appender.replaceEvent(sequence(i), event(i, TRANSFORMED_PREFIX));
                                           }
                                       }))
                                       .thenCompose(DcbActiveTransformation::startApplying)
                                       .get(30, SECONDS);

        assertEquals(COUNT - 1, transformation.lastSequence());
        waitForTransformationState(transformation.id(), APPLIED);
        readEvents().forEach(this::assertEventTransformed);
    }

    @Test
    void cancel() throws Exception {
        transformationChannel().newTransformation("To be cancelled")
                               .thenCompose(active -> active.transform(appender -> {
                                   for (int i = 0; i < COUNT; i++) {
                                       appender.replaceEvent(sequence(i), event(i, TRANSFORMED_PREFIX));
                                   }
                               }))
                               .get(30, SECONDS);

        EventTransformation transformation = transformationChannel().activeTransformation()
                                                                    .thenCompose(DcbActiveTransformation::cancel)
                                                                    .get(30, SECONDS);

        waitForTransformationState(transformation.id(), CANCELLED);
        readEvents().forEach(this::assertEventNotTransformed);
    }

    @Test
    void fluentApiDeletesOnlyTheFilteredEvents() throws Exception {
        EventTransformation transformation =
                DcbEventSources.range(this::dcbEventChannel, sequence(0), sequence(COUNT - 1))
                               .filter(event -> (event.getSequence() - firstSequence) % 2 == 0)
                               .transform("Delete even",
                                          (event, appender) -> appender.deleteEvent(event.getSequence()))
                               .execute(this::transformationChannel)
                               .get(30, SECONDS);

        waitForTransformationState(transformation.id(), APPLIED);
        for (SequencedEvent event : readEvents()) {
            if ((event.getSequence() - firstSequence) % 2 == 0) {
                assertEventDeleted(event);
            } else {
                assertEventNotTransformed(event);
            }
        }
    }

    @Test
    void compactAfterApplyKeepsTheTransformedEvents() throws Exception {
        EventTransformation transformation =
                transformationChannel().transform("Replace before compaction", appender -> {
                    for (int i = 0; i < COUNT; i++) {
                        appender.replaceEvent(sequence(i), event(i, TRANSFORMED_PREFIX));
                    }
                }).get(30, SECONDS);
        waitForTransformationState(transformation.id(), APPLIED);

        transformationChannel().startCompacting().get(30, SECONDS);

        readEvents().forEach(this::assertEventTransformed);
    }

    private void assumeDcbTransformationSupported() throws InterruptedException {
        try {
            transformationChannel().transformations().get(10, SECONDS);
        } catch (ExecutionException e) {
            Assumptions.assumeFalse(
                    e.getCause() instanceof StatusRuntimeException
                            && ((StatusRuntimeException) e.getCause()).getStatus().getCode()
                            == Status.Code.UNIMPLEMENTED,
                    "Axon Server does not support event transformation on DCB contexts");
            fail(e.getCause());
        } catch (TimeoutException e) {
            fail("Timed out listing transformations", e);
        }
    }

    private DcbEventChannel dcbEventChannel() {
        return connection.dcbEventChannel();
    }

    private DcbEventTransformationChannel transformationChannel() {
        return dcbEventChannel().eventTransformationChannel();
    }

    private long sequence(int index) {
        return firstSequence + index;
    }

    private long appendEvents() throws Exception {
        List<TaggedEvent> events = IntStream.range(0, COUNT)
                                            .mapToObj(i -> TaggedEvent.newBuilder()
                                                                      .setEvent(event(i, ORIGINAL_PREFIX))
                                                                      .build())
                                            .collect(Collectors.toList());
        AppendEventsResponse response = dcbEventChannel().append(events).get(10, SECONDS);
        assertEquals(COUNT, response.getTransactionSize());
        return response.getSequenceOfTheFirstEvent();
    }

    private List<SequencedEvent> readEvents() {
        List<SequencedEvent> events = new ArrayList<>();
        new SequenceRangeEvents(this::dcbEventChannel, sequence(0), sequence(COUNT - 1)).forEach(events::add);
        assertEquals(COUNT, events.size());
        return events;
    }

    private static Event event(int index, String payloadPrefix) {
        return Event.newBuilder()
                    .setIdentifier("event-" + index)
                    .setName("TestEvent")
                    .setVersion("1")
                    .setTimestamp(System.currentTimeMillis())
                    .setPayload(ByteString.copyFromUtf8(payloadPrefix + index))
                    .build();
    }

    private int index(SequencedEvent event) {
        return (int) (event.getSequence() - firstSequence);
    }

    private void assertEventDeleted(SequencedEvent event) {
        assertEquals(DELETED_EVENT_NAME, event.getEvent().getName());
        assertTrue(event.getEvent().getPayload().isEmpty());
        assertEquals("event-" + index(event), event.getEvent().getIdentifier());
    }

    private void assertEventNotTransformed(SequencedEvent event) {
        assertEquals(ORIGINAL_PREFIX + index(event), event.getEvent().getPayload().toStringUtf8());
    }

    private void assertEventTransformed(SequencedEvent event) {
        assertEquals(TRANSFORMED_PREFIX + index(event), event.getEvent().getPayload().toStringUtf8());
    }

    private void waitForTransformationState(String id, EventTransformation.State expected) throws Exception {
        long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(60);
        EventTransformation.State actual = null;
        while (System.currentTimeMillis() < deadline) {
            for (EventTransformation transformation : transformationChannel().transformations().get(10, SECONDS)) {
                if (id.equals(transformation.id())) {
                    actual = transformation.state();
                }
            }
            if (expected == actual) {
                return;
            }
            Thread.sleep(50);
        }
        fail("Transformation " + id + " did not reach state " + expected + ", last state: " + actual);
    }
}
