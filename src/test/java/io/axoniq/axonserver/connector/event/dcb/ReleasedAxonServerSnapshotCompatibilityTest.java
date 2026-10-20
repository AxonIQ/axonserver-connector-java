/*
 * Copyright (c) 2020-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.axonserver.connector.event.dcb;

import com.google.protobuf.ByteString;
import io.axoniq.axonserver.connector.AxonServerConnection;
import io.axoniq.axonserver.connector.AxonServerConnectionFactory;
import io.axoniq.axonserver.connector.ResultStream;
import io.axoniq.axonserver.connector.event.SnapshotChannel;
import io.axoniq.axonserver.connector.impl.ServerAddress;
import io.axoniq.axonserver.connector.testutils.AxonServerUtils;
import io.axoniq.axonserver.grpc.event.dcb.AddSnapshotRequest;
import io.axoniq.axonserver.grpc.event.dcb.FindLastSnapshotRequest;
import io.axoniq.axonserver.grpc.event.dcb.GetLastSnapshotRequest;
import io.axoniq.axonserver.grpc.event.dcb.GetLastSnapshotResponse;
import io.axoniq.axonserver.grpc.event.dcb.Snapshot;
import io.axoniq.axonserver.grpc.event.dcb.SnapshotQuery;
import io.axoniq.axonserver.grpc.event.dcb.SourceWithSnapshotRequest;
import io.axoniq.axonserver.grpc.event.dcb.SourceWithSnapshotResponse;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.*;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.IOException;
import java.time.Instant;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Runs the connector against the most recent released Axon Server that predates snapshot-aware sourcing, verifying
 * that such a server is recognized as lacking it, and that the snapshot calls clients fall back to keep working.
 * <p>
 * The other integration tests run against the latest Axon Server image, and skip what it does not support. This test
 * keeps covering the older server once the latest image supports snapshot-aware sourcing.
 */
@Testcontainers
class ReleasedAxonServerSnapshotCompatibilityTest {

    private static final String RELEASED_IMAGE = "docker.io/axoniq/axonserver:2026.1.8";
    private static final String CAPABILITY = "dcb:snapshot-aware-sourcing";

    @SuppressWarnings("resource")
    @Container
    private static final GenericContainer<?> axonServerContainer =
            new GenericContainer<>(RELEASED_IMAGE)
                    .withExposedPorts(8024, 8124)
                    .withEnv("AXONIQ_AXONSERVER_NAME", "axonserver")
                    .withEnv("AXONIQ_AXONSERVER_HOSTNAME", "localhost")
                    .withEnv("AXONIQ_AXONSERVER_DEVMODE_ENABLED", "true")
                    .waitingFor(Wait.forHttp("/actuator/health").forPort(8024));

    private AxonServerConnectionFactory client;
    private AxonServerConnection connection;

    @BeforeAll
    static void initializeCluster() throws IOException {
        String host = axonServerContainer.getHost();
        int httpPort = axonServerContainer.getMappedPort(8024);

        AxonServerUtils.initCluster(host, httpPort);
        AxonServerUtils.purgeEventsFromAxonServer(host, httpPort, true);
    }

    @BeforeEach
    void connect() {
        client = AxonServerConnectionFactory.forClient("released-server-compatibility-test")
                                            .routingServers(new ServerAddress(axonServerContainer.getHost(),
                                                                              axonServerContainer.getMappedPort(8124)))
                                            .connectTimeout(1500, TimeUnit.MILLISECONDS)
                                            .build();
        connection = client.connect("default");

        /* A first call establishes the connection, after which the capabilities of the server are known. */
        connection.dcbEventChannel().head().join();
    }

    @AfterEach
    void shutdown() {
        client.shutdown();
    }

    @Test
    void shouldNotReportSnapshotAwareSourcing() {
        assertFalse(connection.supports(CAPABILITY));
    }

    @Test
    void shouldRejectSourceWithSnapshotAsUnimplemented() throws InterruptedException {
        SourceWithSnapshotRequest request =
                SourceWithSnapshotRequest.newBuilder()
                                         .addQuery(SnapshotQuery.newBuilder().setKey(ByteString.copyFromUtf8("key")))
                                         .build();

        try (ResultStream<SourceWithSnapshotResponse> stream = connection.dcbEventChannel()
                                                                         .sourceWithSnapshot(request)) {
            stream.nextIfAvailable(5, TimeUnit.SECONDS);

            assertTrue(stream.getError().isPresent());
            assertEquals(Status.Code.UNIMPLEMENTED, Status.fromThrowable(stream.getError().get()).getCode());
        }
    }

    @Test
    void shouldRejectFindLastAsUnimplemented() {
        FindLastSnapshotRequest request =
                FindLastSnapshotRequest.newBuilder()
                                       .addQuery(SnapshotQuery.newBuilder().setKey(ByteString.copyFromUtf8("key")))
                                       .build();

        CompletionException exception = assertThrows(CompletionException.class,
                                                      () -> snapshotChannel().findLastSnapshot(request).join());

        assertEquals(Status.Code.UNIMPLEMENTED, Status.fromThrowable(exception.getCause()).getCode());
        assertInstanceOf(StatusRuntimeException.class, exception.getCause());
    }

    @Test
    void shouldKeepServingTheSnapshotCallsClientsFallBackTo() {
        ByteString key = ByteString.copyFromUtf8("compatibility-" + System.nanoTime());
        Snapshot snapshot = Snapshot.newBuilder()
                                    .setName("account")
                                    .setVersion("1.0.0")
                                    .setPayload(ByteString.copyFromUtf8("state"))
                                    .setTimestamp(Instant.now().toEpochMilli())
                                    .build();

        snapshotChannel().addSnapshot(AddSnapshotRequest.newBuilder()
                                                        .setKey(key)
                                                        .setSequence(42)
                                                        .setSnapshot(snapshot)
                                                        .build())
                         .join();
        GetLastSnapshotResponse found = snapshotChannel().getLastSnapshot(GetLastSnapshotRequest.newBuilder()
                                                                                              .setKey(key)
                                                                                              .build())
                                                         .join();

        assertEquals(42, found.getSequence());
        assertEquals(snapshot, found.getSnapshot());
    }

    private SnapshotChannel snapshotChannel() {
        return connection.snapshotChannel();
    }
}
