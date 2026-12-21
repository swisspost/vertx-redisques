package org.swisspush.redisques.queue;

import com.hazelcast.config.Config;
import com.hazelcast.config.JoinConfig;
import com.hazelcast.config.NetworkConfig;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.VertxOptions;
import io.vertx.core.eventbus.Message;
import io.vertx.core.eventbus.MessageConsumer;
import io.vertx.core.json.JsonObject;
import io.vertx.spi.cluster.hazelcast.HazelcastClusterManager;
import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.Timeout;
import org.swisspush.redisques.RedisQues;
import org.swisspush.redisques.util.RedisquesAPI;
import org.swisspush.redisques.util.RedisquesConfiguration;
import redis.clients.jedis.Jedis;

import java.io.IOException;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.*;
import static org.swisspush.redisques.util.RedisquesAPI.OK;
import static org.swisspush.redisques.util.RedisquesAPI.PAYLOAD;
import static org.swisspush.redisques.util.RedisquesAPI.STATUS;

/**
 * Exercises graceful queue-owner shutdown across real Vert.x cluster members and Redis.
 */
public class QueueOwnerShutdownClusterTest {
    private static final long WAIT_SECONDS = 25;

    @Rule
    public Timeout testTimeout = Timeout.seconds(60);

    private final String redisPrefix = "queue-owner-shutdown-" + UUID.randomUUID() + ":";
    private final String address = "queue-owner-shutdown-" + UUID.randomUUID();
    private final String peerAddress = address + "-peer";
    private final String processorAddress = address + "-processor";
    private final String peerProcessorAddress = address + "-peer-processor";
    private final String queue = "queue";
    private Vertx ownerVertx;
    private Vertx processorVertx;
    private RedisQues owner;
    private RedisQues peer;
    private Jedis jedis;
    private final AtomicReference<Message<JsonObject>> heldRequest = new AtomicReference<>();
    private final AtomicBoolean heldRequestReplied = new AtomicBoolean();

    @Test
    public void shutdownDrainsRemoteInFlightWorkAndPeerRecoversBacklogInOrder() throws Exception {
        jedis = new Jedis("localhost", 6379, 5000);

        int[] ports = unusedPorts();
        int firstPort = ports[0];
        int secondPort = ports[1];
        String clusterName = "redisques-test-" + UUID.randomUUID();
        ownerVertx = await(Vertx.clusteredVertx(clusterOptions(clusterName, firstPort, firstPort, secondPort)));
        processorVertx = await(Vertx.clusteredVertx(clusterOptions(clusterName, secondPort, firstPort, secondPort)));

        CountDownLatch firstDelivery = new CountDownLatch(1);
        AtomicReference<JsonObject> firstBody = new AtomicReference<>();
        AtomicInteger firstProcessorDispatches = new AtomicInteger();
        MessageConsumer<JsonObject> firstProcessor = processorVertx.eventBus().consumer(processorAddress, message -> {
            firstProcessorDispatches.incrementAndGet();
            heldRequest.set(message);
            firstBody.set(message.body());
            firstDelivery.countDown();
        });
        awaitConsumerRegistration(firstProcessor);

        owner = new RedisQues();
        owner.disableMigrationTool();
        await(ownerVertx.deployVerticle(owner, new DeploymentOptions().setConfig(configuration(processorAddress))));

        await(ownerVertx.eventBus().request(address, RedisquesAPI.buildEnqueueOperation(queue, "first")));
        assertTrue("first remote processor request was not delivered", firstDelivery.await(WAIT_SECONDS, TimeUnit.SECONDS));
        assertEquals("first", firstBody.get().getString(PAYLOAD));
        await(ownerVertx.eventBus().request(address, RedisquesAPI.buildEnqueueOperation(queue, "second")));
        await(ownerVertx.eventBus().request(address, RedisquesAPI.buildEnqueueOperation(queue, "third")));

        String queueKey = owner.getKeyspaceHelper().getQueuesPrefix() + queue;
        String ownerKey = owner.getKeyspaceHelper().getConsumersPrefix() + queue;
        assertEquals(Arrays.asList("first", "second", "third"), jedis.lrange(queueKey, 0, -1));
        assertEquals(owner.getUid(), jedis.get(ownerKey));

        CompletableFuture<Future<Void>> shutdownStarted = new CompletableFuture<>();
        CountDownLatch ownerCheckpoint = new CountDownLatch(1);
        ownerVertx.runOnContext(ignored -> {
            shutdownStarted.complete(owner.shutdown(30_000));
            ownerVertx.runOnContext(checkpoint -> ownerCheckpoint.countDown());
        });
        Future<Void> shutdown = shutdownStarted.get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertTrue("shutdown event-loop checkpoint timed out", ownerCheckpoint.await(WAIT_SECONDS, TimeUnit.SECONDS));

        assertFalse("shutdown must wait for the in-flight remote processor reply", shutdown.isComplete());
        assertEquals("shutdown must retain the owner's Redis key while processing", owner.getUid(), jedis.get(ownerKey));
        assertEquals("shutdown must not dispatch another local processor request", 1, firstProcessorDispatches.get());
        assertEquals("no second local dispatch may start during shutdown", Arrays.asList("first", "second", "third"),
                jedis.lrange(queueKey, 0, -1));

        replyToHeldRequest();
        await(shutdown);
        assertTrue("shutdown failed while draining the in-flight processor request", shutdown.succeeded());
        assertNull("successful shutdown must release the owner's Redis key", jedis.get(ownerKey));
        assertEquals("shutdown must preserve unprocessed backlog", Arrays.asList("second", "third"), jedis.lrange(queueKey, 0, -1));

        CountDownLatch peerDeliveries = new CountDownLatch(2);
        List<String> peerPayloads = new CopyOnWriteArrayList<>();
        MessageConsumer<JsonObject> secondProcessor = ownerVertx.eventBus().consumer(peerProcessorAddress, message -> {
            peerPayloads.add(message.body().getString(PAYLOAD));
            message.reply(new JsonObject().put(STATUS, OK));
            peerDeliveries.countDown();
        });
        awaitConsumerRegistration(secondProcessor);

        peer = new RedisQues();
        peer.disableMigrationTool();
        await(processorVertx.deployVerticle(peer, new DeploymentOptions()
                .setConfig(configuration(peerAddress, peerProcessorAddress))));

        // Model an inactive persisted queue and trigger its normal recovery check on the peer owner.
        jedis.zadd(peer.getKeyspaceHelper().getQueuesKey(), 0, queue);
        processorVertx.eventBus().send(peerAddress, RedisquesAPI.buildCheckOperation());
        assertTrue("peer owner did not recover and dispatch the persisted backlog",
                peerDeliveries.await(WAIT_SECONDS, TimeUnit.SECONDS));
        assertEquals(Arrays.asList("second", "third"), peerPayloads);
        Awaitility.await().atMost(Duration.ofSeconds(WAIT_SECONDS))
                .until(() -> jedis.llen(queueKey) == 0);
        assertEquals("peer must process each retained item exactly once and in queue order",
                Arrays.asList("second", "third"), peerPayloads);
    }

    @After
    public void tearDown() throws Exception {
        try {
            replyToHeldRequest();
            java.util.ArrayList<Future<?>> closes = new java.util.ArrayList<>();
            if (ownerVertx != null) {
                closes.add(ownerVertx.close());
                ownerVertx = null;
            }
            if (processorVertx != null) {
                closes.add(processorVertx.close());
                processorVertx = null;
            }
            if (!closes.isEmpty()) {
                await(Future.join(closes));
            }
        } finally {
            if (jedis != null) {
                try {
                    java.util.Set<String> keys = jedis.keys(redisPrefix + "*");
                    if (!keys.isEmpty()) {
                        jedis.del(keys.toArray(new String[0]));
                    }
                } finally {
                    jedis.close();
                    jedis = null;
                }
            }
        }
    }

    private JsonObject configuration(String configuredProcessorAddress) {
        return configuration(address, configuredProcessorAddress);
    }

    private JsonObject configuration(String configuredAddress, String configuredProcessorAddress) {
        return RedisquesConfiguration.with()
                .address(configuredAddress)
                .redisPrefix(redisPrefix)
                .processorAddress(configuredProcessorAddress)
                .refreshPeriod(30)
                .processorTimeout(30_000)
                .shutdownTimeoutMs(30_000)
                .build()
                .asJsonObject();
    }

    private static VertxOptions clusterOptions(String clusterName, int port, int firstPort, int secondPort) {
        Config config = new Config().setClusterName(clusterName);
        NetworkConfig network = config.getNetworkConfig();
        network.setPort(port).setPortAutoIncrement(false);
        network.getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        JoinConfig join = network.getJoin();
        join.getMulticastConfig().setEnabled(false);
        join.getTcpIpConfig().setEnabled(true)
                .addMember("127.0.0.1:" + firstPort)
                .addMember("127.0.0.1:" + secondPort);
        return new VertxOptions().setClusterManager(new HazelcastClusterManager(config));
    }

    private static void awaitConsumerRegistration(MessageConsumer<?> consumer) throws Exception {
        CompletableFuture<Void> registration = new CompletableFuture<>();
        consumer.completionHandler(result -> {
            if (result.succeeded()) {
                registration.complete(null);
            } else {
                registration.completeExceptionally(result.cause());
            }
        });
        registration.get(WAIT_SECONDS, TimeUnit.SECONDS);
    }

    private void replyToHeldRequest() {
        Message<JsonObject> request = heldRequest.get();
        if (request != null && heldRequestReplied.compareAndSet(false, true)) {
            request.reply(new JsonObject().put(STATUS, OK));
        }
    }

    private static int[] unusedPorts() throws IOException {
        try (ServerSocket first = new ServerSocket(0); ServerSocket second = new ServerSocket(0)) {
            return new int[]{first.getLocalPort(), second.getLocalPort()};
        }
    }

    private static <T> T await(Future<T> future) throws Exception {
        return future.toCompletionStage().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
    }

}
