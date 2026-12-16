package org.swisspush.redisques.queue;

import io.vertx.core.DeploymentOptions;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.Message;
import io.vertx.core.eventbus.MessageConsumer;
import io.vertx.core.http.HttpClient;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.HttpServer;
import io.vertx.core.http.HttpServerResponse;
import io.vertx.core.json.JsonObject;
import io.vertx.core.buffer.Buffer;
import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.Timeout;
import org.swisspush.redisques.RedisQues;
import org.swisspush.redisques.util.RedisquesAPI;
import org.swisspush.redisques.util.RedisquesConfiguration;
import redis.clients.jedis.Jedis;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.junit.Assert.*;
import static org.swisspush.redisques.util.RedisquesAPI.ERROR;
import static org.swisspush.redisques.util.RedisquesAPI.MESSAGE;
import static org.swisspush.redisques.util.RedisquesAPI.OK;
import static org.swisspush.redisques.util.RedisquesAPI.PAYLOAD;
import static org.swisspush.redisques.util.RedisquesAPI.STATUS;

/**
 * Verifies local verticle shutdown with real HTTP work in flight; this is not pod-deletion coverage.
 */
public class QueueOwnerShutdownHttpIntegrationTest {
    private static final long WAIT_SECONDS = 25;
    private static final int QUEUE_COUNT = 3;
    private static final int ITEMS_PER_QUEUE = 3;

    @Rule
    public Timeout testTimeout = Timeout.seconds(90);

    private final String redisPrefix = "queue-owner-shutdown-http-" + UUID.randomUUID() + ":";
    private final String ownerAddress = "queue-owner-shutdown-http-" + UUID.randomUUID();
    private final String peerAddress = ownerAddress + "-peer";
    private final String processorAddress = ownerAddress + "-processor";
    private final String queuePrefix = ownerAddress + "-queue-";
    private Vertx vertx;
    private HttpServer server;
    private HttpClient client;
    private RedisQues owner;
    private RedisQues peer;
    private Jedis jedis;
    private int httpPort;
    private int acceptedEnqueues;
    private final CountDownLatch firstHttpRequestPerQueue = new CountDownLatch(QUEUE_COUNT);
    private final AtomicInteger httpRequestsInFlight = new AtomicInteger();
    private final AtomicInteger processorDispatches = new AtomicInteger();
    private final ConcurrentHashMap<String, AtomicInteger> dispatchesById = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, CopyOnWriteArrayList<HttpServerResponse>> heldResponses = new ConcurrentHashMap<>();
    private final Set<String> heldQueues = ConcurrentHashMap.newKeySet();
    private final List<String> executedIds = new CopyOnWriteArrayList<>();

    @Test
    public void localVerticleShutdownDrainsHeldHttpRequestsAndPeerProcessesRemainingItemsExactlyOnce() throws Exception {
        jedis = new Jedis("localhost", 6379, 5000);
        vertx = Vertx.vertx();
        client = vertx.createHttpClient();
        server = await(vertx.createHttpServer().requestHandler(this::handleHttpRequest).listen(0, "127.0.0.1"));
        httpPort = server.actualPort();

        MessageConsumer<JsonObject> processor = vertx.eventBus().consumer(processorAddress, this::processQueueMessage);
        awaitConsumerRegistration(processor);

        owner = new RedisQues();
        owner.disableMigrationTool();
        await(vertx.deployVerticle(owner, new DeploymentOptions().setConfig(configuration(ownerAddress))));

        List<String> queueNames = queueNames();
        for (String queue : queueNames) {
            for (int item = 0; item < ITEMS_PER_QUEUE; item++) {
                Message<JsonObject> accepted = await(vertx.eventBus().request(ownerAddress,
                        RedisquesAPI.buildEnqueueOperation(queue, itemId(queue, item))));
                assertEquals("enqueue was not accepted", OK, accepted.body().getString(STATUS));
                acceptedEnqueues++;
            }
        }
        assertEquals(QUEUE_COUNT * ITEMS_PER_QUEUE, acceptedEnqueues);
        assertTrue("first HTTP work from each queue was not held", firstHttpRequestPerQueue.await(WAIT_SECONDS, TimeUnit.SECONDS));
        assertEquals("each queue must have one HTTP request in flight", QUEUE_COUNT, httpRequestsInFlight.get());
        assertEquals(queueNames.size(), heldQueues.size());
        assertEquals(QUEUE_COUNT, processorDispatches.get());
        assertEquals(QUEUE_COUNT, executedIds.size());

        for (String queue : queueNames) {
            assertEquals(Arrays.asList(itemId(queue, 0), itemId(queue, 1), itemId(queue, 2)),
                    jedis.lrange(owner.getKeyspaceHelper().getQueuesPrefix() + queue, 0, -1));
            assertEquals(owner.getUid(), jedis.get(owner.getKeyspaceHelper().getConsumersPrefix() + queue));
        }

        CompletableFuture<Future<Void>> shutdownStarted = new CompletableFuture<>();
        CountDownLatch eventLoopCheckpoint = new CountDownLatch(1);
        vertx.runOnContext(ignored -> {
            shutdownStarted.complete(owner.shutdown(30_000));
            vertx.runOnContext(checkpoint -> eventLoopCheckpoint.countDown());
        });
        Future<Void> shutdown = shutdownStarted.get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertTrue("shutdown event-loop checkpoint timed out", eventLoopCheckpoint.await(WAIT_SECONDS, TimeUnit.SECONDS));

        assertFalse("shutdown must wait for real HTTP response bodies", shutdown.isComplete());
        assertEquals(QUEUE_COUNT, httpRequestsInFlight.get());
        assertEquals("no more local processor requests may start during shutdown", QUEUE_COUNT, processorDispatches.get());
        assertEquals("only the held first items may have reached the HTTP backend", QUEUE_COUNT, executedIds.size());

        releaseHeldResponses();
        await(shutdown);
        assertTrue("shutdown failed after HTTP responses completed", shutdown.succeeded());
        assertEquals(0, httpRequestsInFlight.get());
        assertEquals(QUEUE_COUNT, executedIds.size());

        for (String queue : queueNames) {
            assertNull("successful shutdown must release each queue owner key",
                    jedis.get(owner.getKeyspaceHelper().getConsumersPrefix() + queue));
            assertEquals(Arrays.asList(itemId(queue, 1), itemId(queue, 2)),
                    jedis.lrange(owner.getKeyspaceHelper().getQueuesPrefix() + queue, 0, -1));
        }

        peer = new RedisQues();
        peer.disableMigrationTool();
        await(vertx.deployVerticle(peer, new DeploymentOptions().setConfig(configuration(peerAddress))));
        for (String queue : queueNames) {
            jedis.zadd(peer.getKeyspaceHelper().getQueuesKey(), 0, queue);
        }
        vertx.eventBus().send(peerAddress, RedisquesAPI.buildCheckOperation());

        Awaitility.await().atMost(Duration.ofSeconds(WAIT_SECONDS)).until(() -> queueNames.stream()
                .allMatch(queue -> jedis.llen(peer.getKeyspaceHelper().getQueuesPrefix() + queue) == 0));

        assertEquals("all accepted items must have completed exactly once", acceptedEnqueues, executedIds.size());
        assertEquals("duplicate HTTP executions were observed", acceptedEnqueues, new HashSet<>(executedIds).size());
        assertEquals("every accepted item must have been dispatched exactly once", acceptedEnqueues, dispatchesById.size());
        for (String queue : queueNames) {
            assertEquals("HTTP execution order must match queue order", expectedIds(queue), executedIds.stream()
                    .filter(id -> id.startsWith(queue + ":"))
                    .collect(Collectors.toList()));
            for (String id : expectedIds(queue)) {
                assertEquals("duplicate or missing processor dispatch for " + id, 1, dispatchesById.get(id).get());
            }
            assertEquals(0L, jedis.llen(peer.getKeyspaceHelper().getQueuesPrefix() + queue).longValue());
        }
        assertEquals(acceptedEnqueues, processorDispatches.get());
    }

    @After
    public void tearDown() throws Exception {
        try {
            if (owner != null && vertx != null) {
                Future<Void> stop = owner.shutdown(15_000);
                releaseHeldResponses();
                await(stop);
            } else {
                releaseHeldResponses();
            }
        } finally {
            try {
                if (client != null) {
                    await(client.close());
                    client = null;
                }
            } finally {
                try {
                    if (server != null) {
                        await(server.close());
                        server = null;
                    }
                } finally {
                    try {
                        if (vertx != null) {
                            await(vertx.close());
                            vertx = null;
                        }
                    } finally {
                        if (jedis != null) {
                            try {
                                Set<String> keys = jedis.keys(redisPrefix + "*");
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
            }
        }
    }

    private void handleHttpRequest(io.vertx.core.http.HttpServerRequest request) {
        request.bodyHandler(body -> {
            String id = body.toString();
            String queue = queueFromId(id);
            executedIds.add(id);
            int itemIndex = itemIndex(id);
            if (itemIndex == 0) {
                heldResponses.computeIfAbsent(queue, ignored -> new CopyOnWriteArrayList<>()).add(request.response());
                if (heldQueues.add(queue)) {
                    firstHttpRequestPerQueue.countDown();
                }
            } else {
                request.response().end("ok");
            }
        });
    }

    private void processQueueMessage(Message<JsonObject> message) {
        String id = message.body().getString(PAYLOAD);
        processorDispatches.incrementAndGet();
        dispatchesById.computeIfAbsent(id, ignored -> new AtomicInteger()).incrementAndGet();
        httpRequestsInFlight.incrementAndGet();
        client.request(HttpMethod.POST, httpPort, "127.0.0.1", "/work")
                .compose(request -> request.send(id))
                .compose(response -> response.body().map((Buffer body) -> {
                    if (response.statusCode() != 200 || !"ok".equals(body.toString())) {
                        throw new IllegalStateException("HTTP processing failed for " + id + " with status " + response.statusCode());
                    }
                    return body;
                }))
                .onComplete(result -> {
                    httpRequestsInFlight.decrementAndGet();
                    JsonObject reply = new JsonObject().put(STATUS, result.succeeded() ? OK : ERROR);
                    if (result.failed()) {
                        reply.put(MESSAGE, result.cause().getMessage());
                    }
                    message.reply(reply);
                });
    }

    private JsonObject configuration(String address) {
        return RedisquesConfiguration.with()
                .address(address)
                .redisPrefix(redisPrefix)
                .processorAddress(processorAddress)
                .refreshPeriod(30)
                .processorTimeout(30_000)
                .shutdownTimeoutMs(30_000)
                .build()
                .asJsonObject();
    }

    private List<String> queueNames() {
        List<String> queues = new ArrayList<>(QUEUE_COUNT);
        for (int index = 0; index < QUEUE_COUNT; index++) {
            queues.add(queuePrefix + index);
        }
        return queues;
    }

    private static String itemId(String queue, int index) {
        return queue + ":" + index;
    }

    private static String queueFromId(String id) {
        return id.substring(0, id.lastIndexOf(':'));
    }

    private static int itemIndex(String id) {
        return Integer.parseInt(id.substring(id.lastIndexOf(':') + 1));
    }

    private static List<String> expectedIds(String queue) {
        return Arrays.asList(itemId(queue, 0), itemId(queue, 1), itemId(queue, 2));
    }

    private void releaseHeldResponses() {
        for (Map.Entry<String, CopyOnWriteArrayList<HttpServerResponse>> entry : heldResponses.entrySet()) {
            CopyOnWriteArrayList<HttpServerResponse> responses = heldResponses.remove(entry.getKey());
            if (responses != null) {
                for (HttpServerResponse response : responses) {
                    if (!response.ended()) {
                        response.end("ok");
                    }
                }
            }
        }
    }

    private static void awaitConsumerRegistration(MessageConsumer<?> consumer) throws Exception {
        CompletableFuture<Void> registration = new CompletableFuture<>();
        consumer.completion().onComplete(result -> {
            if (result.succeeded()) {
                registration.complete(null);
            } else {
                registration.completeExceptionally(result.cause());
            }
        });
        registration.get(WAIT_SECONDS, TimeUnit.SECONDS);
    }

    private static <T> T await(Future<T> future) throws Exception {
        return future.toCompletionStage().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
    }
}
