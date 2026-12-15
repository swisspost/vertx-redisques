package org.swisspush.redisques.handler;

import io.vertx.core.DeploymentOptions;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.eventbus.Message;
import io.vertx.core.eventbus.MessageConsumer;
import io.vertx.core.http.HttpClient;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.Timeout;
import org.swisspush.redisques.QueueState;
import org.swisspush.redisques.RedisQues;
import org.swisspush.redisques.queue.QueueConsumerRunner;
import org.swisspush.redisques.queue.QueueProcessingState;
import org.swisspush.redisques.util.RedisquesConfiguration;
import redis.clients.jedis.Jedis;

import java.net.ServerSocket;
import java.time.Duration;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.swisspush.redisques.util.RedisquesAPI.OK;
import static org.swisspush.redisques.util.RedisquesAPI.STATUS;

/**
 * Exercises issue #440 through real HTTP requests, a running RedisQues consumer, and local Redis.
 * Unique Redis keys and scoped cleanup keep this test from deleting unrelated Redis data.
 */
public class LockedQueueMonitorIntegrationTest {
    private static final long WAIT_SECONDS = 25;

    @Rule
    public Timeout testTimeout = Timeout.seconds(90);

    private final String redisPrefix = "locked-queue-monitor-" + UUID.randomUUID() + ":";
    private final String address = "locked-queue-monitor-" + UUID.randomUUID();
    private final String processorAddress = address + "-processor";
    private final String queueName = "locked-queue-" + UUID.randomUUID();
    private Vertx vertx;
    private HttpClient client;
    private RedisQues redisQues;
    private Jedis jedis;
    private int httpPort;
    private boolean deployed;
    private final AtomicInteger processorMessages = new AtomicInteger();

    /**
     * A locked consume must refresh a stale count before both HTTP monitor variants report five items.
     * The lock, Redis list, and lack of processor dispatch prove that monitoring does not consume queued work.
     */
    @Test
    public void monitorReportsRedisSizeForLockedQueueAfterConsume() throws Exception {
        jedis = new Jedis("localhost", 6379, 5000);
        vertx = Vertx.vertx();
        client = vertx.createHttpClient();
        httpPort = findAvailablePort();

        MessageConsumer<JsonObject> processor = vertx.eventBus().consumer(processorAddress, message -> {
            processorMessages.incrementAndGet();
            message.reply(new JsonObject().put(STATUS, OK));
        });
        awaitConsumerRegistration(processor);

        redisQues = new RedisQues();
        redisQues.disableMigrationTool();
        await(vertx.deployVerticle(redisQues, new DeploymentOptions().setConfig(configuration())));
        deployed = true;

        // Lock before enqueue so none of the five accepted items can reach the processor.
        HttpResult lockResponse = request(HttpMethod.PUT, "/queuing/locks/" + queueName, "{}");
        assertEquals(lockResponse.body, 200, lockResponse.statusCode);
        for (int item = 0; item < 5; item++) {
            HttpResult enqueueResponse = request(HttpMethod.PUT, "/queuing/enqueue/" + queueName + "/", enqueuePayload(item));
            assertEquals("enqueue item " + item + " response: " + enqueueResponse.body, 200, enqueueResponse.statusCode);
        }
        assertEquals("the queue must contain all accepted items", 5L,
                jedis.llen(redisQues.getKeyspaceHelper().getQueuesPrefix() + queueName).longValue());

        QueueConsumerRunner runner = redisQues.getQueueConsumerRunner();
        Awaitility.await().atMost(Duration.ofSeconds(WAIT_SECONDS)).until(() -> {
            QueueProcessingState state = localQueueState(runner);
            return state != null && state.getState() == QueueState.READY
                    && state.getLastRegisterRefreshedMillis() > 0;
        });

        // Seed a stale local count to make the forced consumer refresh observable.
        onVertxContext(() -> {
            QueueProcessingState state = runner.getMyQueues().get(queueName);
            assertNotNull("queue must be locally registered before the forced consume", state);
            assertEquals(QueueState.READY, state.getState());
            state.setQueueItemSize(2);
            return null;
        });
        awaitConsumeOnVertxContext(runner);

        // Check the local count before HTTP requests so a monitor fallback cannot hide a broken consumer refresh.
        QueueProcessingState refreshedState = localQueueState(runner);
        assertNotNull("queue must remain locally registered", refreshedState);
        assertEquals(QueueState.READY, refreshedState.getState());
        assertEquals("forced locked consume must refresh the local count from Redis", 5,
                refreshedState.getQueueItemSizeCounter());
        assertTrue("registration refresh timestamp must be recent",
                System.currentTimeMillis() - refreshedState.getLastRegisterRefreshedMillis() < 5_000);
        assertEquals("locked consume must not dequeue any messages", 0, processorMessages.get());
        assertEquals("locked consume must leave the Redis list unchanged", 5L,
                jedis.llen(redisQues.getKeyspaceHelper().getQueuesPrefix() + queueName).longValue());

        // Check emptyQueues=true and the default response that hides zero-size queues.
        assertMonitorQueueSize("/queuing/monitor?emptyQueues=true&filter=" + queueName, 5);
        assertMonitorQueueSize("/queuing/monitor?filter=" + queueName, 5);
        assertTrue("queue must remain locked after both monitor requests",
                jedis.hexists(redisQues.getKeyspaceHelper().getLocksKey(), queueName));
        assertEquals("monitor requests must not change the Redis queue", 5L,
                jedis.llen(redisQues.getKeyspaceHelper().getQueuesPrefix() + queueName).longValue());
        assertEquals("monitor requests must not cause processor dispatch", 0, processorMessages.get());
    }

    @After
    public void tearDown() throws Exception {
        try {
            if (deployed && redisQues != null && vertx != null) {
                await(redisQues.shutdown(15_000));
            }
        } finally {
            try {
                if (client != null) {
                    await(client.close());
                    client = null;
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
                            // Delete only this test's UUID-prefixed keys; never flush the shared Redis instance.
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

    private JsonObject configuration() {
        return RedisquesConfiguration.with()
                .address(address)
                .redisPrefix(redisPrefix)
                .processorAddress(processorAddress)
                // Keep periodic refreshes outside the test window; the test explicitly triggers the consume.
                .refreshPeriod(3600)
                .processorTimeout(30_000)
                .shutdownTimeoutMs(15_000)
                .httpRequestHandlerEnabled(true)
                .httpRequestHandlerPort(httpPort)
                .build()
                .asJsonObject();
    }

    private HttpResult request(HttpMethod method, String path, String body) throws Exception {
        return await(client.request(method, httpPort, "127.0.0.1", path)
                .compose(request -> {
                    if (!body.isEmpty()) {
                        request.putHeader("Content-Type", "application/json");
                    }
                    return request.send(Buffer.buffer(body));
                })
                // Attach the body handler immediately so a fast response cannot finish before it is observed.
                .compose(response -> response.body().map(responseBody ->
                        new HttpResult(response.statusCode(), responseBody.toString()))));
    }

    private static String enqueuePayload(int item) {
        JsonArray headers = new JsonArray()
                .add(new JsonArray().add("Content-Type").add("application/json"));
        return new JsonObject()
                .put("method", "POST")
                .put("uri", "/locked-queue-monitor")
                .put("headers", headers)
                .put("payloadObject", new JsonObject().put("id", item))
                .encode();
    }

    private void assertMonitorQueueSize(String path, int expectedSize) throws Exception {
        HttpResult response = request(HttpMethod.GET, path, "");
        assertEquals(response.body, 200, response.statusCode);
        JsonArray queues = new JsonObject(response.body).getJsonArray("queues");
        assertNotNull("monitor response must contain queues", queues);
        JsonObject reportedQueue = queues.stream()
                .map(JsonObject.class::cast)
                .filter(queue -> queueName.equals(queue.getString("name")))
                .findFirst()
                .orElse(null);
        assertNotNull("monitor must include the locked queue " + queueName, reportedQueue);
        assertEquals(response.body, expectedSize, reportedQueue.getInteger("size").intValue());
    }

    private QueueProcessingState localQueueState(QueueConsumerRunner runner) throws Exception {
        return onVertxContext(() -> runner.getMyQueues().get(queueName));
    }

    private void awaitConsumeOnVertxContext(QueueConsumerRunner runner) throws Exception {
        CompletableFuture<Void> completion = new CompletableFuture<>();
        vertx.runOnContext(ignored -> runner.consume(queueName).onComplete(result -> {
            if (result.succeeded()) {
                completion.complete(null);
            } else {
                completion.completeExceptionally(result.cause());
            }
        }));
        completion.get(WAIT_SECONDS, TimeUnit.SECONDS);
    }

    private <T> T onVertxContext(Supplier<T> supplier) throws Exception {
        CompletableFuture<T> completion = new CompletableFuture<>();
        vertx.runOnContext(ignored -> {
            try {
                completion.complete(supplier.get());
            } catch (Throwable failure) {
                completion.completeExceptionally(failure);
            }
        });
        return completion.get(WAIT_SECONDS, TimeUnit.SECONDS);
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

    private static int findAvailablePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static <T> T await(Future<T> future) throws Exception {
        return future.toCompletionStage().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
    }

    private static class HttpResult {
        private final int statusCode;
        private final String body;

        private HttpResult(int statusCode, String body) {
            this.statusCode = statusCode;
            this.body = body;
        }
    }
}
