package org.swisspush.redisques;

import io.vertx.core.DeploymentOptions;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.http.HttpClient;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.HttpServer;
import org.junit.After;
import org.junit.Test;
import org.swisspush.redisques.util.RedisquesConfiguration;
import redis.clients.jedis.Jedis;

import java.lang.reflect.Field;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.*;

public class RedisQuesOwnedResourcesTest {
    private static final long WAIT_SECONDS = 15;

    private final String redisPrefix = "redisques-owned-http-" + UUID.randomUUID() + ":";
    private final String operationsAddress = "redisques-owned-http-" + UUID.randomUUID();
    private Vertx vertx;
    private HttpClient client;
    private HttpClient postShutdownClient;
    private RedisQues redisQues;
    private Jedis jedis;
    private boolean deployed;

    @Test
    public void deployedRedisQuesShutdownClosesOwnedHttpListenerWithoutClosingVertx() throws Exception {
        jedis = new Jedis("localhost", 6379, 5_000);
        vertx = Vertx.vertx();
        redisQues = new RedisQues();
        redisQues.disableMigrationTool();
        RedisquesConfiguration configuration = RedisquesConfiguration.with()
                .address(operationsAddress)
                .redisPrefix(redisPrefix)
                .processorAddress(operationsAddress + "-processor")
                .refreshPeriod(30)
                .processorTimeout(30_000)
                .shutdownTimeoutMs(10_000)
                .httpRequestHandlerEnabled(true)
                .httpRequestHandlerPort(0)
                .httpRequestHandlerPrefix("/api")
                .build();

        await(vertx.deployVerticle(redisQues, new DeploymentOptions().setConfig(configuration.asJsonObject())));
        deployed = true;

        Future<HttpServer> started = httpServerStartFuture(redisQues);
        HttpServer server = await(started);
        int port = server.actualPort();
        client = vertx.createHttpClient();
        String response = await(client.request(HttpMethod.GET, port, "127.0.0.1", "/api")
                .compose(request -> request.send())
                .compose(result -> result.body().map(body -> {
                    assertEquals(200, result.statusCode());
                    return body.toString();
                })));
        assertTrue(response.contains("locks/"));

        await(redisQues.shutdown(10_000));
        await(client.close());
        client = null;

        postShutdownClient = vertx.createHttpClient();
        Future<?> afterShutdown = postShutdownClient.request(HttpMethod.GET, port, "127.0.0.1", "/api")
                .compose(request -> request.send());
        try {
            await(afterShutdown);
            fail("listener remained available after successful shutdown");
        } catch (ExecutionException expected) {
            // The owned listener has completed its close before shutdown succeeds.
        }

        CountDownLatch timerFired = new CountDownLatch(1);
        vertx.setTimer(1, ignored -> timerFired.countDown());
        assertTrue("shutdown must not close the shared Vert.x instance", timerFired.await(3, TimeUnit.SECONDS));
    }

    @After
    public void tearDown() throws Exception {
        try {
            if (deployed && redisQues != null) {
                await(redisQues.shutdown(10_000));
            }
        } finally {
            try {
                if (client != null) {
                    await(client.close());
                }
            } finally {
                try {
                    if (postShutdownClient != null) {
                        await(postShutdownClient.close());
                    }
                } finally {
                    try {
                        if (vertx != null) {
                            await(vertx.close());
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
                            }
                        }
                    }
                }
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static Future<HttpServer> httpServerStartFuture(RedisQues redisQues) throws Exception {
        Field field = RedisQues.class.getDeclaredField("httpServerStartFuture");
        field.setAccessible(true);
        return (Future<HttpServer>) field.get(redisQues);
    }

    private static <T> T await(Future<T> future) throws Exception {
        return future.toCompletionStage().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
    }
}
