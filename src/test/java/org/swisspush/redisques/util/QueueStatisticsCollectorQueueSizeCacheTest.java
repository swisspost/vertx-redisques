package org.swisspush.redisques.util;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.unit.Async;
import io.vertx.ext.unit.TestContext;
import io.vertx.ext.unit.junit.VertxUnitRunner;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.swisspush.redisques.queue.KeyspaceHelper;
import org.swisspush.redisques.queue.RedisService;

import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.mockito.Mockito.when;
import static org.swisspush.redisques.exception.RedisQuesExceptionFactory.newWastefulExceptionFactory;

/**
 * Unit tests for the local queue size cache behind {@link QueueStatisticsCollector#getApproximateQueueSize(String)}.
 * No Redis required: the running-state request is answered by a fake event bus consumer.
 */
@RunWith(VertxUnitRunner.class)
public class QueueStatisticsCollectorQueueSizeCacheTest {

    private static final String ADDRESS = "redisques-test-address";
    private static final long REFRESH_INTERVAL_MS = 500;

    private Vertx vertx;
    private QueueStatisticsCollector collector;
    private final AtomicInteger runningStateRequests = new AtomicInteger();
    private volatile boolean replyWithError;

    @Before
    public void setUp() {
        vertx = Vertx.vertx();
        KeyspaceHelper keyspaceHelper = Mockito.mock(KeyspaceHelper.class);
        when(keyspaceHelper.getAddress()).thenReturn(ADDRESS);
        when(keyspaceHelper.getQueuesPrefix()).thenReturn("queues:");

        vertx.eventBus().<JsonObject>consumer(ADDRESS, msg -> {
            runningStateRequests.incrementAndGet();
            if (replyWithError) {
                msg.reply(new JsonObject().put(RedisquesAPI.STATUS, RedisquesAPI.ERROR));
                return;
            }
            JsonObject instanceStates = new JsonObject().put("my-queue", new JsonObject()
                    .put("queueItemSizeCounter", 7L)
                    .put("lastRegisterRefreshedMillis", System.currentTimeMillis()));
            msg.reply(new JsonObject().put(RedisquesAPI.PAYLOAD, new JsonArray().add(instanceStates)));
        });

        collector = new QueueStatisticsCollector(Mockito.mock(RedisService.class), keyspaceHelper, vertx,
                newWastefulExceptionFactory(), new Semaphore(1), 0, Mockito.mock(RedisquesConfigurationProvider.class));
    }

    @After
    public void tearDown(TestContext context) {
        collector.stop();
        vertx.close().onComplete(context.asyncAssertSuccess());
    }

    @Test
    public void approximateQueueSizeIsServedFromCacheWithoutWaiting(TestContext context) {
        Async async = context.async();

        // cold cache: completes immediately (fail-open 0) instead of waiting for the cluster-wide collection
        Future<Long> first = collector.getApproximateQueueSize("my-queue");
        context.assertTrue(first.isComplete());
        context.assertEquals(0L, first.result());

        long deadline = System.currentTimeMillis() + 5_000;
        vertx.setPeriodic(50, timerId -> {
            Future<Long> size = collector.getApproximateQueueSize("my-queue");
            context.assertTrue(size.isComplete());
            if (size.result() == 7L) {
                vertx.cancelTimer(timerId);
                context.assertEquals(0L, collector.getApproximateQueueSize("unknown-queue").result());
                // lookups are served from the cache, only the background refresh hits the event bus
                context.assertEquals(1, runningStateRequests.get());
                async.complete();
            } else if (System.currentTimeMillis() > deadline) {
                vertx.cancelTimer(timerId);
                context.fail("queue size cache was not refreshed");
            }
        });
    }

    @Test
    public void failedRefreshKeepsCachedQueueSizes(TestContext context) {
        Async async = context.async();
        collector.setQueueSizeCacheRefreshIntervalMs(REFRESH_INTERVAL_MS);
        collector.getApproximateQueueSize("my-queue");

        long deadline = System.currentTimeMillis() + 10 * REFRESH_INTERVAL_MS;
        AtomicLong failedRefreshSeenAt = new AtomicLong();
        vertx.setPeriodic(50, timerId -> {
            long size = collector.getApproximateQueueSize("my-queue").result();
            if (!replyWithError && size == 7L) {
                // first refresh succeeded, let the following ones fail
                replyWithError = true;
            } else if (replyWithError && runningStateRequests.get() >= 2) {
                // give the failed refresh time to be processed before asserting
                failedRefreshSeenAt.compareAndSet(0, System.currentTimeMillis());
                if (System.currentTimeMillis() - failedRefreshSeenAt.get() >= 300) {
                    vertx.cancelTimer(timerId);
                    context.assertEquals(7L, size);
                    async.complete();
                }
            } else if (System.currentTimeMillis() > deadline) {
                vertx.cancelTimer(timerId);
                context.fail("no failed refresh happened, requests: " + runningStateRequests.get());
            }
        });
    }
}
