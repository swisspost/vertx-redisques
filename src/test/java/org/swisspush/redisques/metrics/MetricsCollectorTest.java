package org.swisspush.redisques.metrics;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.unit.Async;
import io.vertx.ext.unit.TestContext;
import io.vertx.ext.unit.junit.Timeout;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.mockito.Mockito;
import org.swisspush.redisques.AbstractTestCase;
import org.swisspush.redisques.RedisQues;
import org.swisspush.redisques.lock.Lock;
import org.swisspush.redisques.queue.KeyspaceHelper;
import org.swisspush.redisques.util.*;
import redis.clients.jedis.Jedis;

import java.util.*;
import java.util.function.Supplier;

import static org.mockito.Mockito.when;
import static org.swisspush.redisques.queue.KeyspaceHelper.QUEUE_STATE_COUNT_KEY;
import static org.swisspush.redisques.util.RedisquesAPI.*;

/**
 * Tests for {@link MetricsCollector} class.
 *
 * @author <a href="https://github.com/mcweba">Marc-André Weber</a>
 */
public class MetricsCollectorTest extends AbstractTestCase {

    private RedisQues redisQues;
    private MeterRegistry meterRegistry;
    private MeterRegistry collectorMeterRegistry;
    private MetricsCollector metricsCollector;
    private Lock lock;

    private final String metricsIdentifier = "foo";

    @Rule
    public Timeout rule = Timeout.seconds(10);

    @Before
    public void deployRedisques(TestContext context) {
        vertx = Vertx.vertx();
        JsonObject config = RedisquesConfiguration.with()
                .processorAddress(PROCESSOR_ADDRESS)
                .httpRequestHandlerEnabled(true)
                .redisMonitoringEnabled(false)
                .micrometerMetricsEnabled(true)
                .micrometerMetricsIdentifier(metricsIdentifier)
                .metricRefreshPeriod(999999) // use a large periodically refresh because it may interferes the test
                .refreshPeriod(2)
                .publishMetricsAddress("my-metrics-eb-address")
                .metricStorageName("foobar")
                .memoryUsageLimitPercent(80)
                .redisReadyCheckIntervalMs(2000)
                .queueConfigurations(Collections.singletonList(new QueueConfiguration("queue.*")
                        .withRetryIntervals(2, 7, 12, 17, 22, 27, 32, 37, 42, 47, 52))
                )
                .build()
                .asJsonObject();

        lock = Mockito.mock(Lock.class);
        meterRegistry = new SimpleMeterRegistry();
        collectorMeterRegistry = new SimpleMeterRegistry();
        keyspaceHelper = Mockito.mock(KeyspaceHelper.class);
        redisQues = RedisQues.builder()
                .withRedisquesRedisquesConfigurationProvider(new DefaultRedisquesConfigurationProvider(vertx, config))
                .withMeterRegistry(meterRegistry)
                .build();

        when(keyspaceHelper.getVerticleUid()).thenReturn(redisQues.getUid());
        when(keyspaceHelper.getAddress()).thenReturn("redisques");
        when(keyspaceHelper.getMetricsCollectorAddress()).thenReturn( "redisques"  + "-" + redisQues.getUid() + "-" + QUEUE_STATE_COUNT_KEY);
        when(keyspaceHelper.getQueuesPrefix()).thenReturn("redisques:queues:");
        when(keyspaceHelper.getLocksKey()).thenReturn("redisques:locks");
        metricsCollector = new MetricsCollector(vertx, keyspaceHelper, "foo",
                collectorMeterRegistry, lock, 10);

        redisQues.disableMigrationTool();
        vertx.deployVerticle(redisQues, new DeploymentOptions().setConfig(config)).onComplete(context.asyncAssertSuccess(event -> {
            deploymentId = event;
            log.info("vert.x Deploy - {} was successful.", redisQues.getClass().getSimpleName());
            jedis = new Jedis("localhost", 6379, 5000);
        }));
    }

    @After
    public void tearDown(TestContext context) {
        vertx.close().onComplete(context.asyncAssertSuccess());
    }

    @Test
    public void testUpdateMyQueuesStateCount(TestContext context) {
        Async async = context.async();
        flushAll();
        eventBusSend(buildEnqueueOperation("queueEnqueue", "helloEnqueue"), message -> {
            context.assertEquals(OK, message.result().body().getString(STATUS));
            eventBusSend(buildEnqueueOperation("queueEnqueue2", "helloEnqueue2"), message1 -> {
                context.assertEquals(OK, message1.result().body().getString(STATUS));
                eventBusSend(buildEnqueueOperation("queueEnqueue3", "helloEnqueue3"), message2 -> {
                    context.assertEquals(OK, message2.result().body().getString(STATUS));
                    try {
                        // wait few seconds.
                        Thread.sleep(5000);
                    } catch (InterruptedException e) {
                        throw new RuntimeException(e);
                    }
                    when(lock.acquireLock(Mockito.anyString(), Mockito.anyString(), Mockito.anyLong())).thenReturn(Future.succeededFuture(true));
                    metricsCollector.updateMyQueuesStateCount().onComplete(event -> {
                        context.assertEquals(0.0, getQueueReadySizeGauge().value());
                        context.assertEquals(3.0, getQueueConsumingSizeGauge().value());
                        async.complete();
                    });
                });
            });
        });
    }

    @Test
    public void testActiveQueueCountsAndMaxQueueSize(TestContext context) {
        Async async = context.async();
        flushAll();
        assertKeyCount(context, getQueuesRedisKeyPrefix(), 0);
        jedis.hset(getLocksRedisKey(), "queueEnqueue", "test-lock");

        // Keep a locked queue with exactly 3 items so the max-size monitor result is deterministic.
        eventBusSend(buildEnqueueOperation("queueEnqueue", "helloEnqueue"), message -> {
            context.assertEquals(OK, message.result().body().getString(STATUS));
            eventBusSend(buildEnqueueOperation("queueEnqueue", "helloEnqueue2"), message1 -> {
                context.assertEquals(OK, message1.result().body().getString(STATUS));
                eventBusSend(buildEnqueueOperation("queueEnqueue", "helloEnqueue3"), message2 -> {
                    context.assertEquals(OK, message2.result().body().getString(STATUS));

                    // second queue having 3 items
                    eventBusSend(buildEnqueueOperation("queueEnqueue2", "testItem1"), messageEnqueue -> {
                        context.assertEquals(OK, messageEnqueue.result().body().getString(STATUS));
                        eventBusSend(buildEnqueueOperation("queueEnqueue2", "testItem2"), messageEnqueue2 -> {
                            context.assertEquals(OK, messageEnqueue2.result().body().getString(STATUS));

                            eventBusSend(buildEnqueueOperation("queueEnqueue2", "testItem3"), messageEnqueue3 -> {
                                context.assertEquals(OK, messageEnqueue3.result().body().getString(STATUS));
                                when(lock.acquireLock(Mockito.anyString(), Mockito.anyString(), Mockito.anyLong())).thenReturn(Future.succeededFuture(true));
                                // statistics may need some time to reflect the enqueued items, so poll instead of a fixed sleep
                                awaitGauge(context, metricsCollector::updateActiveQueuesCount, () -> getActiveQueuesCountGauge().value(), 2.0,
                                        System.currentTimeMillis() + 4_000,
                                        () -> awaitGauge(context, metricsCollector::updateMaxQueueSize, () -> getMaxQueueSizeGauge().value(), 3.0,
                                                System.currentTimeMillis() + 4_000, async::complete));
                            });
                        });
                    });
                });
            });
        });
    }

    @Test
    public void testNoUpdatesWhenLockCouldNotBeAcquired(TestContext context) {
        Async async = context.async();
        flushAll();
        assertKeyCount(context, getQueuesRedisKeyPrefix(), 0);
        eventBusSend(buildEnqueueOperation("queueEnqueue", "helloEnqueue"), message -> {
            context.assertEquals(OK, message.result().body().getString(STATUS));

            when(lock.acquireLock(Mockito.anyString(), Mockito.anyString(), Mockito.anyLong())).thenReturn(Future.succeededFuture(true));
            metricsCollector.updateActiveQueuesCount().onComplete(event -> {
                context.assertEquals(1.0, getActiveQueuesCountGauge().value());

                eventBusSend(buildEnqueueOperation("queueEnqueue2", "helloEnqueue2"), message2 -> {
                    context.assertEquals(OK, message2.result().body().getString(STATUS));

                    when(lock.acquireLock(Mockito.anyString(), Mockito.anyString(), Mockito.anyLong())).thenReturn(Future.succeededFuture(false));
                    metricsCollector.updateActiveQueuesCount().onComplete(event2 -> {
                        context.assertEquals(1.0, getActiveQueuesCountGauge().value(), "Queue count should still be 1");
                        async.complete();
                    });
                });
            });

        });
    }

    @Test
    public void testNoUpdatesWhenLockAcquireFailed(TestContext context) {
        Async async = context.async();
        flushAll();
        assertKeyCount(context, getQueuesRedisKeyPrefix(), 0);
        eventBusSend(buildEnqueueOperation("queueEnqueue", "helloEnqueue"), message -> {
            context.assertEquals(OK, message.result().body().getString(STATUS));

            when(lock.acquireLock(Mockito.anyString(), Mockito.anyString(), Mockito.anyLong())).thenReturn(Future.succeededFuture(true));
            metricsCollector.updateActiveQueuesCount().onComplete(event -> {
                context.assertEquals(1.0, getActiveQueuesCountGauge().value());

                eventBusSend(buildEnqueueOperation("queueEnqueue2", "helloEnqueue2"), message2 -> {
                    context.assertEquals(OK, message2.result().body().getString(STATUS));

                    when(lock.acquireLock(Mockito.anyString(), Mockito.anyString(), Mockito.anyLong())).thenReturn(Future.failedFuture("boooom"));
                    metricsCollector.updateActiveQueuesCount().onComplete(event2 -> {
                        context.assertEquals(1.0, getActiveQueuesCountGauge().value(), "Queue count should still be 1");
                        async.complete();
                    });
                });
            });

        });
    }

    private void awaitGauge(TestContext context, Supplier<Future<Void>> update, Supplier<Double> gauge, double expected,
                            long deadline, Runnable onSuccess) {
        update.get().onComplete(event -> {
            double actual = gauge.get();
            if (actual == expected) {
                onSuccess.run();
            } else if (System.currentTimeMillis() > deadline) {
                context.fail("Not equals : " + expected + " != " + actual);
            } else {
                vertx.setTimer(100, t -> awaitGauge(context, update, gauge, expected, deadline, onSuccess));
            }
        });
    }

    private Gauge getActiveQueuesCountGauge(){
        return collectorMeterRegistry.get(MetricMeter.ACTIVE_QUEUES.getId()).tag(MetricTags.IDENTIFIER.getId(), metricsIdentifier).gauge();
    }

    private Gauge getMaxQueueSizeGauge(){
        return collectorMeterRegistry.get(MetricMeter.MAX_QUEUE_SIZE.getId()).tag(MetricTags.IDENTIFIER.getId(), metricsIdentifier).gauge();
    }

    private Gauge getQueueConsumingSizeGauge(){
        return collectorMeterRegistry.get(MetricMeter.QUEUE_STATE_CONSUMING_SIZE.getId()).tag(MetricTags.IDENTIFIER.getId(), metricsIdentifier).gauge();
    }

    private Gauge getQueueReadySizeGauge(){
        return collectorMeterRegistry.get(MetricMeter.QUEUE_STATE_READY_SIZE.getId()).tag(MetricTags.IDENTIFIER.getId(), metricsIdentifier).gauge();
    }
}
