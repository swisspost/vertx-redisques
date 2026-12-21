package org.swisspush.redisques.queue;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.MessageConsumer;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.unit.Async;
import io.vertx.ext.unit.TestContext;
import io.vertx.ext.unit.junit.Timeout;
import io.vertx.redis.client.Response;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.Rule;
import org.junit.Test;
import org.swisspush.redisques.AbstractTestCase;
import org.swisspush.redisques.QueueState;
import org.swisspush.redisques.RedisQues;
import org.swisspush.redisques.action.AbstractQueueAction;
import org.swisspush.redisques.exception.RedisQuesExceptionFactory;
import org.swisspush.redisques.util.DefaultRedisquesConfigurationProvider;
import org.swisspush.redisques.util.QueueConfiguration;
import org.swisspush.redisques.util.RedisquesConfiguration;
import org.swisspush.redisques.util.TestMemoryUsageProvider;
import redis.clients.jedis.Jedis;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import static org.swisspush.redisques.exception.RedisQuesExceptionFactory.newWastefulExceptionFactory;
import static org.swisspush.redisques.util.RedisquesAPI.buildAddQueueItemOperation;
import static org.swisspush.redisques.util.RedisquesAPI.buildEnqueueOperation;

public class QueueRegistryServiceTest extends AbstractTestCase {
    private static final long FAKE_CONSUMER_LIVE_TIME_MS = 4_000L;
    private RedisQues redisQues;
    private TestMemoryUsageProvider memoryUsageProvider;
    private final String metricsIdentifier = "foo";
    protected AbstractQueueAction action;
    protected RedisQuesExceptionFactory exceptionFactory;
    @Rule
    public Timeout rule = Timeout.seconds(50);

    @Before
    public void deployRedisques(TestContext context) {
        vertx = Vertx.vertx();
        JsonObject config = RedisquesConfiguration.with()
                .processorAddress(PROCESSOR_ADDRESS)
                .micrometerMetricsEnabled(true)
                .micrometerPerQueueMetricsEnabled(true)
                .micrometerMetricsIdentifier(metricsIdentifier)
                .refreshPeriod(2)
                .publishMetricsAddress("my-metrics-eb-address")
                .metricStorageName("foobar")
                .metricRefreshPeriod(2)
                .memoryUsageLimitPercent(80)
                .redisReadyCheckIntervalMs(2000)
                .queueConfigurations(List.of(new QueueConfiguration("queue.*")
                                .withRetryIntervals(2, 7, 12, 17, 22, 27, 32, 37, 42, 47, 52),
                        new QueueConfiguration("limited-queue-1.*")
                                .withMaxQueueEntries(1),
                        new QueueConfiguration("limited-queue-4.*")
                                .withMaxQueueEntries(4))
                )
                .build()
                .asJsonObject();

        MeterRegistry meterRegistry = new SimpleMeterRegistry();
        exceptionFactory = newWastefulExceptionFactory();
        memoryUsageProvider = new TestMemoryUsageProvider(Optional.of(50));
        redisQues = RedisQues.builder()
                .withMemoryUsageProvider(memoryUsageProvider)
                .withRedisquesRedisquesConfigurationProvider(new DefaultRedisquesConfigurationProvider(vertx, config))
                .withMeterRegistry(meterRegistry)
                .build();

        redisQues.disableMigrationTool();
        vertx.deployVerticle(redisQues, new DeploymentOptions().setConfig(config), context.asyncAssertSuccess(event -> {
            deploymentId = event;
            log.info("vert.x Deploy - {} was successful.", redisQues.getClass().getSimpleName());
            jedis = new Jedis("localhost", 6379, 5000);
        }));

    }

    @After
    public void tearDown(TestContext context) {
        vertx.close(context.asyncAssertSuccess());
    }

    /** Asserts inside event-bus callbacks via the TestContext, so a failure ends the test instead of being swallowed. */
    private void assertInMyQueues(TestContext context, QueueRegistryService service, String queue, boolean expected) {
        context.assertEquals(expected, service.getQueueConsumerRunner().getMyQueues().containsKey(queue));
    }

    private void waitMillis(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }


    @Test
    public void testUpdateTimestamp(TestContext context) {
        Async async = context.async();
        flushAll();
        QueueRegistryService queueRegistryService = redisQues.getQueueRegistryService();
        final String fakeConsumerId = UUID.randomUUID().toString();
        final String queueNameForFakeConsumer = "queue-another-consumer-ts-test";

        // register the queue item into fake consumer
        jedis.set(redisQues.getKeyspaceHelper().getConsumersPrefix() + queueNameForFakeConsumer, fakeConsumerId);
        long rangeStartTs = System.currentTimeMillis();
        queueRegistryService.updateTimestamp(queueNameForFakeConsumer).onComplete(event -> {
            if (event.failed()) {
                context.fail();
            } else {
                Set<String> queuesInRange = jedis.zrangeByScore(redisQues.getKeyspaceHelper().getQueuesKey(), rangeStartTs, rangeStartTs + 300);
                // The queue belong to dead consumer should update the time stamp.
                Assert.assertEquals(1, queuesInRange.size());
                Assert.assertEquals(queueNameForFakeConsumer, queuesInRange.iterator().next());
                waitMillis(500);
                queueRegistryService.updateTimestamp(queueNameForFakeConsumer).onComplete(event1 -> {
                    if (event1.failed()) {
                        context.fail();
                    } else {
                        Set<String> queuesInRange1 = jedis.zrangeByScore(redisQues.getKeyspaceHelper().getQueuesKey(), rangeStartTs, rangeStartTs + 300);
                        // The queue belong to dead consumer should update the time stamp.
                        Assert.assertEquals(0, queuesInRange1.size());
                        async.complete();
                    }
                });
            }
        });
    }

    /**
     * Test that a queue registered in the dead consumer should be recover once notifyConsumer called
     *
     * @param context
     */
    @Test
    public void testDeadQueueConsumerReRunByNotifyConsumer(TestContext context) {
        Async async = context.async();
        flushAll();
        QueueRegistryService queueRegistryService = redisQues.getQueueRegistryService();
        final String queueNameForFakeConsumer = "queue-another-consumer-1-test";
        registerFakeConsumer(context, queueRegistryService, queueNameForFakeConsumer, fakeConsumer ->
                awaitFakeConsumerAlive(context, async, queueRegistryService, fakeConsumer, () -> {
                    context.assertFalse(queueRegistryService.getQueueConsumerRunner().getMyQueues().containsKey(queueNameForFakeConsumer));
                    jedis.zadd(redisQues.getKeyspaceHelper().getQueuesKey(), 1, queueNameForFakeConsumer);
                    addTestQueueItems(context, queueNameForFakeConsumer, () -> {
                        notifyFakeConsumer(context, async, queueRegistryService, fakeConsumer, queueNameForFakeConsumer, () -> {
                            context.assertFalse(queueRegistryService.getQueueConsumerRunner().getMyQueues().containsKey(queueNameForFakeConsumer));
                            simulateFakeConsumerDeath(context, async, queueRegistryService, fakeConsumer, () -> {
                                context.assertFalse(queueRegistryService.getQueueConsumerRunner().getMyQueues().containsKey(queueNameForFakeConsumer));
                                queueRegistryService.notifyConsumer(queueNameForFakeConsumer).onComplete(context.asyncAssertSuccess(recovered ->
                                        awaitQueueOwnership(context, async, queueRegistryService, queueNameForFakeConsumer, "notifyConsumer")));
                            });
                        });
                    });
                }));
    }

    /**
     * Test that a queue registered in the dead consumer should be recover once enqueue a new item
     *
     * @param context
     */
    @Test
    public void testDeadQueueConsumerReRunByEnqueueAction(TestContext context) {
        Async async = context.async();
        flushAll();
        QueueRegistryService queueRegistryService = redisQues.getQueueRegistryService();
        final String queueNameForFakeConsumer = "queue-another-consumer-2-test";
        registerFakeConsumer(context, queueRegistryService, queueNameForFakeConsumer, fakeConsumer ->
                awaitFakeConsumerAlive(context, async, queueRegistryService, fakeConsumer, () -> {
                    context.assertFalse(queueRegistryService.getQueueConsumerRunner().getMyQueues().containsKey(queueNameForFakeConsumer));
                    jedis.zadd(redisQues.getKeyspaceHelper().getQueuesKey(), 1, queueNameForFakeConsumer);
                    addTestQueueItems(context, queueNameForFakeConsumer, () ->
                            notifyFakeConsumer(context, async, queueRegistryService, fakeConsumer, queueNameForFakeConsumer, () -> {
                                context.assertFalse(queueRegistryService.getQueueConsumerRunner().getMyQueues().containsKey(queueNameForFakeConsumer));
                                simulateFakeConsumerDeath(context, async, queueRegistryService, fakeConsumer, () -> {
                                    context.assertFalse(queueRegistryService.getQueueConsumerRunner().getMyQueues().containsKey(queueNameForFakeConsumer));
                                    eventBusSend(buildEnqueueOperation(queueNameForFakeConsumer, "message_2-2"), context.asyncAssertSuccess(enqueued ->
                                            awaitQueueOwnership(context, async, queueRegistryService, queueNameForFakeConsumer, "enqueue action")));
                                });
                            }));
                }));
    }

    /**
     * Test that a queue registered in the dead consumer should be recover once CheckQueues triggered
     *
     * @param context
     */
    @Test
    public void testDeadQueueConsumerReRunByCheckQueues(TestContext context) {
        Async async = context.async();
        flushAll();
        QueueRegistryService queueRegistryService = redisQues.getQueueRegistryService();
        final String queueNameForFakeConsumer = "queue-another-consumer-3-test";
        registerFakeConsumer(context, queueRegistryService, queueNameForFakeConsumer, fakeConsumer ->
                awaitFakeConsumerAlive(context, async, queueRegistryService, fakeConsumer, () -> {
                    context.assertFalse(queueRegistryService.getQueueConsumerRunner().getMyQueues().containsKey(queueNameForFakeConsumer));
                    jedis.zadd(redisQues.getKeyspaceHelper().getQueuesKey(), 1, queueNameForFakeConsumer);
                    addTestQueueItems(context, queueNameForFakeConsumer, () ->
                            notifyFakeConsumer(context, async, queueRegistryService, fakeConsumer, queueNameForFakeConsumer, () -> {
                                context.assertFalse(queueRegistryService.getQueueConsumerRunner().getMyQueues().containsKey(queueNameForFakeConsumer));
                                simulateFakeConsumerDeath(context, async, queueRegistryService, fakeConsumer, () -> {
                                    context.assertFalse(queueRegistryService.getQueueConsumerRunner().getMyQueues().containsKey(queueNameForFakeConsumer));
                                    queueRegistryService.checkQueues().onComplete(context.asyncAssertSuccess(checked ->
                                            awaitQueueOwnership(context, async, queueRegistryService, queueNameForFakeConsumer, "checkQueues")));
                                });
                            }));
                }));
    }

    private void registerFakeConsumer(TestContext context, QueueRegistryService queueRegistryService, String queueName,
                                      Handler<FakeConsumer> continuation) {
        String consumerId = UUID.randomUUID().toString();
        Promise<Void> notification = Promise.promise();
        MessageConsumer<Object> consumer = vertx.eventBus().consumer(consumerId);
        consumer.handler(event -> notification.tryComplete());
        consumer.completionHandler(context.asyncAssertSuccess(registered -> {
            jedis.set(redisQues.getKeyspaceHelper().getConsumersPrefix() + queueName, consumerId);
            queueRegistryService.updateConsumerIdAndRemoveExpired(consumerId, FAKE_CONSUMER_LIVE_TIME_MS)
                    .onComplete(context.asyncAssertSuccess(updated -> {
                        FakeConsumer fakeConsumer = new FakeConsumer(consumerId, consumer, notification);
                        queueRegistryService.aliveConsumers.add(consumerId);
                        fakeConsumer.heartbeatTimerId = vertx.setPeriodic(500, timer -> {
                            if (fakeConsumer.heartbeatUpdate == null || fakeConsumer.heartbeatUpdate.isComplete()) {
                                fakeConsumer.heartbeatUpdate = queueRegistryService.updateConsumerIdAndRemoveExpired(
                                        consumerId, FAKE_CONSUMER_LIVE_TIME_MS);
                            }
                        });
                        continuation.handle(fakeConsumer);
                    }));
        }));
    }

    private void notifyFakeConsumer(TestContext context, Async async, QueueRegistryService queueRegistryService,
                                    FakeConsumer fakeConsumer, String queueName, Runnable continuation) {
        queueRegistryService.notifyConsumer(queueName).onComplete(context.asyncAssertSuccess(notified ->
                awaitCondition(context, async, "fake consumer notification", 5_000,
                        fakeConsumer.notification.future()::isComplete, continuation)));
    }

    private void awaitFakeConsumerAlive(TestContext context, Async async, QueueRegistryService queueRegistryService,
                                        FakeConsumer fakeConsumer, Runnable continuation) {
        long startedAt = System.currentTimeMillis();
        awaitCondition(context, async, "fake consumer to survive a heartbeat refresh", 5_000,
                () -> System.currentTimeMillis() - startedAt >= 2_200 && queueRegistryService.aliveConsumers.contains(fakeConsumer.id),
                continuation);
    }

    private void simulateFakeConsumerDeath(TestContext context, Async async, QueueRegistryService queueRegistryService,
                                           FakeConsumer fakeConsumer, Runnable continuation) {
        vertx.cancelTimer(fakeConsumer.heartbeatTimerId);
        if (fakeConsumer.heartbeatUpdate != null && !fakeConsumer.heartbeatUpdate.isComplete()) {
            fakeConsumer.heartbeatUpdate.onComplete(context.asyncAssertSuccess(updated ->
                    unregisterFakeConsumer(context, async, queueRegistryService, fakeConsumer, continuation)));
        } else {
            unregisterFakeConsumer(context, async, queueRegistryService, fakeConsumer, continuation);
        }
    }

    private void unregisterFakeConsumer(TestContext context, Async async, QueueRegistryService queueRegistryService,
                                        FakeConsumer fakeConsumer, Runnable continuation) {
        fakeConsumer.consumer.unregister(context.asyncAssertSuccess(unregistered -> {
            jedis.zrem(redisQues.getKeyspaceHelper().getAliveConsumersKey(), fakeConsumer.id);
            queueRegistryService.getAllValidConsumerIds(FAKE_CONSUMER_LIVE_TIME_MS)
                    .onComplete(context.asyncAssertSuccess(validConsumers -> {
                        context.assertFalse(validConsumers.contains(fakeConsumer.id), "dead fake consumer remains valid in Redis");
                        awaitCondition(context, async, "refreshed liveness cache to drop dead fake consumer", 5_000,
                                () -> !queueRegistryService.aliveConsumers.contains(fakeConsumer.id), continuation);
                    }));
        }));
    }

    private void addTestQueueItems(TestContext context, String queueName, Runnable continuation) {
        eventBusSend(buildAddQueueItemOperation("queue1-test", "message_1-1"), context.asyncAssertSuccess(first ->
                eventBusSend(buildAddQueueItemOperation("queue1-test", "message_1-2"), context.asyncAssertSuccess(second ->
                        eventBusSend(buildAddQueueItemOperation(queueName, "message_2-1"), context.asyncAssertSuccess(third ->
                                eventBusSend(buildAddQueueItemOperation(queueName, "message_2-2"), context.asyncAssertSuccess(fourth -> continuation.run()))))))));
    }

    private void awaitQueueOwnership(TestContext context, Async async, QueueRegistryService queueRegistryService,
                                     String queueName, String trigger) {
        awaitCondition(context, async, "queue " + queueName + " to be acquired after " + trigger, 5_000,
                () -> queueRegistryService.getQueueConsumerRunner().getMyQueues().containsKey(queueName), async::complete);
    }

    private void awaitCondition(TestContext context, Async async, String description, long timeoutMillis,
                                BooleanSupplier condition, Runnable continuation) {
        long startedAt = System.currentTimeMillis();
        final long[] timerId = new long[1];
        timerId[0] = vertx.setPeriodic(25, timer -> {
            if (condition.getAsBoolean()) {
                vertx.cancelTimer(timerId[0]);
                continuation.run();
            } else if (System.currentTimeMillis() - startedAt >= timeoutMillis) {
                vertx.cancelTimer(timerId[0]);
                context.fail("Timed out waiting for " + description + " after " + timeoutMillis + " ms");
                async.complete();
            }
        });
    }

    private static class FakeConsumer {
        private final String id;
        private final MessageConsumer<Object> consumer;
        private final Promise<Void> notification;
        private long heartbeatTimerId;
        private io.vertx.core.Future<Void> heartbeatUpdate;

        private FakeConsumer(String id, MessageConsumer<Object> consumer, Promise<Void> notification) {
            this.id = id;
            this.consumer = consumer;
            this.notification = notification;
        }
    }

    @Test
    public void testMyQueuesSort(TestContext context) {
        Map<String, QueueProcessingState> myQueues = new HashMap<>();
        myQueues.put("queue-1", new QueueProcessingState(QueueState.READY, 500));
        myQueues.put("queue-2", new QueueProcessingState(QueueState.READY, 400));
        myQueues.put("queue-3", new QueueProcessingState(QueueState.READY, 300));
        myQueues.put("queue-4", new QueueProcessingState(QueueState.READY, 200));
        myQueues.put("queue-5", new QueueProcessingState(QueueState.READY, 100));
        QueueRegistryService queueRegistryService = redisQues.getQueueRegistryService();
        myQueues = queueRegistryService.getSortedMyQueueClone(myQueues);
        Iterator<Map.Entry<String, QueueProcessingState>> inherit = myQueues.entrySet().iterator();
        Map.Entry<String, QueueProcessingState> entry = inherit.next();
        Assert.assertEquals("queue-5", entry.getKey());
        Assert.assertEquals(100, entry.getValue().getLastRegisterRefreshedMillis());
        entry = inherit.next();
        Assert.assertEquals("queue-4", entry.getKey());
        Assert.assertEquals(200, entry.getValue().getLastRegisterRefreshedMillis());
        entry = inherit.next();
        Assert.assertEquals("queue-3", entry.getKey());
        Assert.assertEquals(300, entry.getValue().getLastRegisterRefreshedMillis());
        entry = inherit.next();
        Assert.assertEquals("queue-2", entry.getKey());
        Assert.assertEquals(400, entry.getValue().getLastRegisterRefreshedMillis());
        entry = inherit.next();
        Assert.assertEquals("queue-1", entry.getKey());
        Assert.assertEquals(500, entry.getValue().getLastRegisterRefreshedMillis());
    }

    @Test
    public void testUnregisterConsumers(TestContext context) {
        Async async = context.async();
        QueueRegistryService queueRegistryService = redisQues.getQueueRegistryService();
        List<MessageConsumer<?>> consumers = new ArrayList<>();
        consumers.add(vertx.eventBus().consumer("Test_Consumer_1", e -> {
            context.fail();
        }));
        consumers.add(vertx.eventBus().consumer("Test_Consumer_2", e -> {
            context.fail();
        }));

        queueRegistryService.unregisterAll(consumers).onComplete(event -> {
            vertx.eventBus().send("Test_Consumer_1", "");
            vertx.eventBus().send("Test_Consumer_2", "");
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
            async.complete();
        });
    }

    @Test
    public void testGracefulStop(TestContext context) {
        Async async = context.async();
        QueueRegistryService queueRegistryService = redisQues.getQueueRegistryService();
        queueRegistryService.gracefulStop(new Handler<Void>() {
            @Override
            public void handle(Void event) {
                async.complete();
            }
        });
    }

    @Test
    public void testUpdateTimestampsWithOverwriteScore(TestContext context) {
        Async async = context.async();
        flushAll();
        QueueRegistryService queueRegistryService = redisQues.getQueueRegistryService();
        jedis.zadd(redisQues.getKeyspaceHelper().getQueuesKey(), 1, "queue1-test-updatetimestamps");
        jedis.zadd(redisQues.getKeyspaceHelper().getQueuesKey(), 1, "queue3-test-updatetimestamps");
        jedis.zadd(redisQues.getKeyspaceHelper().getQueuesKey(), 1, "queue5-test-updatetimestamps");
        jedis.zadd(redisQues.getKeyspaceHelper().getQueuesKey(), 1, "queue7-test-updatetimestamps");
        List<String> queueNames = new ArrayList<>();
        queueNames.add("queue1-test-updatetimestamps");
        queueNames.add("queue2-test-updatetimestamps");
        queueNames.add("queue3-test-updatetimestamps");
        queueRegistryService.updateTimestampsWithOverwrite(queueNames).onComplete(event -> {
            if (event.failed()) {
                context.fail();
                return;
            }
            List<Response> result = event.result();
            context.assertEquals(queueNames.size(), result.size());
            context.assertEquals(1, result.get(0).toInteger());
            context.assertEquals(1, result.get(1).toInteger());
            context.assertEquals(1, result.get(2).toInteger());

            context.assertTrue(jedis.zscore(redisQues.getKeyspaceHelper().getQueuesKey(), "queue1-test-updatetimestamps") != 1);
            context.assertTrue(jedis.zscore(redisQues.getKeyspaceHelper().getQueuesKey(), "queue2-test-updatetimestamps") != 1);
            context.assertTrue(jedis.zscore(redisQues.getKeyspaceHelper().getQueuesKey(), "queue3-test-updatetimestamps") != 1);
            context.assertNull(jedis.zscore(redisQues.getKeyspaceHelper().getQueuesKey(), "queue4-test-updatetimestamps"));
            context.assertTrue(jedis.zscore(redisQues.getKeyspaceHelper().getQueuesKey(), "queue5-test-updatetimestamps") == 1);
            context.assertTrue(jedis.zscore(redisQues.getKeyspaceHelper().getQueuesKey(), "queue7-test-updatetimestamps") == 1);
            async.complete();
        });
    }

    @Test
    public void testBatchRefreshRegistration(TestContext context) {
        Async async = context.async();
        flushAll();

        jedis.set(redisQues.getKeyspaceHelper().getConsumersPrefix() + "queue1-test-batchregistry", redisQues.getUid());
        jedis.set(redisQues.getKeyspaceHelper().getConsumersPrefix() + "queue2-test-batchregistry", "another-value");
        jedis.set(redisQues.getKeyspaceHelper().getConsumersPrefix() + "queue4-test-batchregistry", redisQues.getUid());
        jedis.set(redisQues.getKeyspaceHelper().getConsumersPrefix() + "queue5-test-batchregistry", "another-value");
        QueueRegistryService queueRegistryService = redisQues.getQueueRegistryService();
        List<String> queueNames = new ArrayList<>();
        queueNames.add("queue1-test-batchregistry");
        queueNames.add("queue2-test-batchregistry");
        queueNames.add("queue3-test-batchregistry");
        queueNames.add("queue4-test-batchregistry");
        queueNames.add("queue5-test-batchregistry");
        queueRegistryService.batchRefreshRegistration(queueNames).onComplete(event -> {
            if (event.failed()) {
                context.fail();
                return;
            }
            List<Boolean> result = event.result();
            context.assertEquals(queueNames.size(), result.size());
            context.assertEquals(Boolean.TRUE, result.get(0));
            context.assertEquals(Boolean.FALSE, result.get(1));
            context.assertEquals(Boolean.FALSE, result.get(2));
            context.assertEquals(Boolean.TRUE, result.get(3));
            context.assertEquals(Boolean.FALSE, result.get(4));
            async.complete();
        });
    }

    @Test
    public void testPeriodicRefreshKeepsConsumingQueueTakenOverByAnotherOwner(TestContext context) {
        Async async = context.async();
        flushAll();
        String queueName = "queue-consuming-taken-over";
        jedis.set(redisQues.getKeyspaceHelper().getConsumersPrefix() + queueName, "another-owner");
        QueueRegistryService queueRegistryService = redisQues.getQueueRegistryService();
        QueueProcessingState consuming = new QueueProcessingState(QueueState.CONSUMING, System.currentTimeMillis());
        queueRegistryService.getQueueConsumerRunner().getMyQueues().put(queueName, consuming);

        // The periodic registration refresh runs every refreshPeriod (2s)
        vertx.setTimer(3500, timerId -> {
            assertInMyQueues(context, queueRegistryService, queueName, true);
            context.assertTrue(consuming.isOwnershipLost());
            async.complete();
        });
    }

    @Test
    public void testBatchCheckQueuesSize(TestContext context) {
        Async async = context.async();
        flushAll();
        QueueRegistryService queueRegistryService = redisQues.getQueueRegistryService();
        Map<String, String> queueNames = new LinkedHashMap<>();
        queueNames.put(redisQues.getKeyspaceHelper().getQueuesPrefix() + "queue1-test-batchsize", "queue1-test-batchsize");
        queueNames.put(redisQues.getKeyspaceHelper().getQueuesPrefix() + "queue2-test-batchsize", "queue2-test-batchsize");
        queueNames.put(redisQues.getKeyspaceHelper().getQueuesPrefix() + "queue0-test-batchsize", "queue0-test-batchsize");
        queueNames.put(redisQues.getKeyspaceHelper().getQueuesPrefix() + "queue3-test-batchsize", "queue3-test-batchsize");
        queueNames.put(redisQues.getKeyspaceHelper().getQueuesPrefix() + "queue4-test-batchsize", "queue4-test-batchsize");
        queueNames.put(redisQues.getKeyspaceHelper().getQueuesPrefix() + "queue5-test-batchsize", "queue5-test-batchsize");
        eventBusSend(buildAddQueueItemOperation("queue1-test-batchsize", "message_1-1"), e1 -> {
            eventBusSend(buildAddQueueItemOperation("queue1-test-batchsize", "message_1-2"), e2 -> {
                eventBusSend(buildAddQueueItemOperation("queue1-test-batchsize", "message_1-3"), e3 -> {
                    eventBusSend(buildAddQueueItemOperation("queue2-test-batchsize", "message_2-1"), e4 -> {
                        eventBusSend(buildAddQueueItemOperation("queue2-test-batchsize", "message_2-2"), e5 -> {
                            eventBusSend(buildAddQueueItemOperation("queue3-test-batchsize", "message_1-2"), e6 -> {
                                queueRegistryService.batchCheckQueuesSize(new ArrayList<>(queueNames.entrySet())).onComplete(event -> {
                                    if (event.failed()) {
                                        context.fail();
                                        return;
                                    }
                                    Map<String, Integer> result = event.result();
                                    context.assertEquals(queueNames.size(), result.size());
                                    context.assertTrue(result.containsKey("queue1-test-batchsize"));
                                    context.assertTrue(result.containsKey("queue2-test-batchsize"));
                                    context.assertTrue(result.containsKey("queue0-test-batchsize"));
                                    context.assertTrue(result.containsKey("queue3-test-batchsize"));
                                    context.assertTrue(result.containsKey("queue4-test-batchsize"));
                                    context.assertTrue(result.containsKey("queue5-test-batchsize"));

                                    context.assertEquals(3, result.get("queue1-test-batchsize"));
                                    context.assertEquals(2, result.get("queue2-test-batchsize"));
                                    context.assertEquals(0, result.get("queue0-test-batchsize"));
                                    context.assertEquals(1, result.get("queue3-test-batchsize"));
                                    context.assertEquals(0, result.get("queue4-test-batchsize"));
                                    context.assertEquals(0, result.get("queue5-test-batchsize"));
                                    async.complete();
                                });
                            });
                        });
                    });
                });
            });
        });
    }

    @Test
    public void testbatchCheckIfImStillTheRegisteredConsumer(TestContext context) {
        Async async = context.async();
        flushAll();
        jedis.set(redisQues.getKeyspaceHelper().getConsumersPrefix() + "queue-1", "consumer_id_1");
        jedis.set(redisQues.getKeyspaceHelper().getConsumersPrefix() + "queue-2", "consumer_id_1");
        jedis.set(redisQues.getKeyspaceHelper().getConsumersPrefix() + "queue-3", "consumer_id_1");
        jedis.set(redisQues.getKeyspaceHelper().getConsumersPrefix() + "queue-4", "consumer_id_2");
        jedis.set(redisQues.getKeyspaceHelper().getConsumersPrefix() + "queue-5", "consumer_id_3");
        jedis.set(redisQues.getKeyspaceHelper().getConsumersPrefix() + "queue-6", "");
        List<String> queuesToCheck = List.of("queue-1", "queue-2", "queue-3", "queue-5", "queue-6", "queue-7", "queue-8");

        QueueRegistryService queueRegistryService = redisQues.getQueueRegistryService();
        queueRegistryService.batchCheckIfImStillTheRegisteredConsumer(queuesToCheck, "consumer_id_1").onComplete(event -> {
            if (event.failed()) {
                context.fail();
                return;
            }
            final List<String> myQueueNames = event.result().entrySet()
                    .stream()
                    .filter(e -> Boolean.TRUE.equals(e.getValue()))
                    .map(Map.Entry::getKey)
                    .collect(Collectors.toList());

            final List<String> notMyQueueNames = event.result().entrySet()
                    .stream()
                    .filter(e -> Boolean.FALSE.equals(e.getValue()))
                    .map(Map.Entry::getKey)
                    .collect(Collectors.toList());

            final List<String> notExistQueueNames = event.result().entrySet()
                    .stream()
                    .filter(e -> null == e.getValue())
                    .map(Map.Entry::getKey)
                    .collect(Collectors.toList());
            context.assertEquals(3, myQueueNames.size());
            context.assertTrue(myQueueNames.contains("queue-1"));
            context.assertTrue(myQueueNames.contains("queue-2"));
            context.assertTrue(myQueueNames.contains("queue-3"));

            context.assertEquals(2, notMyQueueNames.size());
            context.assertTrue(notMyQueueNames.contains("queue-5"));
            context.assertTrue(notMyQueueNames.contains("queue-6"));

            context.assertEquals(2, notExistQueueNames.size());
            context.assertTrue(notExistQueueNames.contains("queue-7"));
            context.assertTrue(notExistQueueNames.contains("queue-8"));
            async.complete();

        });
    }

    @Test
    public void testGetAllValidConsumerIds(TestContext context) throws InterruptedException {
        Async async = context.async();
        flushAll();
        final long keyLiveTime = 3000;
        Thread.sleep(2000);
        jedis.zadd(redisQues.getKeyspaceHelper().getAliveConsumersKey(), System.currentTimeMillis() - 1000, "another-fake-id1");
        jedis.zadd(redisQues.getKeyspaceHelper().getAliveConsumersKey(), System.currentTimeMillis() - 500, "another-fake-id2");
        jedis.zadd(redisQues.getKeyspaceHelper().getAliveConsumersKey(), System.currentTimeMillis() - 1500, "another-fake-id3");
        jedis.zadd(redisQues.getKeyspaceHelper().getAliveConsumersKey(), 0, "another-fake-id4");
        jedis.zadd(redisQues.getKeyspaceHelper().getAliveConsumersKey(), 3500, "another-fake-id5");

        QueueRegistryService queueRegistryService = redisQues.getQueueRegistryService();
        queueRegistryService.getAllValidConsumerIds(keyLiveTime).onComplete(event -> {
            if (event.failed()) {
                context.fail();
                return;
            }
            List<String> result = event.result();
            context.assertEquals(4, result.size());
            context.assertTrue(result.contains("another-fake-id1"));
            context.assertTrue(result.contains("another-fake-id2"));
            context.assertTrue(result.contains("another-fake-id3"));
            // my self also need shows up after delays
            context.assertTrue(result.contains(redisQues.getUid()));
            try {
                Thread.sleep(2000);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
            queueRegistryService.getAllValidConsumerIds(keyLiveTime).onComplete(event1 -> {
                if (event1.failed()) {
                    context.fail();
                    return;
                }
                List<String> result1 = event1.result();
                context.assertEquals(2, result1.size());
                context.assertTrue(result1.contains("another-fake-id2"));
                // my self also need shows up after delays
                context.assertTrue(result1.contains(redisQues.getUid()));
                async.complete();
            });
        });
    }

    @Test
    public void testUpdateConsumerIdAndRemoveExpired(TestContext context) throws InterruptedException {
        Async async = context.async();
        final long keyLiveTime = 2000;
        flushAll();
        Thread.sleep(2000);
        jedis.zadd(redisQues.getKeyspaceHelper().getAliveConsumersKey(), System.currentTimeMillis() - 5000, "another-fake-id2");
        QueueRegistryService queueRegistryService = redisQues.getQueueRegistryService();
        queueRegistryService.updateConsumerIdAndRemoveExpired("another-fake-id1", keyLiveTime).onComplete(event -> {
            if (event.failed()) {
                context.fail();
                return;
            }
            queueRegistryService.getAllValidConsumerIds(keyLiveTime).onComplete(event1 -> {
                if (event1.failed()) {
                    context.fail();
                    return;
                }
                List<String> result1 = event1.result();
                context.assertEquals(2, result1.size());
                context.assertTrue(result1.contains("another-fake-id1"));
                // my self also need shows up after delays
                context.assertTrue(result1.contains(redisQues.getUid()));
                async.complete();
            });
        });
    }

    @Ignore // Can run at local only
    @Test
    public void testAliveConsumerListUpdate(TestContext context) {
        final String fakeConsumerId = UUID.randomUUID().toString();
        flushAll();
        QueueRegistryService queueRegistryService = redisQues.getQueueRegistryService();
        queueRegistryService.aliveConsumers.add(fakeConsumerId);
        Assert.assertEquals(2, queueRegistryService.aliveConsumers.size());
        waitMillis(5000);
        Assert.assertEquals(1, queueRegistryService.aliveConsumers.size());
        jedis.zadd(redisQues.getKeyspaceHelper().getAliveConsumersKey(), System.currentTimeMillis() - 2000, "another-fake-id1");
        jedis.zadd(redisQues.getKeyspaceHelper().getAliveConsumersKey(), System.currentTimeMillis() - 1000, "another-fake-id2");
        waitMillis(800);
        Assert.assertEquals(1, queueRegistryService.aliveConsumers.size());
        waitMillis(1500);
        Assert.assertEquals(3, queueRegistryService.aliveConsumers.size());
        waitMillis(1000);
        Assert.assertEquals(2, queueRegistryService.aliveConsumers.size());
        waitMillis(2000);
        Assert.assertEquals(1, queueRegistryService.aliveConsumers.size());
    }
}
