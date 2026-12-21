package org.swisspush.redisques.queue;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.vertx.core.AsyncResult;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.Message;
import io.vertx.core.eventbus.MessageConsumer;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.redis.client.Response;
import io.vertx.ext.unit.Async;
import io.vertx.ext.unit.TestContext;
import io.vertx.ext.unit.junit.Timeout;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.mockito.Mockito;
import org.swisspush.redisques.AbstractTestCase;
import org.swisspush.redisques.QueueState;
import org.swisspush.redisques.QueueStatsService;
import org.swisspush.redisques.RedisQues;
import org.swisspush.redisques.exception.RedisQuesExceptionFactory;
import org.swisspush.redisques.util.*;
import redis.clients.jedis.Jedis;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.swisspush.redisques.util.RedisquesAPI.BATCH_QUEUE;
import static org.swisspush.redisques.util.RedisquesAPI.ERROR;
import static org.swisspush.redisques.util.RedisquesAPI.OK;
import static org.swisspush.redisques.util.RedisquesAPI.STATUS;
import static org.swisspush.redisques.util.RedisquesAPI.buildAddQueueItemOperation;
import static org.swisspush.redisques.util.RedisquesAPI.buildEnqueueOperation;

public class QueueConsumerRunnerTest extends AbstractTestCase {
    private RedisQues redisQues;
    private TestMemoryUsageProvider memoryUsageProvider;

    private final String metricsIdentifier = "foo";

    @Rule
    public Timeout rule = Timeout.seconds(50);

    @After
    public void tearDown(TestContext context) {
        vertx.close(context.asyncAssertSuccess());
    }

    @Before
    public void deployRedisques(TestContext context) {
        vertx = Vertx.vertx();
        QueueConfigurationProvider.reset();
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
                .queueConfigCleanupInterval(1_000L)
                .build()
                .asJsonObject();

        MeterRegistry meterRegistry = new SimpleMeterRegistry();

        memoryUsageProvider = new TestMemoryUsageProvider(Optional.of(50));
        redisQues = RedisQues.builder()
                .withMemoryUsageProvider(memoryUsageProvider)
                .withRedisquesRedisquesConfigurationProvider(new DefaultRedisquesConfigurationProvider(vertx, config))
                .withMeterRegistry(meterRegistry)
                .build();

        redisQues.disableMigrationTool();
        vertx.deployVerticle(redisQues, new DeploymentOptions().setConfig(config), context.asyncAssertSuccess(event -> {
            deploymentId = event;
            keyspaceHelper = redisQues.getKeyspaceHelper();
            log.info("vert.x Deploy - {} was successful.", redisQues.getClass().getSimpleName());
            jedis = new Jedis("localhost", 6379, 5000);
        }));
    }

    @Test
    public void getQueueRescheduleRefreshPeriodWhileFailureCountIncreasedUntilExceedMaxRetryInterval(TestContext context) {
        final String queue = "queue1";

        // send message success (reset the failure count)
        context.assertEquals(0, redisQues.getQueueConsumerRunner().updateQueueFailureCountAndGetRetryInterval(queue, true), "The retry interval is wrong when failure count is 0.");

        // send message fail
        context.assertEquals(2, redisQues.getQueueConsumerRunner().updateQueueFailureCountAndGetRetryInterval(queue, false), "The retry interval is wrong when failure count is 1.");

        // send message fail
        context.assertEquals(7, redisQues.getQueueConsumerRunner().updateQueueFailureCountAndGetRetryInterval(queue, false), "The retry interval is wrong when failure count is 2.");

        // send message fail
        context.assertEquals(12, redisQues.getQueueConsumerRunner().updateQueueFailureCountAndGetRetryInterval(queue, false), "The retry interval is wrong when failure count is 3.");

        // send message fail
        context.assertEquals(17, redisQues.getQueueConsumerRunner().updateQueueFailureCountAndGetRetryInterval(queue, false), "The retry interval is wrong when failure count is 4.");

        // send message fail
        context.assertEquals(22, redisQues.getQueueConsumerRunner().updateQueueFailureCountAndGetRetryInterval(queue, false), "The retry interval is wrong when failure count is 5.");

        // send message fail
        context.assertEquals(27, redisQues.getQueueConsumerRunner().updateQueueFailureCountAndGetRetryInterval(queue, false), "The retry interval is wrong when failure count is 6.");

        // send message fail
        context.assertEquals(32, redisQues.getQueueConsumerRunner().updateQueueFailureCountAndGetRetryInterval(queue, false), "The retry interval is wrong when failure count is 7.");

        // send message fail
        context.assertEquals(37, redisQues.getQueueConsumerRunner().updateQueueFailureCountAndGetRetryInterval(queue, false), "The retry interval is wrong when failure count is 8.");

        // send message fail
        context.assertEquals(42, redisQues.getQueueConsumerRunner().updateQueueFailureCountAndGetRetryInterval(queue, false), "The retry interval is wrong when failure count is 9.");

        // send message fail
        context.assertEquals(47, redisQues.getQueueConsumerRunner().updateQueueFailureCountAndGetRetryInterval(queue, false), "The retry interval is wrong when failure count is 10.");

        // send message fail
        context.assertEquals(52, redisQues.getQueueConsumerRunner().updateQueueFailureCountAndGetRetryInterval(queue, false), "The retry interval is wrong when failure count is 11.");

        // already reach the max retry interval

        // send message fail
        context.assertEquals(52, redisQues.getQueueConsumerRunner().updateQueueFailureCountAndGetRetryInterval(queue, false), "The retry interval is wrong when failure count is 12.");
    }

    @Test
    public void getQueueRescheduleRefreshPeriodAfterProcessMessageFail(TestContext context) {
        final String queue = "queue1";

        // send message success (reset the failure count)
        context.assertEquals(0, redisQues.getQueueConsumerRunner().updateQueueFailureCountAndGetRetryInterval(queue, true), "The retry interval is wrong");

        // send message fail
        context.assertEquals(2, redisQues.getQueueConsumerRunner().updateQueueFailureCountAndGetRetryInterval(queue, false), "The retry interval is wrong");

        // send message fail
        context.assertEquals(7, redisQues.getQueueConsumerRunner().updateQueueFailureCountAndGetRetryInterval(queue, false), "The retry interval is wrong");
    }

    @Test
    public void getQueueRescheduleRefreshPeriodAfterProcessMessageSuccess(TestContext context) {
        final String queue = "queue1";

        // send message success (reset the failure count)
        context.assertEquals(0, redisQues.getQueueConsumerRunner().updateQueueFailureCountAndGetRetryInterval(queue, true), "The retry interval is wrong");

        // send message fail
        context.assertEquals(2, redisQues.getQueueConsumerRunner().updateQueueFailureCountAndGetRetryInterval(queue, false), "The retry interval is wrong");

        // send message success
        context.assertEquals(0, redisQues.getQueueConsumerRunner().updateQueueFailureCountAndGetRetryInterval(queue, true), "The retry interval is wrong");
    }

    @Test
    public void getRescheduleRefreshPeriodOfUnknownQueue(TestContext context) {
        final String queue = "unknownqueue";

        // send message success (reset the failure count)
        context.assertEquals(0, redisQues.getQueueConsumerRunner().updateQueueFailureCountAndGetRetryInterval(queue, true), "The retry interval is wrong");

        // send message fail
        context.assertEquals(2, redisQues.getQueueConsumerRunner().updateQueueFailureCountAndGetRetryInterval(queue, false), "The retry interval is wrong");

        // send message fail
        // still use the default refresh period
        context.assertEquals(2, redisQues.getQueueConsumerRunner().updateQueueFailureCountAndGetRetryInterval(queue, false), "The retry interval is wrong");
    }

    @Test
    public void testMultipleItemBatchDispatchSuccessWithoutLimit(TestContext context) {
        Async async = context.async();
        final AtomicInteger index = new AtomicInteger(0);
        flushAll();
        // Keep the normal consumer from dispatching the three items left after the capped batch.
        // processMultipleItems is called directly below and deliberately bypasses this queue lock.
        lockQueue("batch-queue-4.test");
        assertLockExists(context, "batch-queue-4.test");
        vertx.eventBus().consumer(RedisquesConfiguration.PROP_PROCESSOR_ADDRESS, (Handler<Message<JsonObject>>) event -> {
            JsonObject body = event.body();
            int dispatchIndex = index.get();
            log.info("Received '{}'", body);
            if (body == null) {
                context.fail("processor received an empty message at dispatch " + dispatchIndex);
            } else if (dispatchIndex == 0) {
                context.assertEquals("batch-queue-1.test", body.getString("queue"), "unexpected queue at dispatch 0");
                context.assertEquals(Boolean.TRUE, body.getBoolean(BATCH_QUEUE), "expected a batch dispatch at index 0");
                String payload = body.getString("payload");
                context.assertNotNull(payload, "missing batch payload at dispatch 0");
                if (payload != null) {
                    JsonArray batchItemsJsonObject = new JsonArray(payload);
                    context.assertEquals(3, batchItemsJsonObject.size());
                    // the order is important
                    context.assertEquals("message_1-1", batchItemsJsonObject.getString(0));
                    context.assertEquals("message_1-2", batchItemsJsonObject.getString(1));
                    context.assertEquals("message_1-3", batchItemsJsonObject.getString(2));
                }
            } else if (dispatchIndex == 1) {
                context.assertEquals("batch-queue-4.test", body.getString("queue"), "unexpected queue at dispatch 1");
                context.assertEquals(Boolean.TRUE, body.getBoolean(BATCH_QUEUE), "expected a batch dispatch at index 1");
                String payload = body.getString("payload");
                context.assertNotNull(payload, "missing batch payload at dispatch 1");
                if (payload != null) {
                    JsonArray batchItemsJsonObject = new JsonArray(payload);
                    context.assertEquals(5, batchItemsJsonObject.size());
                    // the order is important
                    context.assertEquals("message_4-1", batchItemsJsonObject.getString(0));
                    context.assertEquals("message_4-2", batchItemsJsonObject.getString(1));
                    context.assertEquals("message_4-3", batchItemsJsonObject.getString(2));
                    context.assertEquals("message_4-4", batchItemsJsonObject.getString(3));
                    context.assertEquals("message_4-5", batchItemsJsonObject.getString(4));
                }
            } else {
                context.fail("unexpected processor dispatch at index " + dispatchIndex + ": " + body);
            }
            event.reply(new JsonObject().put(STATUS, OK));
        });

        List<String[]> items = List.of(
                new String[]{"batch-queue-1.test", "message_1-1"},
                new String[]{"batch-queue-1.test", "message_1-2"},
                new String[]{"batch-queue-1.test", "message_1-3"},
                new String[]{"batch-queue-4.test", "message_4-1"},
                new String[]{"batch-queue-4.test", "message_4-2"},
                new String[]{"batch-queue-4.test", "message_4-3"},
                new String[]{"batch-queue-4.test", "message_4-4"},
                new String[]{"batch-queue-4.test", "message_4-5"},
                new String[]{"batch-queue-4.test", "message_4-6"},
                new String[]{"batch-queue-4.test", "message_4-7"},
                new String[]{"batch-queue-4.test", "message_4-8"}
        );

        addQueueItemsSequentially(items).onComplete(context.asyncAssertSuccess(e11 -> {
            assertQueuesCount(context, 2);
            assertQueueItemsCount(context, "batch-queue-1.test", 3);
            assertQueueItemsCount(context, "batch-queue-4.test", 8);
            redisQues.getQueueConsumerRunner().processMultipleItems("batch-queue-1.test", 5, 0, 0)
                    .onComplete(context.asyncAssertSuccess(event -> {
                        index.incrementAndGet();
                        redisQues.getQueueConsumerRunner().processMultipleItems("batch-queue-4.test", 5, 0, 0)
                                .onComplete(context.asyncAssertSuccess(event2 -> {
                                    assertQueuesCount(context, 1);
                                    assertQueueItemsCount(context, "batch-queue-1.test", 0);
                                    // Preserve the cap assertion: five items are dispatched and three remain.
                                    assertQueueItemsCount(context, "batch-queue-4.test", 3);
                                    async.complete();
                                }));
                    }));
        }));
    }

    @Test
    public void testMultipleItemBatchDispatchFailed(TestContext context) {
        Async async = context.async();
        final AtomicInteger index = new AtomicInteger(0);
        flushAll();
        vertx.eventBus().consumer(RedisquesConfiguration.PROP_PROCESSOR_ADDRESS, new Handler<Message<JsonObject>>() {
            @Override
            public void handle(Message<JsonObject> event) {
                log.info("Received '{}'", event.body());
                if (index.get() == 0) {
                    JsonArray batchItemsJsonObject = new JsonArray(event.body().getString("payload"));
                    context.assertTrue(Boolean.parseBoolean(event.body().getString(BATCH_QUEUE)));
                    context.assertEquals(3, batchItemsJsonObject.size());
                    // the order is important
                    context.assertEquals("message_1-1", batchItemsJsonObject.getString(0));
                    context.assertEquals("message_1-2", batchItemsJsonObject.getString(1));
                    context.assertEquals("message_1-3", batchItemsJsonObject.getString(2));
                } else if (index.get() == 1) {
                    JsonArray batchItemsJsonObject = new JsonArray(event.body().getString("payload"));
                    context.assertTrue(Boolean.parseBoolean(event.body().getString(BATCH_QUEUE)));
                    context.assertEquals(5, batchItemsJsonObject.size());
                    // the order is important
                    context.assertEquals("message_4-1", batchItemsJsonObject.getString(0));
                    context.assertEquals("message_4-2", batchItemsJsonObject.getString(1));
                    context.assertEquals("message_4-3", batchItemsJsonObject.getString(2));
                    context.assertEquals("message_4-4", batchItemsJsonObject.getString(3));
                    context.assertEquals("message_4-5", batchItemsJsonObject.getString(4));
                } else {
                    context.fail("unexpected index " + index);
                }
                event.reply(new JsonObject().put(STATUS, ERROR));
            }
        });
        List<String[]> items = List.of(
                new String[]{"batch-queue-1.test", "message_1-1"},
                new String[]{"batch-queue-1.test", "message_1-2"},
                new String[]{"batch-queue-1.test", "message_1-3"},
                new String[]{"batch-queue-4.test", "message_4-1"},
                new String[]{"batch-queue-4.test", "message_4-2"},
                new String[]{"batch-queue-4.test", "message_4-3"},
                new String[]{"batch-queue-4.test", "message_4-4"},
                new String[]{"batch-queue-4.test", "message_4-5"},
                new String[]{"batch-queue-4.test", "message_4-6"},
                new String[]{"batch-queue-4.test", "message_4-7"},
                new String[]{"batch-queue-4.test", "message_4-8"}
        );

        addQueueItemsSequentially(items).onComplete(e11 -> {
            assertQueuesCount(context, 2);
            assertQueueItemsCount(context, "batch-queue-1.test", 3);
            assertQueueItemsCount(context, "batch-queue-4.test", 8);
            String queueName = "batch-queue-1.test";
            redisQues.getQueueConsumerRunner().processMultipleItems(queueName, 5, 0, 0).onComplete(new Handler<AsyncResult<Void>>() {
                @Override
                public void handle(AsyncResult<Void> event) {
                    index.incrementAndGet();
                    String queueName = "batch-queue-4.test";
                    redisQues.getQueueConsumerRunner().processMultipleItems(queueName, 5, 0, 0).onComplete(new Handler<AsyncResult<Void>>() {
                        @Override
                        public void handle(AsyncResult<Void> event) {
                            assertQueuesCount(context, 2);
                            assertQueueItemsCount(context, "batch-queue-1.test", 3);
                            assertQueueItemsCount(context, "batch-queue-4.test", 8);
                            async.complete();
                        }
                    });
                }
            });
        });
    }

    @Test
    public void testMultipleItemBatchDispatchStopsWhenMethodDiffers(TestContext context) {
        Async async = context.async();
        final String queueName = "batch-queue-method.test";
        final AtomicInteger index = new AtomicInteger(0);
        final String postItem = new JsonObject().put("method", "POST").put("uri", "/foo").encode();
        final String getItem = new JsonObject().put("method", "GET").put("uri", "/foo").encode();
        flushAll();
        // This test manually invokes processMultipleItems; hold off the automatic consumer path.
        lockQueue(queueName);
        assertLockExists(context, queueName);
        vertx.eventBus().consumer(RedisquesConfiguration.PROP_PROCESSOR_ADDRESS, (Handler<Message<JsonObject>>) event -> {
            if (!Boolean.parseBoolean(event.body().getString("batchQueue"))) {
                context.fail("unexpected non-batch processor request for " + queueName);
                event.fail(1, "unexpected non-batch processor request");
                return;
            }

            context.assertEquals(queueName, event.body().getString("queue"));
            JsonArray itemsJsonArray = new JsonArray(event.body().getString("payload"));
            if (index.get() == 0) {
                // 1st dispatch: leading 2 matching POST items, stops before the GET item
                context.assertEquals(2, itemsJsonArray.size());
                context.assertEquals(postItem, itemsJsonArray.getString(0));
                context.assertEquals(postItem, itemsJsonArray.getString(1));
            } else if (index.get() == 1) {
                // 2nd dispatch: the GET item alone, stops right away because the next item is POST
                context.assertEquals(1, itemsJsonArray.size());
                context.assertEquals(getItem, itemsJsonArray.getString(0));
            } else if (index.get() == 2) {
                // 3rd dispatch: remaining 2 POST items all match, dispatched together
                context.assertEquals(2, itemsJsonArray.size());
                context.assertEquals(postItem, itemsJsonArray.getString(0));
                context.assertEquals(postItem, itemsJsonArray.getString(1));
            } else {
                context.fail("unexpected index " + index);
            }
            event.reply(new JsonObject().put(STATUS, OK));
        });

        List<String[]> items = List.of(
                new String[]{queueName, postItem},
                new String[]{queueName, postItem},
                new String[]{queueName, getItem},
                new String[]{queueName, postItem},
                new String[]{queueName, postItem}
        );

        addQueueItemsSequentially(items).onComplete(e11 -> {
            assertQueuesCount(context, 1);
            assertQueueItemsCount(context, queueName, 5);
            redisQues.getQueueConsumerRunner().processMultipleItems(queueName, 5, 0, 0).onComplete(event1 -> {
                // the batch stopped after the leading 2 matching items because the 3rd item's method differs
                assertQueueItemsCount(context, queueName, 3);
                index.incrementAndGet();
                redisQues.getQueueConsumerRunner().processMultipleItems(queueName, 5, 0, 0).onComplete(event2 -> {
                    // the GET item was dispatched alone since it differs from the following POST items
                    assertQueueItemsCount(context, queueName, 2);
                    index.incrementAndGet();
                    redisQues.getQueueConsumerRunner().processMultipleItems(queueName, 5, 0, 0).onComplete(event3 -> {
                        // all remaining items share the same method/uri, so they are dispatched together
                        assertQueuesCount(context, 0);
                        assertQueueItemsCount(context, queueName, 0);
                        async.complete();
                    });
                });
            });
        });
    }

    @Test
    public void testMultipleItemBatchDispatchStopsWhenUriDiffers(TestContext context) {
        Async async = context.async();
        final String queueName = "batch-queue-uri.test";
        final AtomicInteger index = new AtomicInteger(0);
        final String fooItem = new JsonObject().put("method", "POST").put("uri", "/foo").encode();
        final String barItem = new JsonObject().put("method", "POST").put("uri", "/bar").encode();
        flushAll();
        // This test manually invokes processMultipleItems; hold off the automatic consumer path.
        lockQueue(queueName);
        assertLockExists(context, queueName);
        vertx.eventBus().consumer(RedisquesConfiguration.PROP_PROCESSOR_ADDRESS, (Handler<Message<JsonObject>>) event -> {
            if (!Boolean.parseBoolean(event.body().getString("batchQueue"))) {
                context.fail("unexpected non-batch processor request for " + queueName);
                event.fail(1, "unexpected non-batch processor request");
                return;
            }

            context.assertEquals(queueName, event.body().getString("queue"));
            JsonArray itemsJsonArray = new JsonArray(event.body().getString("payload"));
            if (index.get() == 0) {
                // 1st dispatch: leading 2 matching "/foo" items, stops before the "/bar" item
                context.assertEquals(2, itemsJsonArray.size());
                context.assertEquals(fooItem, itemsJsonArray.getString(0));
                context.assertEquals(fooItem, itemsJsonArray.getString(1));
            } else if (index.get() == 1) {
                // 2nd dispatch: the "/bar" item alone, stops right away because the next item is "/foo"
                context.assertEquals(1, itemsJsonArray.size());
                context.assertEquals(barItem, itemsJsonArray.getString(0));
            } else if (index.get() == 2) {
                // 3rd dispatch: remaining 3 "/foo" items all match, dispatched together
                context.assertEquals(3, itemsJsonArray.size());
                context.assertEquals(fooItem, itemsJsonArray.getString(0));
                context.assertEquals(fooItem, itemsJsonArray.getString(1));
                context.assertEquals(fooItem, itemsJsonArray.getString(2));
            } else {
                context.fail("unexpected index " + index);
            }
            event.reply(new JsonObject().put(STATUS, OK));
        });

        List<String[]> items = List.of(
                new String[]{queueName, fooItem},
                new String[]{queueName, fooItem},
                new String[]{queueName, barItem},
                new String[]{queueName, fooItem},
                new String[]{queueName, fooItem},
                new String[]{queueName, fooItem}
        );

        addQueueItemsSequentially(items).onComplete(e11 -> {
            assertQueuesCount(context, 1);
            assertQueueItemsCount(context, queueName, 6);
            redisQues.getQueueConsumerRunner().processMultipleItems(queueName, 5, 0, 0).onComplete(event1 -> {
                // the batch stopped after the leading 2 matching items because the 3rd item's uri differs
                // (lrange only inspected the first 5 items, capped by maximumItemInBatchDispatch)
                assertQueueItemsCount(context, queueName, 4);
                index.incrementAndGet();
                redisQues.getQueueConsumerRunner().processMultipleItems(queueName, 5, 0, 0).onComplete(event2 -> {
                    // the "/bar" item was dispatched alone since it differs from the following "/foo" items
                    assertQueueItemsCount(context, queueName, 3);
                    index.incrementAndGet();
                    redisQues.getQueueConsumerRunner().processMultipleItems(queueName, 5, 0, 0).onComplete(event3 -> {
                        // all remaining items share the same method/uri, so they are dispatched together
                        assertQueuesCount(context, 0);
                        assertQueueItemsCount(context, queueName, 0);
                        async.complete();
                    });
                });
            });
        });
    }

    @Test
    public void testMultipleItemBatchDispatchStopsWhenUriMissing(TestContext context) {
        Async async = context.async();
        final String queueName = "batch-queue-missing-uri.test";
        final AtomicInteger index = new AtomicInteger(0);
        final String getItem = new JsonObject().put("method", "GET").put("uri", "/foo").encode();
        final String postItem = new JsonObject().put("method", "POST").put("uri", "/foo").encode();
        final String postItemWithNoUri = new JsonObject().put("method", "POST").encode();
        flushAll();
        // This test manually invokes processMultipleItems; hold off the automatic consumer path.
        lockQueue(queueName);
        assertLockExists(context, queueName);
        vertx.eventBus().consumer(RedisquesConfiguration.PROP_PROCESSOR_ADDRESS, (Handler<Message<JsonObject>>) event -> {
            if (!Boolean.parseBoolean(event.body().getString("batchQueue"))) {
                context.fail("unexpected non-batch processor request for " + queueName);
                event.fail(1, "unexpected non-batch processor request");
                return;
            }

            context.assertEquals(queueName, event.body().getString("queue"));
            JsonArray itemsJsonArray = new JsonArray(event.body().getString("payload"));
            if (index.get() == 0) {
                // 1st dispatch: leading 2 matching POST /foo items, stops before the GET item
                context.assertEquals(2, itemsJsonArray.size());
                context.assertEquals(postItem, itemsJsonArray.getString(0));
                context.assertEquals(postItem, itemsJsonArray.getString(1));
            } else if (index.get() == 1) {
                // 2nd dispatch: the GET item alone, stops right away because the item without uri differs
                context.assertEquals(1, itemsJsonArray.size());
                context.assertEquals(getItem, itemsJsonArray.getString(0));
            } else if (index.get() == 2) {
                // 3rd dispatch: the item without uri alone, stops right away because the next item has a uri
                context.assertEquals(1, itemsJsonArray.size());
                context.assertEquals(postItemWithNoUri, itemsJsonArray.getString(0));
            } else if (index.get() == 3) {
                // 4th dispatch: the trailing POST /foo item dispatched alone
                context.assertEquals(1, itemsJsonArray.size());
                context.assertEquals(postItem, itemsJsonArray.getString(0));
            } else {
                context.fail("unexpected index " + index);
            }
            event.reply(new JsonObject().put(STATUS, OK));
        });

        List<String[]> items = List.of(
                new String[]{queueName, postItem},
                new String[]{queueName, postItem},
                new String[]{queueName, getItem},
                new String[]{queueName, postItemWithNoUri},
                new String[]{queueName, postItem}
        );

        addQueueItemsSequentially(items).onComplete(e11 -> {
            assertQueuesCount(context, 1);
            assertQueueItemsCount(context, queueName, 5);
            redisQues.getQueueConsumerRunner().processMultipleItems(queueName, 5, 0, 0).onComplete(event1 -> {
                // the batch stopped after the leading 2 matching items because the 3rd item's method differs
                assertQueueItemsCount(context, queueName, 3);
                index.incrementAndGet();
                redisQues.getQueueConsumerRunner().processMultipleItems(queueName, 5, 0, 0).onComplete(event2 -> {
                    // the GET item was dispatched alone since the item without uri differs from it
                    assertQueueItemsCount(context, queueName, 2);
                    index.incrementAndGet();
                    redisQues.getQueueConsumerRunner().processMultipleItems(queueName, 5, 0, 0).onComplete(event3 -> {
                        // the item without uri was dispatched alone since it differs from the following POST /foo item
                        assertQueueItemsCount(context, queueName, 1);
                        index.incrementAndGet();
                        redisQues.getQueueConsumerRunner().processMultipleItems(queueName, 5, 0, 0).onComplete(event4 -> {
                            // the trailing item is dispatched on its own
                            assertQueuesCount(context, 0);
                            assertQueueItemsCount(context, queueName, 0);
                            async.complete();
                        });
                    });
                });
            });
        });
    }

    @Test
    public void testMultipleItemBatchDispatchSuccessWithMinimum(TestContext context) {
        Async async = context.async();
        final AtomicInteger index = new AtomicInteger(0);
        final String queueName = "batch-queue-1.test";
        flushAll();
        vertx.eventBus().consumer(RedisquesConfiguration.PROP_PROCESSOR_ADDRESS, (Handler<Message<JsonObject>>) event -> {
            log.info("Received '{}'", event.body());
            if (index.get() == 0) {
                context.fail("Should no dispatch");
            } else if (index.get() == 1) {
                JsonArray batchItemsJsonObject = new JsonArray(event.body().getString("payload"));
                context.assertTrue(Boolean.parseBoolean(event.body().getString(BATCH_QUEUE)));
                context.assertEquals(4, batchItemsJsonObject.size());
                // the order is important
                context.assertEquals("message_1-1", batchItemsJsonObject.getString(0));
                context.assertEquals("message_1-2", batchItemsJsonObject.getString(1));
                context.assertEquals("message_1-3", batchItemsJsonObject.getString(2));
                context.assertEquals("message_1-4", batchItemsJsonObject.getString(3));
            } else {
                context.fail("unexpected index " + index);
            }
            event.reply(new JsonObject().put(STATUS, OK));
        });

        List<String[]> items = List.of(
                new String[]{queueName, "message_1-1"},
                new String[]{queueName, "message_1-2"},
                new String[]{queueName, "message_1-3"}
        );

        addQueueItemsSequentially(items).onComplete(e11 -> {
            assertQueuesCount(context, 1);
            assertQueueItemsCount(context, queueName, 3);
            redisQues.getQueueConsumerRunner().processMultipleItems(queueName, 5, 4, 0).onComplete(new Handler<AsyncResult<Void>>() {
                @Override
                public void handle(AsyncResult<Void> event) {
                    index.incrementAndGet();
                    eventBusSend(buildAddQueueItemOperation(queueName, "message_1-4"), e1 -> {
                        redisQues.getQueueConsumerRunner().processMultipleItems(queueName, 5, 4, 0).onComplete(new Handler<AsyncResult<Void>>() {
                            @Override
                            public void handle(AsyncResult<Void> event) {
                                assertQueuesCount(context, 0);
                                assertQueueItemsCount(context, queueName, 0);
                                async.complete();
                            }
                        });
                    });
                }
            });
        });
    }

    @Test
    public void testMultipleItemBatchDispatchSuccessWithMinimumAndTimeout(TestContext context) {
        Async async = context.async();
        final AtomicInteger index = new AtomicInteger(0);
        final String queueName = "batch-queue-1.test";
        flushAll();
        vertx.eventBus().consumer(RedisquesConfiguration.PROP_PROCESSOR_ADDRESS, (Handler<Message<JsonObject>>) event -> {
            log.info("Received '{}'", event.body());
            if (index.get() == 0) {
                context.fail("Should no dispatch");
            } else if (index.get() == 1) {
                context.fail("Should no dispatch");
            } else if (index.get() == 2) {
                context.fail("Should no dispatch");
            } else if (index.get() == 3) {
                JsonArray batchItemsJsonObject = new JsonArray(event.body().getString("payload"));
                context.assertTrue(Boolean.parseBoolean(event.body().getString(BATCH_QUEUE)));
                context.assertEquals(3, batchItemsJsonObject.size());
                // the order is important
                context.assertEquals("message_1-1", batchItemsJsonObject.getString(0));
                context.assertEquals("message_1-2", batchItemsJsonObject.getString(1));
                context.assertEquals("message_1-3", batchItemsJsonObject.getString(2));
            } else {
                context.fail("unexpected index " + index);
            }
            event.reply(new JsonObject().put(STATUS, OK));
        });

        List<String[]> items = List.of(
                new String[]{queueName, "message_1-1"},
                new String[]{queueName, "message_1-2"},
                new String[]{queueName, "message_1-3"}
        );
        // mock the consume function mark this queue is in consuming
        redisQues.getQueueConsumerRunner().getMyQueues().put(queueName, new QueueProcessingState(QueueState.CONSUMING, System.currentTimeMillis()));
        addQueueItemsSequentially(items).onComplete(e11 -> {
            assertQueuesCount(context, 1);
            assertQueueItemsCount(context, queueName, 3);
            redisQues.getQueueConsumerRunner().processMultipleItems(queueName, 5, 4, 3).onComplete(event -> {
                index.incrementAndGet();
                vertx.setTimer(1000, new Handler<Long>() {
                    @Override
                    public void handle(Long event) {
                        index.incrementAndGet();
                        vertx.setTimer(1000, new Handler<Long>() {
                            @Override
                            public void handle(Long event) {
                                index.incrementAndGet();
                                vertx.setTimer(1100, new Handler<Long>() {
                                    @Override
                                    public void handle(Long event) {
                                        redisQues.getQueueConsumerRunner().processMultipleItems(queueName, 5, 4, 3).onComplete(event1 -> {
                                            assertQueuesCount(context, 0);
                                            assertQueueItemsCount(context, queueName, 0);
                                            async.complete();
                                        });
                                    }
                                });
                            }
                        });
                    }
                });
            });
        });
    }

    /**
     * Reproducer: a transient Redis failure (e.g. "Redis waiting queue is full") while reading
     * a queue item must not leave the queue stuck in state CONSUMING forever.
     */
    @Test
    public void testQueueRecoversAfterRedisFailureWhileReadingQueue(TestContext context) {
        Async async = context.async();
        flushAll();
        final String queueName = "read-failure-queue";
        final String queueKey = keyspaceHelper.getQueuesPrefix() + queueName;

        QueueConsumerRunner runner = redisQues.getQueueConsumerRunner();
        RedisService redisServiceSpy = Mockito.spy(runner.getRedisService());
        Mockito.doReturn(Future.failedFuture(new IllegalStateException("Redis waiting queue is full")))
                .doCallRealMethod()
                .when(redisServiceSpy).lindex(queueKey, "0");
        runner.setRedisService(redisServiceSpy);

        vertx.eventBus().consumer(PROCESSOR_ADDRESS, (Handler<Message<JsonObject>>) event -> {
            context.assertEquals(queueName, event.body().getString("queue"));
            context.assertEquals("hello", event.body().getString("payload"));
            event.reply(new JsonObject().put(STATUS, OK));
            // item removal and state reset happen asynchronously after the reply
            vertx.setPeriodic(100, timerId -> {
                QueueProcessingState state = runner.getMyQueues().get(queueName);
                if (jedis.llen(queueKey) == 0 && state != null && state.getState() == QueueState.READY) {
                    vertx.cancelTimer(timerId);
                    if (!async.isCompleted()) {
                        async.complete();
                    }
                }
            });
        });

        eventBusSend(buildEnqueueOperation(queueName, "hello"), context.asyncAssertSuccess());

        vertx.setTimer(15_000, t -> {
            if (!async.isCompleted()) {
                QueueProcessingState state = runner.getMyQueues().get(queueName);
                context.fail("Queue item was not processed and removed after a Redis failure. Queue state: "
                        + (state == null ? null : state.getState()) + ", items left: " + jedis.llen(queueKey));
            }
        });
    }

    private Future<Void> addQueueItemsSequentially(List<String[]> items) {
        Promise<Void> promise = Promise.promise();
        addQueueItemsSequentially(items, 0, promise);
        return promise.future();
    }

    private void addQueueItemsSequentially(List<String[]> items, int index, Promise<Void> promise) {
        if (index >= items.size()) {
            promise.complete();
            return;
        }

        String queue = items.get(index)[0];
        String message = items.get(index)[1];

        eventBusSend(buildAddQueueItemOperation(queue, message), ar -> {
            if (ar.failed()) {
                promise.fail(ar.cause());
                return;
            }

            addQueueItemsSequentially(items, index + 1, promise);
        });
    }

    private void registerQueueOwnership(String queueName) {
        jedis.setex(getConsumersRedisKeyPrefix() + queueName, 30, keyspaceHelper.getVerticleUid());
    }

    @Test
    public void releaseQueueIfReadyAndOwnedControlPath_ReleasesReadyQueue(TestContext context) {
        Async async = context.async();
        String queueName = "release-ready-queue.test";
        String targetOwner = "consumer-target";
        redisQues.getQueueConsumerRunner().getMyQueues().put(queueName, new QueueProcessingState(QueueState.READY, System.currentTimeMillis()));
        jedis.setex(getConsumersRedisKeyPrefix() + queueName, 30, targetOwner);

        vertx.eventBus().request(keyspaceHelper.getQueueRebalanceControlAddress(),
                new JsonObject()
                        .put("queueName", queueName)
                        .put("expectedOwner", targetOwner))
                .onComplete(context.asyncAssertSuccess((Message<Object> reply) -> {
                    context.assertTrue((Boolean) reply.body());
                    context.assertFalse(redisQues.getQueueConsumerRunner().getMyQueues().containsKey(queueName));
                    context.assertEquals(targetOwner, jedis.get(getConsumersRedisKeyPrefix() + queueName));
                    async.complete();
                }));
    }

    @Test
    public void releaseQueueIfReadyAndOwnedControlPath_DoesNotReleaseNonReadyQueue(TestContext context) {
        Async async = context.async();
        String queueName = "release-busy-queue.test";
        String targetOwner = "consumer-target";
        redisQues.getQueueConsumerRunner().getMyQueues().put(queueName, new QueueProcessingState(QueueState.CONSUMING, System.currentTimeMillis()));
        jedis.setex(getConsumersRedisKeyPrefix() + queueName, 30, targetOwner);

        vertx.eventBus().request(keyspaceHelper.getQueueRebalanceControlAddress(),
                new JsonObject()
                        .put("queueName", queueName)
                        .put("expectedOwner", targetOwner))
                .onComplete(context.asyncAssertSuccess((Message<Object> reply) -> {
                    context.assertFalse((Boolean) reply.body());
                    context.assertTrue(redisQues.getQueueConsumerRunner().getMyQueues().containsKey(queueName));
                    context.assertEquals(targetOwner, jedis.get(getConsumersRedisKeyPrefix() + queueName));
                    async.complete();
                }));
    }

    @Test
    public void releaseQueueIfReadyAndOwned_IsIdempotent(TestContext context) {
        Async async = context.async();
        String queueName = "release-idempotent-queue.test";
        String targetOwner = "consumer-target";
        redisQues.getQueueConsumerRunner().getMyQueues().put(queueName, new QueueProcessingState(QueueState.READY, System.currentTimeMillis()));
        jedis.setex(getConsumersRedisKeyPrefix() + queueName, 30, targetOwner);

        redisQues.getQueueConsumerRunner().releaseQueueIfReadyAndOwned(queueName, targetOwner).onComplete(
                context.asyncAssertSuccess((Boolean released) -> {
                    context.assertTrue(released);
                    context.assertEquals(targetOwner, jedis.get(getConsumersRedisKeyPrefix() + queueName));
                    redisQues.getQueueConsumerRunner().releaseQueueIfReadyAndOwned(queueName, targetOwner).onComplete(
                            context.asyncAssertSuccess((Boolean releasedAgain) -> {
                                context.assertTrue(releasedAgain);
                                context.assertEquals(targetOwner, jedis.get(getConsumersRedisKeyPrefix() + queueName));
                                async.complete();
                            }));
                }));
    }

    @Test
    public void claimQueueForRebalanceControlPath_DoesNotTriggerConsumeUntilActivated(TestContext context) {
        Async async = context.async();
        String queueName = "claim-trigger-queue.test";
        String sourceOwner = "consumer-source";
        jedis.rpush(getQueuesRedisKeyPrefix() + queueName, "message-1");
        jedis.setex(getConsumersRedisKeyPrefix() + queueName, 30, sourceOwner);

        AtomicBoolean consumed = new AtomicBoolean(false);
        vertx.eventBus().consumer(RedisquesConfiguration.PROP_PROCESSOR_ADDRESS, (Handler<Message<JsonObject>>) event -> {
            if (!queueName.equals(event.body().getString("queue"))) {
                event.reply(new JsonObject().put(STATUS, OK));
                return;
            }
            context.assertEquals("message-1", event.body().getString("payload"));
            consumed.set(true);
            event.reply(new JsonObject().put(STATUS, OK));
            async.complete();
        });

        vertx.eventBus().request(keyspaceHelper.getQueueRebalanceControlAddress(),
                new JsonObject()
                        .put("action", "claim")
                        .put("queueName", queueName)
                        .put("expectedOwner", sourceOwner))
                .onComplete(context.asyncAssertSuccess((Message<Object> claimReply) -> {
                    context.assertTrue((Boolean) claimReply.body());
                    context.assertEquals(keyspaceHelper.getVerticleUid(), jedis.get(getConsumersRedisKeyPrefix() + queueName));
                    context.assertTrue(redisQues.getQueueConsumerRunner().getMyQueues().get(queueName).isRebalancePending());

                    redisQues.getQueueConsumerRunner().consume(queueName).onComplete(context.asyncAssertSuccess(v ->
                            vertx.setTimer(300, timerId -> {
                                context.assertFalse(consumed.get());

                                vertx.eventBus().request(keyspaceHelper.getQueueRebalanceControlAddress(),
                                        new JsonObject()
                                                .put("action", "activate")
                                                .put("queueName", queueName))
                                        .onComplete(context.asyncAssertSuccess((Message<Object> activateReply) ->
                                                context.assertTrue((Boolean) activateReply.body())));
                            })));
                }));
    }

    @Test
    public void consume_ActivatesStalePendingClaimWhenPreviousOwnerConfirmsRelease(TestContext context) {
        Async async = context.async();
        String queueName = "stale-pending-activate.test";
        String sourceOwner = "consumer-source";
        jedis.rpush(getQueuesRedisKeyPrefix() + queueName, "message-1");
        jedis.setex(getConsumersRedisKeyPrefix() + queueName, 30, sourceOwner);
        redisQues.getQueueConsumerRunner().setRebalancePendingRecoveryMillis(0);

        vertx.eventBus().consumer(keyspaceHelper.queueRebalanceControlAddressFor(sourceOwner), (Handler<Message<JsonObject>>) msg -> {
            context.assertEquals("release", msg.body().getString("action"));
            context.assertEquals(queueName, msg.body().getString("queueName"));
            context.assertEquals(keyspaceHelper.getVerticleUid(), msg.body().getString("expectedOwner"));
            msg.reply(true);
        });
        vertx.eventBus().consumer(RedisquesConfiguration.PROP_PROCESSOR_ADDRESS, (Handler<Message<JsonObject>>) event -> {
            if (queueName.equals(event.body().getString("queue"))) {
                context.assertEquals("message-1", event.body().getString("payload"));
                async.complete();
            }
            event.reply(new JsonObject().put(STATUS, OK));
        });

        vertx.eventBus().request(keyspaceHelper.getQueueRebalanceControlAddress(),
                new JsonObject().put("action", "claim").put("queueName", queueName).put("expectedOwner", sourceOwner))
                .onComplete(context.asyncAssertSuccess((Message<Object> claimReply) -> {
                    context.assertTrue((Boolean) claimReply.body());
                    redisQues.getQueueConsumerRunner().consume(queueName);
                }));
    }

    @Test
    public void claimQueueForRebalance_IsVisibleInFreshnessFilteredRunningStates(TestContext context) {
        Async async = context.async();
        String queueName = "claim-fresh-queue.test";
        String sourceOwner = "consumer-source";
        jedis.setex(getConsumersRedisKeyPrefix() + queueName, 30, sourceOwner);
        String replyAddress = "running-state-reply-" + UUID.randomUUID();
        // The local event bus registers the consumer synchronously, so there is no registration to wait for.
        vertx.eventBus().<JsonObject>consumer(replyAddress, message -> {
            JsonObject state = message.body().getJsonObject("queues").getJsonObject(queueName);
            context.assertNotNull(state, "freshly claimed queue must not be filtered out as stale");
            context.assertTrue(state.getBoolean("rebalancePending", false));
            async.complete();
        });
        redisQues.getQueueConsumerRunner().claimQueueForRebalance(queueName, sourceOwner)
                .onComplete(context.asyncAssertSuccess(claimed -> {
                    context.assertTrue(claimed);
                    vertx.eventBus().publish(keyspaceHelper.getQueueRunningStateKey(), new JsonObject()
                            .put("reply", replyAddress)
                            .put(RedisquesAPI.GET_QUEUE_RUNNING_STATES_LAST_UPDATE_WITHIN_MS, 60_000L));
                }));
    }

    @Test
    public void consume_AdoptsQueueRestoredToThisConsumerAfterLocalStateWasDropped(TestContext context) {
        Async async = context.async();
        String queueName = "adopt-restored-queue.test";
        jedis.rpush(getQueuesRedisKeyPrefix() + queueName, "message-1");
        registerQueueOwnership(queueName);
        context.assertFalse(redisQues.getQueueConsumerRunner().getMyQueues().containsKey(queueName));

        vertx.eventBus().consumer(RedisquesConfiguration.PROP_PROCESSOR_ADDRESS, (Handler<Message<JsonObject>>) event -> {
            if (queueName.equals(event.body().getString("queue"))) {
                context.assertEquals("message-1", event.body().getString("payload"));
                async.complete();
            }
            event.reply(new JsonObject().put(STATUS, OK));
        });

        redisQues.getQueueConsumerRunner().consume(queueName);
    }

    @Test
    public void consume_AbandonsStalePendingClaimWhenPreviousOwnerDeniesRelease(TestContext context) {
        Async async = context.async();
        String queueName = "stale-pending-abandon.test";
        String sourceOwner = "consumer-source";
        jedis.rpush(getQueuesRedisKeyPrefix() + queueName, "message-1");
        jedis.setex(getConsumersRedisKeyPrefix() + queueName, 30, sourceOwner);
        redisQues.getQueueConsumerRunner().setRebalancePendingRecoveryMillis(0);
        // Keep the source owner alive, otherwise the re-notification after the rollback deletes the restored owner key
        // and lets this instance register itself again.
        jedis.zadd(keyspaceHelper.getAliveConsumersKey(), System.currentTimeMillis(), sourceOwner);
        redisQues.getQueueRegistryService().aliveConsumers.add(sourceOwner);

        vertx.eventBus().consumer(keyspaceHelper.queueRebalanceControlAddressFor(sourceOwner),
                (Handler<Message<JsonObject>>) msg -> msg.reply(false));

        vertx.eventBus().request(keyspaceHelper.getQueueRebalanceControlAddress(),
                new JsonObject().put("action", "claim").put("queueName", queueName).put("expectedOwner", sourceOwner))
                .onComplete(context.asyncAssertSuccess((Message<Object> claimReply) -> {
                    context.assertTrue((Boolean) claimReply.body());
                    redisQues.getQueueConsumerRunner().consume(queueName).onComplete(context.asyncAssertSuccess(v -> {
                        context.assertEquals(sourceOwner, jedis.get(getConsumersRedisKeyPrefix() + queueName));
                        context.assertFalse(redisQues.getQueueConsumerRunner().getMyQueues().containsKey(queueName));
                        async.complete();
                    }));
                }));
    }

    @Test
    public void consume_KeepsStalePendingClaimWhenPreviousOwnerIsUnreachableButAlive(TestContext context) {
        Async async = context.async();
        String queueName = "stale-pending-unreachable.test";
        String sourceOwner = "consumer-unreachable";
        jedis.setex(getConsumersRedisKeyPrefix() + queueName, 30, sourceOwner);
        jedis.zadd(keyspaceHelper.getAliveConsumersKey(), System.currentTimeMillis(), sourceOwner);
        redisQues.getQueueConsumerRunner().setRebalancePendingRecoveryMillis(0);

        vertx.eventBus().request(keyspaceHelper.getQueueRebalanceControlAddress(),
                new JsonObject().put("action", "claim").put("queueName", queueName).put("expectedOwner", sourceOwner))
                .onComplete(context.asyncAssertSuccess((Message<Object> claimReply) -> {
                    context.assertTrue((Boolean) claimReply.body());
                    redisQues.getQueueConsumerRunner().consume(queueName).onComplete(context.asyncAssertSuccess(v -> {
                        context.assertEquals(keyspaceHelper.getVerticleUid(), jedis.get(getConsumersRedisKeyPrefix() + queueName));
                        context.assertTrue(redisQues.getQueueConsumerRunner().getMyQueues().get(queueName).isRebalancePending());
                        async.complete();
                    }));
                }));
    }

    @Test
    public void consume_ActivatesStalePendingClaimWhenPreviousOwnerIsGone(TestContext context) {
        Async async = context.async();
        String queueName = "stale-pending-gone.test";
        String sourceOwner = "consumer-dead";
        jedis.rpush(getQueuesRedisKeyPrefix() + queueName, "message-1");
        jedis.setex(getConsumersRedisKeyPrefix() + queueName, 30, sourceOwner);
        redisQues.getQueueConsumerRunner().setRebalancePendingRecoveryMillis(0);

        vertx.eventBus().consumer(RedisquesConfiguration.PROP_PROCESSOR_ADDRESS, (Handler<Message<JsonObject>>) event -> {
            if (queueName.equals(event.body().getString("queue"))) {
                async.complete();
            }
            event.reply(new JsonObject().put(STATUS, OK));
        });

        vertx.eventBus().request(keyspaceHelper.getQueueRebalanceControlAddress(),
                new JsonObject().put("action", "claim").put("queueName", queueName).put("expectedOwner", sourceOwner))
                .onComplete(context.asyncAssertSuccess((Message<Object> claimReply) -> {
                    context.assertTrue((Boolean) claimReply.body());
                    redisQues.getQueueConsumerRunner().consume(queueName);
                }));
    }

    @Test
    public void abandonClaimedQueue_RemovesLocalStateWhenOwnershipAlreadyMoved(TestContext context) {
        Async async = context.async();
        String queueName = "abandoned-rebalance-queue.test";
        String sourceOwner = "consumer-source";
        String anotherOwner = "consumer-other";
        jedis.setex(getConsumersRedisKeyPrefix() + queueName, 30, sourceOwner);

        vertx.eventBus().request(keyspaceHelper.getQueueRebalanceControlAddress(),
                new JsonObject().put("action", "claim").put("queueName", queueName).put("expectedOwner", sourceOwner))
                .onComplete(context.asyncAssertSuccess((Message<Object> claimReply) -> {
                    context.assertTrue((Boolean) claimReply.body());
                    context.assertTrue(redisQues.getQueueConsumerRunner().getMyQueues().get(queueName).isRebalancePending());
                    jedis.setex(getConsumersRedisKeyPrefix() + queueName, 30, anotherOwner);

                    vertx.eventBus().request(keyspaceHelper.getQueueRebalanceControlAddress(),
                            new JsonObject().put("action", "abandon").put("queueName", queueName).put("expectedOwner", sourceOwner))
                            .onComplete(context.asyncAssertSuccess((Message<Object> abandonReply) -> {
                                context.assertFalse((Boolean) abandonReply.body());
                                context.assertEquals(anotherOwner, jedis.get(getConsumersRedisKeyPrefix() + queueName));
                                context.assertFalse(redisQues.getQueueConsumerRunner().getMyQueues().containsKey(queueName));
                                async.complete();
                            }));
                }));
    }

    @Test
    public void claimQueueForRebalanceControlPath_PropagatesClaimFailure(TestContext context) {
        RedisService redisService = mock(RedisService.class);
        QueueStatsService queueStatsService = mock(QueueStatsService.class);
        KeyspaceHelper mockedKeyspaceHelper = mock(KeyspaceHelper.class);
        RedisquesConfigurationProvider mockedConfigurationProvider = mock(RedisquesConfigurationProvider.class);
        QueueConfigurationProvider mockedQueueConfigurationProvider = mock(QueueConfigurationProvider.class);
        QueueStatisticsCollector queueStatisticsCollector = mock(QueueStatisticsCollector.class);
        QueueMetrics metrics = mock(QueueMetrics.class);
        RedisquesConfiguration configuration = mock(RedisquesConfiguration.class);

        when(configuration.getConsumerLockMultiplier()).thenReturn(2);
        when(configuration.getRefreshPeriod()).thenReturn(3);
        when(configuration.getMetricRefreshPeriod()).thenReturn(0);
        when(mockedConfigurationProvider.configuration()).thenReturn(configuration);
        when(mockedKeyspaceHelper.getVerticleUid()).thenReturn("consumer-A");
        when(mockedKeyspaceHelper.getTrimRequestKey()).thenReturn("trim:");
        when(mockedKeyspaceHelper.getQueueRunningStateKey()).thenReturn("running-state");
        when(mockedKeyspaceHelper.getQueueRebalanceControlAddress()).thenReturn("rebalance-control");
        when(mockedKeyspaceHelper.getConsumersPrefix()).thenReturn("consumer:");
        when(redisService.send(any())).thenReturn(Future.failedFuture("redis down"));

        QueueConsumerRunner runner = new QueueConsumerRunner(vertx, redisService, metrics, queueStatsService, mockedKeyspaceHelper,
                mockedConfigurationProvider, RedisQuesExceptionFactory.newWastefulExceptionFactory(), queueStatisticsCollector,
                mockedQueueConfigurationProvider, new MessageConsumerManager(vertx));

        Async async = context.async();
        vertx.eventBus().request("rebalance-control",
                new JsonObject()
                        .put("action", "claim")
                        .put("queueName", "q-race")
                        .put("expectedOwner", "consumer-B"))
                .onComplete(context.asyncAssertFailure(throwable -> {
                    context.assertNotNull(throwable);
                    runner.unregisterConsumers(context.asyncAssertSuccess(v -> async.complete()));
                }));
    }

    @Test
    public void releaseQueueIfReadyAndOwned_DoesNotReleaseWhenStateFlipsDuringRefresh(TestContext context) {
        RedisService redisService = mock(RedisService.class);
        QueueStatsService queueStatsService = mock(QueueStatsService.class);
        KeyspaceHelper mockedKeyspaceHelper = mock(KeyspaceHelper.class);
        RedisquesConfigurationProvider mockedConfigurationProvider = mock(RedisquesConfigurationProvider.class);
        QueueConfigurationProvider mockedQueueConfigurationProvider = mock(QueueConfigurationProvider.class);
        QueueStatisticsCollector queueStatisticsCollector = mock(QueueStatisticsCollector.class);
        QueueMetrics metrics = mock(QueueMetrics.class);
        RedisquesConfiguration configuration = mock(RedisquesConfiguration.class);

        when(configuration.getConsumerLockMultiplier()).thenReturn(2);
        when(configuration.getRefreshPeriod()).thenReturn(3);
        when(configuration.getMetricRefreshPeriod()).thenReturn(0);
        when(mockedConfigurationProvider.configuration()).thenReturn(configuration);
        when(mockedKeyspaceHelper.getVerticleUid()).thenReturn("consumer-A");
        when(mockedKeyspaceHelper.getTrimRequestKey()).thenReturn("trim:");
        when(mockedKeyspaceHelper.getQueueRunningStateKey()).thenReturn("running-state");
        when(mockedKeyspaceHelper.getQueueRebalanceControlAddress()).thenReturn("rebalance-control");
        when(mockedKeyspaceHelper.getConsumersPrefix()).thenReturn("consumer:");

        Promise<Response> getPromise = Promise.promise();
        when(redisService.get("consumer:q-race")).thenReturn(getPromise.future());

        QueueConsumerRunner runner = new QueueConsumerRunner(vertx, redisService, metrics, queueStatsService, mockedKeyspaceHelper,
                mockedConfigurationProvider, RedisQuesExceptionFactory.newWastefulExceptionFactory(), queueStatisticsCollector,
                mockedQueueConfigurationProvider, new MessageConsumerManager(vertx));
        runner.getMyQueues().put("q-race", new QueueProcessingState(QueueState.READY, System.currentTimeMillis()));

        Async async = context.async();
        runner.releaseQueueIfReadyAndOwned("q-race", "consumer-B").onComplete(context.asyncAssertSuccess(released -> {
            context.assertFalse(released);
            context.assertEquals(QueueState.CONSUMING, runner.getMyQueues().get("q-race").getState());
            verify(redisService, never()).del(anyList());
            verify(queueStatsService, never()).dequeueStatisticRemoveFromLocal(anyString());
            runner.unregisterConsumers(context.asyncAssertSuccess(v -> async.complete()));
        }));

        runner.getMyQueues().put("q-race", new QueueProcessingState(QueueState.CONSUMING, System.currentTimeMillis()));
        getPromise.complete(stringResponse("consumer-B"));
    }

    @Test
    public void consume_KeepsConsumingStateWhenOwnershipChanges(TestContext context) {
        RedisService redisService = mock(RedisService.class);
        QueueStatsService queueStatsService = mock(QueueStatsService.class);
        KeyspaceHelper mockedKeyspaceHelper = mock(KeyspaceHelper.class);
        RedisquesConfigurationProvider mockedConfigurationProvider = mock(RedisquesConfigurationProvider.class);
        QueueConfigurationProvider mockedQueueConfigurationProvider = mock(QueueConfigurationProvider.class);
        QueueStatisticsCollector queueStatisticsCollector = mock(QueueStatisticsCollector.class);
        QueueMetrics metrics = mock(QueueMetrics.class);
        RedisquesConfiguration configuration = mock(RedisquesConfiguration.class);

        when(configuration.getConsumerLockMultiplier()).thenReturn(2);
        when(configuration.getRefreshPeriod()).thenReturn(3);
        when(configuration.getMetricRefreshPeriod()).thenReturn(0);
        when(mockedConfigurationProvider.configuration()).thenReturn(configuration);
        when(mockedKeyspaceHelper.getVerticleUid()).thenReturn("consumer-A");
        when(mockedKeyspaceHelper.getTrimRequestKey()).thenReturn("trim:");
        when(mockedKeyspaceHelper.getQueueRunningStateKey()).thenReturn("running-state");
        when(mockedKeyspaceHelper.getQueueRebalanceControlAddress()).thenReturn("rebalance-control");
        when(mockedKeyspaceHelper.getConsumersPrefix()).thenReturn("consumer:");
        when(mockedKeyspaceHelper.getVerticleNotifyConsumerKey()).thenReturn("notify-consumer");
        Response ownerRespB = stringResponse("consumer-B");
        when(redisService.refreshOwnershipAndGet(anyString(), anyString(), anyLong(), any()))
                .thenReturn(Future.succeededFuture(ownerRespB));

        QueueConsumerRunner runner = new QueueConsumerRunner(vertx, redisService, metrics, queueStatsService, mockedKeyspaceHelper,
                mockedConfigurationProvider, RedisQuesExceptionFactory.newWastefulExceptionFactory(), queueStatisticsCollector,
                mockedQueueConfigurationProvider, new MessageConsumerManager(vertx));
        QueueProcessingState processingState = new QueueProcessingState(QueueState.CONSUMING, System.currentTimeMillis());
        runner.getMyQueues().put("q-handoff", processingState);
        MessageConsumer<String> notifyConsumer = vertx.eventBus().consumer("notify-consumer", message -> message.reply("ok"));

        Async async = context.async();
        runner.consume("q-handoff").onComplete(context.asyncAssertSuccess(v -> {
            context.assertTrue(processingState == runner.getMyQueues().get("q-handoff"));
            verify(queueStatsService, never()).dequeueStatisticRemoveFromLocal("q-handoff");
            runner.releaseQueueIfReadyAndOwned("q-handoff", "consumer-B").onComplete(context.asyncAssertSuccess(released -> {
                context.assertFalse(released);
                runner.setMyQueuesState("q-handoff", QueueState.READY);
                context.assertFalse(runner.getMyQueues().containsKey("q-handoff"));
                verify(queueStatsService, times(1)).dequeueStatisticRemoveFromLocal("q-handoff");
                notifyConsumer.unregister().onComplete(context.asyncAssertSuccess(unregistered ->
                        runner.unregisterConsumers(context.asyncAssertSuccess(unregisteredRunner -> async.complete()))));
            }));
        }));
    }

    @Test
    public void activateClaimedQueue_DoesNotCountFailedNotification(TestContext context) {
        RedisService redisService = mock(RedisService.class);
        QueueStatsService queueStatsService = mock(QueueStatsService.class);
        KeyspaceHelper mockedKeyspaceHelper = mock(KeyspaceHelper.class);
        RedisquesConfigurationProvider mockedConfigurationProvider = mock(RedisquesConfigurationProvider.class);
        QueueConfigurationProvider mockedQueueConfigurationProvider = mock(QueueConfigurationProvider.class);
        QueueStatisticsCollector queueStatisticsCollector = mock(QueueStatisticsCollector.class);
        QueueMetrics metrics = mock(QueueMetrics.class);
        RedisquesConfiguration configuration = mock(RedisquesConfiguration.class);

        when(configuration.getConsumerLockMultiplier()).thenReturn(2);
        when(configuration.getRefreshPeriod()).thenReturn(3);
        when(configuration.getMetricRefreshPeriod()).thenReturn(0);
        when(mockedConfigurationProvider.configuration()).thenReturn(configuration);
        when(mockedKeyspaceHelper.getVerticleUid()).thenReturn("consumer-A");
        when(mockedKeyspaceHelper.getTrimRequestKey()).thenReturn("trim:");
        when(mockedKeyspaceHelper.getQueueRunningStateKey()).thenReturn("running-state");
        when(mockedKeyspaceHelper.getQueueRebalanceControlAddress()).thenReturn("rebalance-control");
        when(mockedKeyspaceHelper.getVerticleNotifyConsumerKey()).thenReturn("notify-consumer");

        QueueConsumerRunner runner = new QueueConsumerRunner(vertx, redisService, metrics, queueStatsService, mockedKeyspaceHelper,
                mockedConfigurationProvider, RedisQuesExceptionFactory.newWastefulExceptionFactory(), queueStatisticsCollector,
                mockedQueueConfigurationProvider, new MessageConsumerManager(vertx));
        QueueProcessingState processingState = new QueueProcessingState(QueueState.READY, System.currentTimeMillis());
        processingState.setRebalancePending("consumer-B");
        runner.getMyQueues().put("q-activation", processingState);
        MessageConsumer<String> notifyConsumer = vertx.eventBus().consumer("notify-consumer",
                message -> message.fail(0, "simulated notification failure"));

        Async async = context.async();
        runner.activateClaimedQueue("q-activation").onComplete(context.asyncAssertFailure(throwable -> {
            verify(metrics, never()).rebalanceQueueActivated();
            notifyConsumer.unregister().onComplete(context.asyncAssertSuccess(unregistered ->
                    runner.unregisterConsumers(context.asyncAssertSuccess(unregisteredRunner -> async.complete()))));
        }));
    }

    @Test
    public void releaseQueueIfReadyAndOwned_CountsReleasedQueueOnlyWhenLocalStateIsRemoved(TestContext context) {
        RedisService redisService = mock(RedisService.class);
        QueueStatsService queueStatsService = mock(QueueStatsService.class);
        KeyspaceHelper mockedKeyspaceHelper = mock(KeyspaceHelper.class);
        RedisquesConfigurationProvider mockedConfigurationProvider = mock(RedisquesConfigurationProvider.class);
        QueueConfigurationProvider mockedQueueConfigurationProvider = mock(QueueConfigurationProvider.class);
        QueueStatisticsCollector queueStatisticsCollector = mock(QueueStatisticsCollector.class);
        QueueMetrics metrics = mock(QueueMetrics.class);
        RedisquesConfiguration configuration = mock(RedisquesConfiguration.class);

        when(configuration.getConsumerLockMultiplier()).thenReturn(2);
        when(configuration.getRefreshPeriod()).thenReturn(3);
        when(configuration.getMetricRefreshPeriod()).thenReturn(0);
        when(mockedConfigurationProvider.configuration()).thenReturn(configuration);
        when(mockedKeyspaceHelper.getVerticleUid()).thenReturn("consumer-A");
        when(mockedKeyspaceHelper.getTrimRequestKey()).thenReturn("trim:");
        when(mockedKeyspaceHelper.getQueueRunningStateKey()).thenReturn("running-state");
        when(mockedKeyspaceHelper.getQueueRebalanceControlAddress()).thenReturn("rebalance-control");
        when(mockedKeyspaceHelper.getConsumersPrefix()).thenReturn("consumer:");
        Response ownerResponse = stringResponse("consumer-B");
        when(redisService.get("consumer:q-moved")).thenReturn(Future.succeededFuture(ownerResponse));

        QueueConsumerRunner runner = new QueueConsumerRunner(vertx, redisService, metrics, queueStatsService, mockedKeyspaceHelper,
                mockedConfigurationProvider, RedisQuesExceptionFactory.newWastefulExceptionFactory(), queueStatisticsCollector,
                mockedQueueConfigurationProvider, new MessageConsumerManager(vertx));
        runner.getMyQueues().put("q-moved", new QueueProcessingState(QueueState.READY, System.currentTimeMillis()));

        Async async = context.async();
        runner.releaseQueueIfReadyAndOwned("q-moved", "consumer-B").onComplete(context.asyncAssertSuccess(released -> {
            context.assertTrue(released);
            verify(metrics, times(1)).rebalanceQueueReleased();
            // An idempotent retry finds no local state and must not be counted twice.
            runner.releaseQueueIfReadyAndOwned("q-moved", "consumer-B").onComplete(context.asyncAssertSuccess(again -> {
                context.assertTrue(again);
                verify(metrics, times(1)).rebalanceQueueReleased();
                runner.unregisterConsumers(context.asyncAssertSuccess(v -> async.complete()));
            }));
        }));
    }

    @Test
    public void claimQueueForRebalance_RefusesQueueThatIsStillConsumed(TestContext context) {
        RedisService redisService = mock(RedisService.class);
        Response compareAndSetSucceeded = integerResponse(1);
        when(redisService.send(any())).thenReturn(Future.succeededFuture(compareAndSetSucceeded));
        QueueConsumerRunner runner = newMockedRunner(redisService, mock(QueueStatsService.class), mock(QueueMetrics.class));
        QueueProcessingState consuming = new QueueProcessingState(QueueState.CONSUMING, System.currentTimeMillis());
        runner.getMyQueues().put("q-busy", consuming);

        Async async = context.async();
        runner.claimQueueForRebalance("q-busy", "consumer-B").onComplete(context.asyncAssertSuccess(claimed -> {
            context.assertFalse(claimed);
            context.assertTrue(consuming == runner.getMyQueues().get("q-busy"));
            context.assertEquals(QueueState.CONSUMING, consuming.getState());
            verify(redisService, never()).send(any());
            runner.unregisterConsumers(context.asyncAssertSuccess(v -> async.complete()));
        }));
    }

    @Test
    public void consume_SkipsQueueWhileItsRebalanceClaimIsInFlight(TestContext context) {
        RedisService redisService = mock(RedisService.class);
        Promise<Response> compareAndSet = Promise.promise();
        when(redisService.send(any())).thenReturn(compareAndSet.future());
        // Redis already names this instance the owner while the answer of the compare-and-set is still on its way.
        Response ownerRespA = stringResponse("consumer-A");
        when(redisService.refreshOwnershipAndGet(anyString(), anyString(), anyLong(), any()))
                .thenReturn(Future.succeededFuture(ownerRespA));
        QueueConsumerRunner runner = newMockedRunner(redisService, mock(QueueStatsService.class), mock(QueueMetrics.class));

        Async async = context.async();
        runner.claimQueueForRebalance("q-claim", "consumer-B").onComplete(context.asyncAssertSuccess(claimed -> {
            context.assertTrue(claimed);
            QueueProcessingState claimedState = runner.getMyQueues().get("q-claim");
            context.assertEquals(QueueState.READY, claimedState.getState());
            context.assertTrue(claimedState.isRebalancePending());
            runner.unregisterConsumers(context.asyncAssertSuccess(v -> async.complete()));
        }));
        runner.consume("q-claim").onComplete(context.asyncAssertSuccess(v -> {
            // The queue was neither adopted nor consumed, the previous owner has not released it yet.
            context.assertFalse(runner.getMyQueues().containsKey("q-claim"));
            compareAndSet.complete(integerResponse(1));
        }));
    }

    @Test
    public void claimQueueForRebalance_RenotifiesWhenASkippedConsumeIsNotFollowedByAnActivation(TestContext context) {
        assertNotificationsAfterRejectedClaim(context, true, List.of("q-rejected", "marker"));
    }

    @Test
    public void claimQueueForRebalance_DoesNotRenotifyWhenNoConsumeWasSkipped(TestContext context) {
        assertNotificationsAfterRejectedClaim(context, false, List.of("marker"));
    }

    private void assertNotificationsAfterRejectedClaim(TestContext context, boolean consumeWhileClaiming, List<String> expectedNotifications) {
        RedisService redisService = mock(RedisService.class);
        Promise<Response> compareAndSet = Promise.promise();
        when(redisService.send(any())).thenReturn(compareAndSet.future());
        Response ownerRespA = stringResponse("consumer-A");
        when(redisService.refreshOwnershipAndGet(anyString(), anyString(), anyLong(), any()))
                .thenReturn(Future.succeededFuture(ownerRespA));
        QueueConsumerRunner runner = newMockedRunner(redisService, mock(QueueStatsService.class), mock(QueueMetrics.class));
        List<String> notifications = new CopyOnWriteArrayList<>();
        MessageConsumer<String> notifyConsumer = vertx.eventBus().consumer("notify-consumer", message -> {
            notifications.add(message.body());
            message.reply("ok");
        });

        Async async = context.async();
        runner.claimQueueForRebalance("q-rejected", "consumer-B").onComplete(context.asyncAssertSuccess(claimed -> {
            context.assertFalse(claimed);
            // A notification is sent before the claim completes, so the marker reaches the consumer behind it.
            vertx.eventBus().request("notify-consumer", "marker").onComplete(context.asyncAssertSuccess(reply -> {
                context.assertEquals(expectedNotifications, notifications);
                notifyConsumer.unregister().onComplete(context.asyncAssertSuccess(unregistered ->
                        runner.unregisterConsumers(context.asyncAssertSuccess(v -> async.complete()))));
            }));
        }));
        if (consumeWhileClaiming) {
            runner.consume("q-rejected").onComplete(context.asyncAssertSuccess(v -> compareAndSet.complete(integerResponse(0))));
        } else {
            compareAndSet.complete(integerResponse(0));
        }
    }

    private QueueConsumerRunner newMockedRunner(RedisService redisService, QueueStatsService queueStatsService, QueueMetrics metrics) {
        KeyspaceHelper mockedKeyspaceHelper = mock(KeyspaceHelper.class);
        RedisquesConfigurationProvider mockedConfigurationProvider = mock(RedisquesConfigurationProvider.class);
        RedisquesConfiguration configuration = mock(RedisquesConfiguration.class);

        when(configuration.getConsumerLockMultiplier()).thenReturn(2);
        when(configuration.getRefreshPeriod()).thenReturn(3);
        when(configuration.getMetricRefreshPeriod()).thenReturn(0);
        when(mockedConfigurationProvider.configuration()).thenReturn(configuration);
        when(mockedKeyspaceHelper.getVerticleUid()).thenReturn("consumer-A");
        when(mockedKeyspaceHelper.getTrimRequestKey()).thenReturn("trim:");
        when(mockedKeyspaceHelper.getQueueRunningStateKey()).thenReturn("running-state");
        when(mockedKeyspaceHelper.getQueueRebalanceControlAddress()).thenReturn("rebalance-control");
        when(mockedKeyspaceHelper.getConsumersPrefix()).thenReturn("consumer:");
        when(mockedKeyspaceHelper.getVerticleNotifyConsumerKey()).thenReturn("notify-consumer");

        return new QueueConsumerRunner(vertx, redisService, metrics, queueStatsService, mockedKeyspaceHelper,
                mockedConfigurationProvider, RedisQuesExceptionFactory.newWastefulExceptionFactory(),
                mock(QueueStatisticsCollector.class), mock(QueueConfigurationProvider.class), new MessageConsumerManager(vertx));
    }

    private static Response integerResponse(int value) {
        Response response = Mockito.mock(Response.class);
        when(response.toInteger()).thenReturn(value);
        when(response.toString()).thenReturn(String.valueOf(value));
        return response;
    }

    private static Response stringResponse(String value) {
        Response response = Mockito.mock(Response.class);
        when(response.toString()).thenReturn(value);
        return response;
    }
}
