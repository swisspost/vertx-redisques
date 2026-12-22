package org.swisspush.redisques.util;

import io.vertx.core.AbstractVerticle;
import io.vertx.core.Promise;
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

import java.lang.reflect.Field;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

@RunWith(VertxUnitRunner.class)
public class QueueConfigurationProviderTest {

    private final List<Vertx> vertxInstances = new CopyOnWriteArrayList<>();

    private Vertx newVertx() {
        Vertx vertx = Vertx.vertx();
        vertxInstances.add(vertx);
        return vertx;
    }

    @Before
    public void setUp() {
        QueueConfigurationProvider.reset();
    }

    @After
    public void tearDown() throws Exception {
        for (Vertx vertx : vertxInstances) {
            vertx.close().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
        }
        vertxInstances.clear();
    }

    @Test
    public void testQueueConfigurationProviderCreation(TestContext context) {
        Async async = context.async();
        Vertx vertx = newVertx();
        MessageConsumerManager consumerManager = new MessageConsumerManager(vertx);
        QueueConfigurationProvider.provider(vertx, List.of(), 1_000).get().onComplete(event -> {
            QueueConfigurationProvider provider1 = event.result();
            vertx.executeBlocking(promise -> {
                QueueConfigurationProvider.provider(vertx, List.of(), 1_000).get().onComplete(event1 -> {
                    context.assertEquals(provider1, event1.result());
                    context.assertEquals(provider1.getUid(), event1.result().getUid());
                    async.complete();
                });
            });
        });
    }

    @Test
    public void testSyncConsumerSurvivesCreatorVerticleUndeploy(TestContext context) {
        Async async = context.async();
        Vertx vertx = newVertx();
        Promise<QueueConfigurationProvider> providerPromise = Promise.promise();

        vertx.deployVerticle(new AbstractVerticle() {
            @Override
            public void start(Promise<Void> startPromise) {
                QueueConfigurationProvider.provider(vertx, List.of(), 1_000).get()
                        .onSuccess(provider -> {
                            providerPromise.complete(provider);
                            startPromise.complete();
                        })
                        .onFailure(startPromise::fail);
            }
        }).compose(deploymentId -> vertx.undeploy(deploymentId))
                .onComplete(context.asyncAssertSuccess(ignored -> {
                    QueueConfigurationProvider provider = providerPromise.future().result();
                    JsonObject configuration = createQueueConfiguration("synced-queue").asJsonObject();
                    vertx.eventBus().publish("redisques_queue_config_eventbus_sync", new JsonObject()
                            .put("queue_config_sender_id", "another-node")
                            .put(RedisquesAPI.PER_QUEUE_CONFIG_NAME, "synced")
                            .put(RedisquesAPI.PAYLOAD, configuration));

                    vertx.setTimer(100, timerId -> {
                        context.assertNotNull(provider.getQueueConfiguration("synced"));
                        vertx.close().onComplete(context.asyncAssertSuccess(closed -> async.complete()));
                    });
                }));
    }

    @Test
    public void testResetClosesExistingProviderResources(TestContext context) throws Exception {
        Async async = context.async();
        Vertx vertx = newVertx();
        Field consumerField = QueueConfigurationProvider.class.getDeclaredField("nodeLocalConfigSyncConsumer");
        consumerField.setAccessible(true);
        Field timerField = QueueConfigurationProvider.class.getDeclaredField("queueConfigCleanupTimerId");
        timerField.setAccessible(true);

        QueueConfigurationProvider.provider(vertx, List.of(), 1_000).get().onComplete(event -> {
            try {
                context.assertTrue(event.succeeded());
                QueueConfigurationProvider provider = event.result();
                context.assertNotNull(consumerField.get(provider));
                context.assertNotNull(timerField.get(provider));

                QueueConfigurationProvider.reset();

                context.assertNull(consumerField.get(provider));
                context.assertNull(timerField.get(provider));
                context.assertNull(NodeLocalObjectRegistry.get("per-queue-config"));
                vertx.close().onComplete(context.asyncAssertSuccess(closed -> async.complete()));
            } catch (IllegalAccessException e) {
                context.fail(e);
            }
        });
    }

    @Test
    public void testQueueConfigUpdate(TestContext context) {
        Async async = context.async();
        Vertx vertx = newVertx();
        QueueConfigurationProvider.provider(vertx, List.of(), 1_000).get().onComplete(event -> {
            QueueConfigurationProvider provider = event.result();
            context.assertNull(provider.findQueueConfiguration("mytestqueue"));
            JsonObject jsonObject = new JsonObject();
            JsonArray jsonArray = new JsonArray();
            jsonArray.add(1);
            jsonArray.add(3);
            jsonArray.add(5);

            jsonObject.put(RedisquesAPI.PER_QUEUE_CONFIG_PATTERN, ".*mytestqueue*");
            jsonObject.put(RedisquesAPI.PER_QUEUE_CONFIG_RETRY_INTERVALS, jsonArray);
            jsonObject.put(RedisquesAPI.PER_QUEUE_CONFIG_ENQUEUE_MAX_DELAY_MILLIS, 22);
            jsonObject.put(RedisquesAPI.PER_QUEUE_CONFIG_ENQUEUE_DELAY_FACTOR_MILLIS, 11);
            jsonObject.put(RedisquesAPI.PER_QUEUE_CONFIG_MAX_QUEUE_ENTRIES, 99);
            jsonObject.put(RedisquesAPI.PER_QUEUE_CONFIG_MAXIMUM_ITEM_IN_BATCH_DISPATCH, 500);
            jsonObject.put(RedisquesAPI.PER_QUEUE_CONFIG_MINIMUM_ITEM_IN_BATCH_DISPATCH, 400);
            jsonObject.put(RedisquesAPI.PER_QUEUE_CONFIG_MAX_BATCH_DISPATCH_WAIT_TIMEOUT, 10);

            provider.updateQueueConfiguration("mytestqueue", jsonObject);
            QueueConfiguration queueConfiguration = provider.findQueueConfiguration("mytestqueue");

            context.assertEquals(99, queueConfiguration.getMaxQueueEntries());
            context.assertEquals(11.0F, queueConfiguration.getEnqueueDelayFactorMillis());
            context.assertEquals(22, queueConfiguration.getEnqueueMaxDelayMillis());
            context.assertEquals(500, queueConfiguration.getMaximumItemInBatchDispatch());
            context.assertEquals(400, queueConfiguration.getMinimumItemInBatchDispatch());
            context.assertEquals(10, queueConfiguration.getMaxBatchItemDispatchWaitTimeout());
            context.assertEquals(3, queueConfiguration.getRetryIntervals().length);

            jsonObject.put(RedisquesAPI.PER_QUEUE_CONFIG_ENQUEUE_MAX_DELAY_MILLIS, 212);
            provider.updateQueueConfiguration("mytestqueue", jsonObject);
            QueueConfiguration queueConfigurationNew = provider.findQueueConfiguration("mytestqueue");

            // the object should be updated, not replaced
            context.assertEquals(queueConfiguration, queueConfigurationNew);
            context.assertEquals(99, queueConfiguration.getMaxQueueEntries());
            context.assertEquals(11.0F, queueConfiguration.getEnqueueDelayFactorMillis());
            context.assertEquals(212, queueConfiguration.getEnqueueMaxDelayMillis());
            context.assertEquals(3, queueConfiguration.getRetryIntervals().length);
            async.complete();
        });
    }

    @Test
    public void testQueueConfigGetAll(TestContext context) {
        Async async = context.async();
        Vertx vertx = newVertx();
        QueueConfigurationProvider.provider(vertx, List.of(), 1_000).get().onComplete(event -> {
            QueueConfigurationProvider provider = event.result();

            provider.updateQueueConfiguration("my_config_1", createQueueConfiguration("1.*").asJsonObject());
            provider.updateQueueConfiguration("my_config_2", createQueueConfiguration("2.*").asJsonObject());
            provider.updateQueueConfiguration("my_config_3", createQueueConfiguration("3.*").asJsonObject());
            Map<String, QueueConfiguration> queueConfigurations = provider.getQueueConfigurations("*");
            context.assertEquals(3, queueConfigurations.size());
            async.complete();
        });
    }

    @Test
    public void testQueueConfigGetOne(TestContext context) {
        Async async = context.async();
        Vertx vertx = newVertx();
        QueueConfigurationProvider.provider(vertx, List.of(), 1_000).get().onComplete(event -> {
            QueueConfigurationProvider provider = event.result();

            provider.updateQueueConfiguration("my_config_1", createQueueConfiguration("1.*").asJsonObject());
            provider.updateQueueConfiguration("my_config_2", createQueueConfiguration("2.*").asJsonObject());
            provider.updateQueueConfiguration("my_config_3", createQueueConfiguration("3.*").asJsonObject());
            Map<String, QueueConfiguration> queueConfigurations = provider.getQueueConfigurations("my_config_2");
            context.assertEquals(1, queueConfigurations.size());
            async.complete();
        });
    }

    @Test
    public void testQueueConfigRemove(TestContext context) {
        Async async = context.async();
        Vertx vertx = newVertx();
        QueueConfigurationProvider.provider(vertx, List.of(), 1_000).get().onComplete(event -> {
            QueueConfigurationProvider provider = event.result();

            provider.updateQueueConfiguration("my_config_1", createQueueConfiguration("1.*").asJsonObject());
            provider.updateQueueConfiguration("my_config_2", createQueueConfiguration("2.*").asJsonObject());
            provider.updateQueueConfiguration("my_config_3", createQueueConfiguration("3.*").asJsonObject());
            Map<String, QueueConfiguration> queueConfigurations = provider.getQueueConfigurations("*");
            context.assertEquals(3, queueConfigurations.size());
            provider.removeQueueConfiguration("anything?");
            context.assertEquals(3, queueConfigurations.size());
            provider.removeQueueConfiguration("my_config_1");
            context.assertEquals(2, queueConfigurations.size());
            provider.removeQueueConfiguration("my_config_2");
            provider.removeQueueConfiguration("my_config_3");
            context.assertEquals(0, queueConfigurations.size());
            provider.removeQueueConfiguration("my_config_3");
            context.assertEquals(0, queueConfigurations.size());
            async.complete();
        });
    }

    @Test
    public void testQueueConfigCategoryRead(TestContext context) {
        Async async = context.async();
        Vertx vertx = newVertx();
        QueueConfigurationProvider.provider(vertx, List.of(), 1_000).get().onComplete(event -> {
            QueueConfigurationProvider provider = event.result();
            context.assertNull(provider.findQueueConfiguration("mytestqueue"));
            JsonObject jsonObject = new JsonObject();
            JsonArray jsonArray = new JsonArray();
            jsonArray.add(1);
            jsonArray.add(3);
            jsonArray.add(5);

            jsonObject.put(RedisquesAPI.PER_QUEUE_CONFIG_PATTERN, ".*mytestqueue*");
            jsonObject.put(RedisquesAPI.PER_QUEUE_CONFIG_RETRY_INTERVALS, jsonArray);
            jsonObject.put(RedisquesAPI.PER_QUEUE_CONFIG_ENQUEUE_MAX_DELAY_MILLIS, 22);
            jsonObject.put(RedisquesAPI.PER_QUEUE_CONFIG_ENQUEUE_DELAY_FACTOR_MILLIS, 11);
            jsonObject.put(RedisquesAPI.PER_QUEUE_CONFIG_MAX_QUEUE_ENTRIES, 99);
            jsonObject.put(RedisquesAPI.PER_QUEUE_CONFIG_MAX_QUEUE_PATROL_LIMIT, 42);
            jsonObject.put(RedisquesAPI.PER_QUEUE_CONFIG_MAXIMUM_ITEM_IN_BATCH_DISPATCH, 99);
            jsonObject.put(RedisquesAPI.PER_QUEUE_CONFIG_MINIMUM_ITEM_IN_BATCH_DISPATCH, 20);
            jsonObject.put(RedisquesAPI.PER_QUEUE_CONFIG_MAX_BATCH_DISPATCH_WAIT_TIMEOUT, 10);

            provider.updateQueueConfiguration("mytestqueue", jsonObject);
            QueueConfiguration queueConfiguration = provider.findQueueConfiguration("mytestqueue");

            context.assertEquals(99, queueConfiguration.getMaxQueueEntries());
            context.assertEquals(11.0F, queueConfiguration.getEnqueueDelayFactorMillis());
            context.assertEquals(22, queueConfiguration.getEnqueueMaxDelayMillis());
            context.assertEquals(3, queueConfiguration.getRetryIntervals().length);
            context.assertEquals(42L, queueConfiguration.getEnqueuePatrolLimit());

            context.assertEquals(99, provider.findMaxQueueEntriesConfig("mytestqueue"));
            context.assertEquals(22L, provider.findEnqueueDelayConfig("mytestqueue", 4));
            context.assertEquals(42L, provider.findEnqueuePatrolConfig("mytestqueue"));
            context.assertEquals(3, provider.findRetryIntervalConfig("mytestqueue").size());

            QueueConfigurationProvider.BatchQueueItemsConfig batchQueueItemsConfig = provider.findBatchQueueItemsConfig("mytestqueue");
            context.assertEquals(99, batchQueueItemsConfig.maximumItemInBatchDispatch);
            context.assertEquals(20, batchQueueItemsConfig.minimumItemInBatchDispatch);
            context.assertEquals(10, batchQueueItemsConfig.maxBatchItemDispatchWaitTimeout);


            jsonObject.put(RedisquesAPI.PER_QUEUE_CONFIG_ENQUEUE_DELAY_FACTOR_MILLIS, 0);
            provider.updateQueueConfiguration("mytestqueue", jsonObject);

            context.assertEquals(99, provider.findMaxQueueEntriesConfig("mytestqueue"));
            context.assertEquals(0L, provider.findEnqueueDelayConfig("mytestqueue", 4));
            context.assertEquals(42L, provider.findEnqueuePatrolConfig("mytestqueue"));
            context.assertEquals(3, provider.findRetryIntervalConfig("mytestqueue").size());

            jsonObject.put(RedisquesAPI.PER_QUEUE_CONFIG_MAX_QUEUE_PATROL_LIMIT, 0);
            provider.updateQueueConfiguration("mytestqueue", jsonObject);
            context.assertEquals(99, provider.findMaxQueueEntriesConfig("mytestqueue"));
            context.assertEquals(0L, provider.findEnqueueDelayConfig("mytestqueue", 4));
            context.assertEquals(0L, provider.findEnqueuePatrolConfig("mytestqueue"));
            context.assertEquals(3, provider.findRetryIntervalConfig("mytestqueue").size());

            jsonObject.put(RedisquesAPI.PER_QUEUE_CONFIG_MAXIMUM_ITEM_IN_BATCH_DISPATCH, 0);
            provider.updateQueueConfiguration("mytestqueue", jsonObject);
            context.assertNull(provider.findBatchQueueItemsConfig("mytestqueue"));

            async.complete();
        });
    }

    @Test
    public void testQueueConfigExpiring(TestContext context) {
        Async async = context.async();
        Vertx vertx = newVertx();
        QueueConfigurationProvider.provider(vertx, List.of(), 1_000).get().onComplete(event -> {
            QueueConfigurationProvider provider = event.result();

            provider.updateQueueConfiguration("my_config_1", createQueueConfiguration("1.*").asJsonObject());

            QueueConfiguration expirableQueueConfiguration = createQueueConfiguration("2.*");
            expirableQueueConfiguration.withConfigExpireTimeout(3);
            provider.updateQueueConfiguration("my_config_2", expirableQueueConfiguration.asJsonObject());

            provider.updateQueueConfiguration("my_config_3", createQueueConfiguration("3.*").asJsonObject());
            Map<String, QueueConfiguration> queueConfigurations = provider.getQueueConfigurations("*");
            context.assertEquals(3, queueConfigurations.size());
            context.assertTrue(queueConfigurations.containsKey("my_config_1"));
            context.assertTrue(queueConfigurations.containsKey("my_config_2"));
            context.assertTrue(queueConfigurations.containsKey("my_config_3"));

            vertx.setTimer(2000, event1 -> {
                // try to update it
                provider.updateQueueConfiguration("my_config_2", expirableQueueConfiguration.asJsonObject());

                vertx.setTimer(2000, event2 -> {
                    Map<String, QueueConfiguration> queueConfigurations1 = provider.getQueueConfigurations("*");
                    // the "my_config_2" should still exist
                    context.assertEquals(3, queueConfigurations1.size());
                    context.assertTrue(queueConfigurations1.containsKey("my_config_1"));
                    context.assertTrue(queueConfigurations1.containsKey("my_config_2"));
                    context.assertTrue(queueConfigurations1.containsKey("my_config_3"));

                    vertx.setTimer(2000, event3 -> {
                        Map<String, QueueConfiguration> queueConfigurations2 = provider.getQueueConfigurations("*");
                        // now "my_config_2" should have gone
                        context.assertEquals(2, queueConfigurations2.size());
                        context.assertTrue(queueConfigurations2.containsKey("my_config_1"));
                        context.assertTrue(queueConfigurations2.containsKey("my_config_3"));
                        async.complete();
                    });
                });
            });

        });
    }

    @Test
    public void testQueueConfigsWithSamePatternAreIndependent(TestContext context) {
        Async async = context.async();
        Vertx vertx = Vertx.vertx();
        QueueConfigurationProvider.provider(vertx, List.of(), 1_000).get().onComplete(event -> {
            QueueConfigurationProvider provider = event.result();

            provider.updateQueueConfiguration("limiter", new JsonObject()
                    .put(RedisquesAPI.PER_QUEUE_CONFIG_PATTERN, "shared.*")
                    .put(RedisquesAPI.PER_QUEUE_CONFIG_MAX_QUEUE_PATROL_LIMIT, 42));
            provider.updateQueueConfiguration("retries", new JsonObject()
                    .put(RedisquesAPI.PER_QUEUE_CONFIG_PATTERN, "shared.*")
                    .put(RedisquesAPI.PER_QUEUE_CONFIG_RETRY_INTERVALS, new JsonArray().add(1).add(2)));

            // the second config must not wipe the patrol limit of the first one
            context.assertEquals(42L, provider.findEnqueuePatrolConfig("shared-queue"));
            context.assertEquals(2, provider.findRetryIntervalConfig("shared-queue").size());

            // updating one config again must not touch the other
            provider.updateQueueConfiguration("retries", new JsonObject()
                    .put(RedisquesAPI.PER_QUEUE_CONFIG_PATTERN, "shared.*")
                    .put(RedisquesAPI.PER_QUEUE_CONFIG_RETRY_INTERVALS, new JsonArray().add(5)));
            context.assertEquals(42L, provider.findEnqueuePatrolConfig("shared-queue"));
            context.assertEquals(1, provider.findRetryIntervalConfig("shared-queue").size());
            vertx.close().onComplete(context.asyncAssertSuccess(closed -> async.complete()));
        });
    }

    @Test
    public void testQueueConfigRemoveClearsSettingsLocally(TestContext context) {
        Async async = context.async();
        Vertx vertx = Vertx.vertx();
        QueueConfigurationProvider.provider(vertx, List.of(), 1_000).get().onComplete(event -> {
            QueueConfigurationProvider provider = event.result();
            provider.updateQueueConfiguration("to_remove", createQueueConfiguration("removeme.*").asJsonObject()
                    .put(RedisquesAPI.PER_QUEUE_CONFIG_MAX_QUEUE_PATROL_LIMIT, 7)
                    .put(RedisquesAPI.PER_QUEUE_CONFIG_MAXIMUM_ITEM_IN_BATCH_DISPATCH, 5));
            context.assertEquals(7L, provider.findEnqueuePatrolConfig("removeme-q"));

            provider.removeQueueConfiguration("to_remove");

            context.assertEquals(0L, provider.findEnqueuePatrolConfig("removeme-q"));
            context.assertNull(provider.findRetryIntervalConfig("removeme-q"));
            context.assertNull(provider.findMaxQueueEntriesConfig("removeme-q"));
            context.assertEquals(0L, provider.findEnqueueDelayConfig("removeme-q", 10));
            context.assertNull(provider.findBatchQueueItemsConfig("removeme-q"));
            vertx.close().onComplete(context.asyncAssertSuccess(closed -> async.complete()));
        });
    }

    @Test
    public void testQueueConfigPriorityDecidesPerSetting(TestContext context) {
        Async async = context.async();
        Vertx vertx = Vertx.vertx();
        QueueConfigurationProvider.provider(vertx, List.of(), 1_000).get().onComplete(event -> {
            QueueConfigurationProvider provider = event.result();

            // global default limit, default priority 50
            provider.updateQueueConfiguration("global", new JsonObject()
                    .put(RedisquesAPI.PER_QUEUE_CONFIG_PATTERN, ".*")
                    .put(RedisquesAPI.PER_QUEUE_CONFIG_MAX_QUEUE_PATROL_LIMIT, 1000)
                    .put(RedisquesAPI.PER_QUEUE_CONFIG_MAX_QUEUE_ENTRIES, 10));
            // more specific, higher priority, overrides only the patrol limit
            provider.updateQueueConfiguration("special", new JsonObject()
                    .put(RedisquesAPI.PER_QUEUE_CONFIG_PATTERN, "special.*")
                    .put(RedisquesAPI.PER_QUEUE_CONFIG_PRIORITY, 80)
                    .put(RedisquesAPI.PER_QUEUE_CONFIG_MAX_QUEUE_PATROL_LIMIT, 5000));

            context.assertEquals(5000L, provider.findEnqueuePatrolConfig("special-q"));
            // the higher priority config doesn't define maxQueueEntries, so the global one still applies
            context.assertEquals(10, provider.findMaxQueueEntriesConfig("special-q"));
            context.assertEquals(1000L, provider.findEnqueuePatrolConfig("other-q"));
            context.assertEquals("special.*", provider.findQueueConfiguration("special-q").getPattern());

            // lowering the priority below the global one lets the global limit win
            provider.updateQueueConfiguration("special", new JsonObject()
                    .put(RedisquesAPI.PER_QUEUE_CONFIG_PATTERN, "special.*")
                    .put(RedisquesAPI.PER_QUEUE_CONFIG_PRIORITY, 10));
            context.assertEquals(1000L, provider.findEnqueuePatrolConfig("special-q"));
            context.assertEquals(".*", provider.findQueueConfiguration("special-q").getPattern());
            vertx.close().onComplete(context.asyncAssertSuccess(closed -> async.complete()));
        });
    }

    @Test
    public void testQueueConfigSamePriorityTieBrokenByName(TestContext context) {
        Async async = context.async();
        Vertx vertx = Vertx.vertx();
        QueueConfigurationProvider.provider(vertx, List.of(), 1_000).get().onComplete(event -> {
            QueueConfigurationProvider provider = event.result();
            // inserted in reverse order, "a-config" must still win
            provider.updateQueueConfiguration("z-config", new JsonObject()
                    .put(RedisquesAPI.PER_QUEUE_CONFIG_PATTERN, "tie.*")
                    .put(RedisquesAPI.PER_QUEUE_CONFIG_MAX_QUEUE_PATROL_LIMIT, 2));
            provider.updateQueueConfiguration("a-config", new JsonObject()
                    .put(RedisquesAPI.PER_QUEUE_CONFIG_PATTERN, "tie.*")
                    .put(RedisquesAPI.PER_QUEUE_CONFIG_MAX_QUEUE_PATROL_LIMIT, 1));
            context.assertEquals(1L, provider.findEnqueuePatrolConfig("tie-q"));
            vertx.close().onComplete(context.asyncAssertSuccess(closed -> async.complete()));
        });
    }

    @Test
    public void testQueueConfigInvalidPriorityRejected(TestContext context) {
        Async async = context.async();
        Vertx vertx = Vertx.vertx();
        QueueConfigurationProvider.provider(vertx, List.of(), 1_000).get().onComplete(event -> {
            QueueConfigurationProvider provider = event.result();
            provider.updateQueueConfiguration("bad", new JsonObject()
                    .put(RedisquesAPI.PER_QUEUE_CONFIG_PATTERN, "bad.*")
                    .put(RedisquesAPI.PER_QUEUE_CONFIG_MAX_QUEUE_ENTRIES, 5));
            try {
                provider.updateQueueConfiguration("bad", new JsonObject()
                        .put(RedisquesAPI.PER_QUEUE_CONFIG_PATTERN, "bad.*")
                        .put(RedisquesAPI.PER_QUEUE_CONFIG_MAX_QUEUE_ENTRIES, 9)
                        .put(RedisquesAPI.PER_QUEUE_CONFIG_PRIORITY, 101));
                context.fail("expected IllegalArgumentException");
            } catch (IllegalArgumentException expected) {
                // ok
            }
            // the rejected update must not be partially applied
            context.assertEquals(5, provider.getQueueConfiguration("bad").getMaxQueueEntries());
            context.assertEquals(5, provider.findMaxQueueEntriesConfig("bad-q"));
            context.assertEquals(QueueConfiguration.DEFAULT_PRIORITY, provider.getQueueConfiguration("bad").getPriority());
            vertx.close().onComplete(context.asyncAssertSuccess(closed -> async.complete()));
        });
    }

    private QueueConfiguration createQueueConfiguration(String pattern) {
        QueueConfiguration queueConfiguration = new QueueConfiguration(pattern);
        queueConfiguration.withEnqueueDelayMillisPerSize(99).withMaxQueueEntries(12).withEnqueueMaxDelayMillis(33).withRetryIntervals(1, 2, 3);
        return queueConfiguration;
    }
}