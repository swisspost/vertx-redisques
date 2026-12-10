package org.swisspush.redisques.util;

import com.google.common.annotations.VisibleForTesting;
import io.netty.util.internal.StringUtil;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.Message;
import io.vertx.core.eventbus.MessageConsumer;
import io.vertx.core.internal.ContextInternal;
import io.vertx.core.internal.VertxInternal;
import io.vertx.core.json.JsonObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


import java.util.Arrays;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

public class QueueConfigurationProvider implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(QueueConfigurationProvider.class);
    private static final long MIN_QUEUE_CONFIG_CLEANUP_INTERVAL = 1_000;
    public static final String DELETE = "DELETE";

    // Identify of the config provider, should be the same in the same vertx instance, but different in cluster node
    private final String uid = UUID.randomUUID().toString();
    private final String QUEUE_CONFIG_EVENTBUS_SYNC_KEY = "redisques_queue_config_eventbus_sync";
    private final String QUEUE_CONFIG_SENDER_ID = "queue_config_sender_id";
    private final Vertx vertx;
    private final Map<String, QueueConfiguration> queueConfigurations = new ConcurrentHashMap<>();
    public final List<QueueConfiguration> defaultQueueConfigurations;
    // Written on the Vert.x event-loop context that creates this provider, but read from close()/reset()
    // which may be invoked from an arbitrary thread (e.g. JUnit @Before on the test thread) - volatile
    // guarantees the writes are visible without relying on incidental happens-before edges.
    private volatile MessageConsumer<JsonObject> nodeLocalConfigSyncConsumer;
    private volatile Long queueConfigCleanupTimerId;

    // For max the performance, split all configs in to different categories, so not in use setting will
    // not into loop. All categories are keyed by config name (same key as queueConfigurations), so configs
    // sharing the same pattern don't overwrite each other. When multiple configs match a queue, the one with
    // the highest priority wins (ties are broken by config name).
    private final PrioritizedSettings<List<Integer>> retryIntervalConfigs = new PrioritizedSettings<>();
    private final PrioritizedSettings<Integer> maxQueueEntriesConfigs = new PrioritizedSettings<>();
    private final PrioritizedSettings<EnqueueDelayPair> enqueueDelayConfigs = new PrioritizedSettings<>();
    private final PrioritizedSettings<Long> enqueuePatrolConfigs = new PrioritizedSettings<>();
    private final PrioritizedSettings<BatchQueueItemsConfig> batchQueueItemsConfigs = new PrioritizedSettings<>();

    /**
     * Orders configurations by priority (highest first), then by config name for a deterministic tie-break.
     */
    private static final Comparator<Map.Entry<String, QueueConfiguration>> CONFIG_PRECEDENCE =
            Comparator.<Map.Entry<String, QueueConfiguration>>comparingInt(e -> e.getValue().getPriority()).reversed()
                    .thenComparing(Map.Entry::getKey);

    private static class EnqueueDelayPair {
        public float enqueueDelayFactorMillis = 0;
        public long enqueueDelayMillis = 0;
    }

    /**
     * Config use for batch queue items dispatch
     */
    public static class BatchQueueItemsConfig {
        /**
         * Maximum queue items allowed in a batch request.
         * default "0" means: request per item.
         */
        public int maximumItemInBatchDispatch = 0;

        /**
         * Minimum queue items required to do a batch, if not enough items, will wait until reach the condition or {@link #maxBatchItemDispatchWaitTimeout} reached
         * default "0" means: disabled, just send what we can in a batch but not more than {@link #maximumItemInBatchDispatch}
         */
        public int minimumItemInBatchDispatch = 0;

        /**
         * Seconds need to wait the queue items reach the condition {@link #minimumItemInBatchDispatch}, if condition can't reach within time, the batch queue will send what they have, not just wait.
         * default "0" means: disabled, if you have a number > 0 in {@link #minimumItemInBatchDispatch}, may block the queue
         */
        public int maxBatchItemDispatchWaitTimeout = 0;
    }


    private QueueConfigurationProvider(Vertx vertx, List<QueueConfiguration> defaultQueueConfigurations) {
        this.vertx = vertx;
        this.defaultQueueConfigurations = defaultQueueConfigurations;
        loadStaticConfigs();
    }

    private void handleQueueConfigurationSync(Message<JsonObject> event) {
        // message structure
        // {
        //   "queue_config_sender_id": "uid",       #The sender's UID, to prevents sender consumer the message from itself
        //   "operation": "DELETE",                 #The operation of the message
        //   "configName": "name for config set",   #The name to identify the config
        //   "payload": {                           #The config itself
        //                "pattern": "queue.filter.regex",
        //                "maxQueueEntries": 0,
        //                "enqueueDelayFactorMillis": 0,
        //                "enqueueMaxDelayMillis": 0,
        //                "retryIntervals": [1, 2, 3]
        //              }
        // }
        if (!event.body().containsKey(QUEUE_CONFIG_SENDER_ID)) {
            return;
        }
        JsonObject body = event.body();
        if (uid.equals(body.getString(QUEUE_CONFIG_SENDER_ID))) {
            log.debug("publish msg from my self, drop it.");
            return;
        }
        if (body.containsKey(RedisquesAPI.OPERATION)) {
            String operation = body.getString(RedisquesAPI.OPERATION);
            if (DELETE.equals(operation)) {
                final String configName = event.body().getString(RedisquesAPI.PER_QUEUE_CONFIG_NAME);
                removeQueueConfigurationInternal(configName);
                log.debug("delete config {} from instance {}", configName, uid);
            } else {
                log.warn("Unsupported operation: {}", operation);
            }
        } else {
            // we need a message have both name and config body for add or update
            if (body.containsKey(RedisquesAPI.PAYLOAD) && body.containsKey(RedisquesAPI.PER_QUEUE_CONFIG_NAME)) {
                String name = body.getString(RedisquesAPI.PER_QUEUE_CONFIG_NAME);
                updateQueueConfigurationInternal(name, body.getJsonObject(RedisquesAPI.PAYLOAD));
            }
        }
    }

    private Future<Void> registerNodeLocalEventBusConsumer(long cleanupInterval) {
        Promise<Void> promise = Promise.promise();
        ContextInternal context = ((VertxInternal) vertx).createEventLoopContext();
        context.runOnContext(ignored -> {
            try {
                // A non-deployment context deliberately makes this consumer live for the Vert.x instance.
                MessageConsumer<JsonObject> consumer = vertx.eventBus().<JsonObject>consumer(QUEUE_CONFIG_EVENTBUS_SYNC_KEY,
                        QueueConfigurationProvider.this::handleQueueConfigurationSync);
                this.nodeLocalConfigSyncConsumer = consumer;
                consumer.completion().onComplete(registration -> {
                    if (registration.succeeded()) {
                        this.queueConfigCleanupTimerId = vertx.setPeriodic(Math.max(MIN_QUEUE_CONFIG_CLEANUP_INTERVAL, cleanupInterval),
                                event -> queueConfigurationCleanUp());
                        promise.complete();
                    } else {
                        promise.fail(registration.cause());
                    }
                });
            } catch (RuntimeException ex) {
                promise.fail(ex);
            }
        });
        return promise.future();
    }

    @Override
    public void close() {
        if (nodeLocalConfigSyncConsumer != null) {
            try {
                nodeLocalConfigSyncConsumer.unregister();
            } catch (RuntimeException ignored) {
                // ignore unregister errors during reset/close
            }
            nodeLocalConfigSyncConsumer = null;
        }
        if (queueConfigCleanupTimerId != null) {
            vertx.cancelTimer(queueConfigCleanupTimerId);
            queueConfigCleanupTimerId = null;
        }
    }

    public static NodeLocalSingletonProvider<QueueConfigurationProvider> provider(Vertx vertx, List<QueueConfiguration> defaultQueueConfigurations, long cleanupInterval) {
        return new NodeLocalSingletonProvider<>(
                vertx,
                "per-queue-config",
                () -> {
                    QueueConfigurationProvider provider = new QueueConfigurationProvider(vertx, defaultQueueConfigurations);
                    return provider.registerNodeLocalEventBusConsumer(cleanupInterval).map(provider);
                });
    }

    /**
     * return a cluster node based UUID which assigned to the QueueConfiguration
     *
     * @return UUID
     */
    public String getUid() {
        return uid;
    }

    /**
     * find the matching Queue-Configuration with the highest priority (ties broken by config name)
     *
     * @param queueName search configuration for that queue-name
     * @return null when no queueConfiguration's RegEx matches given queueName - else the QueueConfiguration
     */
    QueueConfiguration findQueueConfiguration(String queueName) {
        return queueConfigurations.entrySet().stream()
                .filter(e -> e.getValue().compiledPattern().matcher(queueName).matches())
                .min(CONFIG_PRECEDENCE)
                .map(Map.Entry::getValue)
                .orElse(null);
    }

    public BatchQueueItemsConfig findBatchQueueItemsConfig(String queueName) {
        return batchQueueItemsConfigs.find(queueName);
    }

    public List<Integer> findRetryIntervalConfig(String queueName) {
        return retryIntervalConfigs.find(queueName);
    }

    public long findEnqueueDelayConfig(String queueName, long queueLength) {
        EnqueueDelayPair enqueueDelayPair = enqueueDelayConfigs.find(queueName);
        if (enqueueDelayPair == null) {
            return 0L;
        }
        float enqueueDelayFactorMillis = enqueueDelayPair.enqueueDelayFactorMillis;
        if (enqueueDelayFactorMillis > 0f) {
            // minus one as we need the queueLength _before_ our en-queue here
            long delayReplyMillis = (long) ((queueLength - 1) * enqueueDelayFactorMillis);
            long max = enqueueDelayPair.enqueueDelayMillis;
            if (max > 0 && delayReplyMillis > max) {
                return max;
            }
            return delayReplyMillis;
        }
        return 0L;
    }

    public Integer findMaxQueueEntriesConfig(String queueName) {
        return maxQueueEntriesConfigs.find(queueName);
    }

    public long findEnqueuePatrolConfig(String queueName) {
        Long limit = enqueuePatrolConfigs.find(queueName);
        return limit == null ? 0 : limit;
    }


    /**
     * return an exist queue configuration by filter pattern
     *
     * @param name a name use for search the config
     * @return queue configuration if existed, otherwise NULL
     */
    public QueueConfiguration getQueueConfiguration(String name) {
        return queueConfigurations.get(name);
    }

    /**
     * add a new queue configuration, update if already exite, also publish to all other instances
     * Note: the pattern will not be updated if a config already exist
     *
     * @param configName a name of config
     * @param jsonObject json object witch contains the setting value
     */
    public void updateQueueConfiguration(String configName, JsonObject jsonObject) {

        updateQueueConfigurationInternal(configName, jsonObject);
        // publish to other instances in the cluster.
        JsonObject payload = new JsonObject();
        payload.put(QUEUE_CONFIG_SENDER_ID, uid);
        payload.put(RedisquesAPI.PAYLOAD, jsonObject);
        payload.put(RedisquesAPI.PER_QUEUE_CONFIG_NAME, configName);
        vertx.eventBus().publish(QUEUE_CONFIG_EVENTBUS_SYNC_KEY, payload);
    }

    /**
     * remove a config from current instance, also publish to all other instances
     *
     * @param configName the config name will delete
     */
    public void removeQueueConfiguration(String configName) {
        removeQueueConfigurationInternal(configName);
        // publish to other instances in the cluster.
        JsonObject payload = new JsonObject();
        payload.put(QUEUE_CONFIG_SENDER_ID, uid);
        payload.put(RedisquesAPI.OPERATION, DELETE);
        payload.put(RedisquesAPI.PER_QUEUE_CONFIG_NAME, configName);
        vertx.eventBus().publish(QUEUE_CONFIG_EVENTBUS_SYNC_KEY, payload);
    }

    /**
     * get one or all configurations, if a name is passed in, the matched one will return, if exists.
     * if "*" passed in all will return.
     *
     * @param name a config name or a "*" to match all.
     * @return
     */
    public Map<String, QueueConfiguration> getQueueConfigurations(String name) {
        if (name.equals("*")) {
            return queueConfigurations;
        }
        return queueConfigurations.entrySet()
                .stream()
                .filter(e -> name.equals(e.getKey()))
                .collect(Collectors.toMap(
                        Map.Entry::getKey,
                        Map.Entry::getValue
                ));
    }

    private void updateQueueConfigurationInternal(String name, JsonObject jsonObject) {
        QueueConfiguration queueConfiguration = getQueueConfiguration(name);

        boolean isNew = false;

        final String pattern = jsonObject.getString(RedisquesAPI.PER_QUEUE_CONFIG_PATTERN);

        if (StringUtil.isNullOrEmpty(pattern)) {
            throw new IllegalArgumentException("queue configuration pattern is empty");
        }

        // an existing config is updated by reference, so validate everything on a scratch instance first:
        // a rejected update must not leave the existing config half applied.
        applyConfigurationValues(new QueueConfiguration(), jsonObject);

        if (queueConfiguration == null) {
            // we don't have a config with given name.
            queueConfiguration = new QueueConfiguration(pattern);
            isNew = true;
        }

        queueConfiguration.withLastRegisterTime(System.currentTimeMillis());
        applyConfigurationValues(queueConfiguration, jsonObject);

        // exists one is updates by reference
        if (isNew) {
            queueConfigurations.put(name, queueConfiguration);
        }
        updateQueueConfigurationCategories(name, queueConfiguration);
    }

    private static void applyConfigurationValues(QueueConfiguration queueConfiguration, JsonObject jsonObject) {
        if (jsonObject.containsKey(RedisquesAPI.PER_QUEUE_CONFIG_EXPIRE_TIMEOUT)) {
            queueConfiguration.withConfigExpireTimeout(jsonObject.getLong(RedisquesAPI.PER_QUEUE_CONFIG_EXPIRE_TIMEOUT));
        }
        if (jsonObject.containsKey(RedisquesAPI.PER_QUEUE_CONFIG_MAXIMUM_ITEM_IN_BATCH_DISPATCH)) {
            queueConfiguration.withMaximumItemInBatchDispatch(jsonObject.getInteger(RedisquesAPI.PER_QUEUE_CONFIG_MAXIMUM_ITEM_IN_BATCH_DISPATCH));
        }
        if (jsonObject.containsKey(RedisquesAPI.PER_QUEUE_CONFIG_MINIMUM_ITEM_IN_BATCH_DISPATCH)) {
            queueConfiguration.withMinimumItemInBatchDispatch(jsonObject.getInteger(RedisquesAPI.PER_QUEUE_CONFIG_MINIMUM_ITEM_IN_BATCH_DISPATCH));
        }
        if (jsonObject.containsKey(RedisquesAPI.PER_QUEUE_CONFIG_MAX_BATCH_DISPATCH_WAIT_TIMEOUT)) {
            queueConfiguration.withMaxBatchItemDispatchWaitTimeout(jsonObject.getInteger(RedisquesAPI.PER_QUEUE_CONFIG_MAX_BATCH_DISPATCH_WAIT_TIMEOUT));
        }
        if (jsonObject.containsKey(RedisquesAPI.PER_QUEUE_CONFIG_MAX_QUEUE_ENTRIES)) {
            queueConfiguration.withMaxQueueEntries(jsonObject.getInteger(RedisquesAPI.PER_QUEUE_CONFIG_MAX_QUEUE_ENTRIES));
        }
        if (jsonObject.containsKey(RedisquesAPI.PER_QUEUE_CONFIG_ENQUEUE_DELAY_FACTOR_MILLIS)) {
            queueConfiguration.withEnqueueDelayMillisPerSize(jsonObject.getInteger(RedisquesAPI.PER_QUEUE_CONFIG_ENQUEUE_DELAY_FACTOR_MILLIS));
        }
        if (jsonObject.containsKey(RedisquesAPI.PER_QUEUE_CONFIG_ENQUEUE_MAX_DELAY_MILLIS)) {
            queueConfiguration.withEnqueueMaxDelayMillis(jsonObject.getInteger(RedisquesAPI.PER_QUEUE_CONFIG_ENQUEUE_MAX_DELAY_MILLIS));
        }
        if (jsonObject.containsKey(RedisquesAPI.PER_QUEUE_CONFIG_RETRY_INTERVALS)) {
            queueConfiguration.withRetryIntervals(jsonObject.getJsonArray(RedisquesAPI.PER_QUEUE_CONFIG_RETRY_INTERVALS).stream()
                    .mapToInt(v -> ((Number) v).intValue())
                    .toArray());
        }
        if (jsonObject.containsKey(RedisquesAPI.PER_QUEUE_CONFIG_MAX_QUEUE_PATROL_LIMIT)) {
            queueConfiguration.withEnqueuePatrolLimit(jsonObject.getInteger(RedisquesAPI.PER_QUEUE_CONFIG_MAX_QUEUE_PATROL_LIMIT));
        }
        if (jsonObject.containsKey(RedisquesAPI.PER_QUEUE_CONFIG_PRIORITY)) {
            queueConfiguration.withPriority(jsonObject.getInteger(RedisquesAPI.PER_QUEUE_CONFIG_PRIORITY));
        }
    }

    private void removeQueueConfigurationInternal(String configName) {
        if (queueConfigurations.remove(configName) != null) {
            removeQueueConfigurationCategories(configName);
        }
    }

    // sync config into all categories, keyed by config name
    private void updateQueueConfigurationCategories(String configName, QueueConfiguration queueConfiguration) {
        // Retry intervals
        if (queueConfiguration.getRetryIntervals() == null || queueConfiguration.getRetryIntervals().length == 0) {
            // We don't have a setting for this
            retryIntervalConfigs.remove(configName);
        } else {
            List<Integer> retryIntervalsList = Arrays.stream(queueConfiguration.getRetryIntervals())
                    .boxed()
                    .collect(Collectors.toList());

            retryIntervalConfigs.put(configName, queueConfiguration, retryIntervalsList);
        }

        // Max Queue Entries
        if (queueConfiguration.getMaxQueueEntries() <= 0) {
            // We don't have a setting for this
            maxQueueEntriesConfigs.remove(configName);
        } else {
            maxQueueEntriesConfigs.put(configName, queueConfiguration, queueConfiguration.getMaxQueueEntries());
        }

        //Enqueue Patrol
        if (queueConfiguration.getEnqueuePatrolLimit() <= 0) {
            // We don't have a setting for this
            enqueuePatrolConfigs.remove(configName);
        } else {
            enqueuePatrolConfigs.put(configName, queueConfiguration, queueConfiguration.getEnqueuePatrolLimit());
        }

        // Enqueue Delay
        if (queueConfiguration.getEnqueueDelayFactorMillis() <= 0) {
            // We don't have a setting for this
            enqueueDelayConfigs.remove(configName);
        } else {
            EnqueueDelayPair enqueueDelayPair = new EnqueueDelayPair();
            enqueueDelayPair.enqueueDelayFactorMillis = queueConfiguration.getEnqueueDelayFactorMillis();
            enqueueDelayPair.enqueueDelayMillis = queueConfiguration.getEnqueueMaxDelayMillis();
            enqueueDelayConfigs.put(configName, queueConfiguration, enqueueDelayPair);
        }

        // batch queue item dispatch
        if (queueConfiguration.getMaximumItemInBatchDispatch() <= 0) {
            // We don't have a setting for this
            batchQueueItemsConfigs.remove(configName);
        } else {
            BatchQueueItemsConfig batchQueueItemsConfig = new BatchQueueItemsConfig();
            batchQueueItemsConfig.maximumItemInBatchDispatch = queueConfiguration.getMaximumItemInBatchDispatch();
            batchQueueItemsConfig.minimumItemInBatchDispatch = queueConfiguration.getMinimumItemInBatchDispatch();
            batchQueueItemsConfig.maxBatchItemDispatchWaitTimeout = queueConfiguration.getMaxBatchItemDispatchWaitTimeout();
            batchQueueItemsConfigs.put(configName, queueConfiguration, batchQueueItemsConfig);
        }
    }

    // remove config from all categories
    private void removeQueueConfigurationCategories(String configName) {
        retryIntervalConfigs.remove(configName);
        maxQueueEntriesConfigs.remove(configName);
        enqueueDelayConfigs.remove(configName);
        enqueuePatrolConfigs.remove(configName);
        batchQueueItemsConfigs.remove(configName);
    }

    @VisibleForTesting
    public static void reset() {
        NodeLocalObjectRegistry.reset(QueueConfigurationProvider.class);
    }

    private void loadStaticConfigs() {
        if (defaultQueueConfigurations != null) {
            defaultQueueConfigurations.forEach(queueConfiguration -> {
                queueConfigurations.put(queueConfiguration.getPattern(), queueConfiguration);
                updateQueueConfigurationCategories(queueConfiguration.getPattern(), queueConfiguration);
            });
        }
    }

    // remove expired queue configurations
    private void queueConfigurationCleanUp() {
        Iterator<Map.Entry<String, QueueConfiguration>> iterator = queueConfigurations.entrySet().iterator();
        while (iterator.hasNext()) {
            Map.Entry<String, QueueConfiguration> entry = iterator.next();
            if (entry.getValue().getConfigExpireTimeout() > 0) {
                long expires = (entry.getValue().getConfigExpireTimeout() * 1000) + entry.getValue().getLastRegisterTime();
                if (expires < System.currentTimeMillis()) {
                    removeQueueConfigurationCategories(entry.getKey());
                    iterator.remove();
                }
            }
        }
    }
}
