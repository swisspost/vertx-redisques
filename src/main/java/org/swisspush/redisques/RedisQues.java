package org.swisspush.redisques;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Strings;
import io.micrometer.core.instrument.MeterRegistry;
import io.vertx.core.AbstractVerticle;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.eventbus.Message;
import io.vertx.core.eventbus.MessageConsumer;
import io.vertx.core.json.JsonObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.swisspush.redisques.exception.RedisQuesExceptionFactory;
import org.swisspush.redisques.handler.RedisquesHttpRequestHandler;
import org.swisspush.redisques.migration.MigrateTool;
import org.swisspush.redisques.queue.KeyspaceHelper;
import org.swisspush.redisques.queue.QueueActionsService;
import org.swisspush.redisques.queue.QueueConsumerRunner;
import org.swisspush.redisques.queue.QueueMetrics;
import org.swisspush.redisques.queue.QueueRegistryService;
import org.swisspush.redisques.queue.RedisService;
import org.swisspush.redisques.scheduling.PeriodicSkipScheduler;
import org.swisspush.redisques.util.*;

import java.util.UUID;
import java.util.concurrent.Semaphore;

import static org.swisspush.redisques.exception.RedisQuesExceptionFactory.newThriftyExceptionFactory;
import static org.swisspush.redisques.util.RedisquesAPI.*;

public class RedisQues extends AbstractVerticle {
    private static final Logger log = LoggerFactory.getLogger(RedisQues.class);
    private static volatile boolean migrationToolDisabled = false;
    // Identifies the consumer
    private final String uid = UUID.randomUUID().toString();

    private RedisProvider redisProvider;
    private RedisService redisService;
    private KeyspaceHelper keyspaceHelper;
    private RedisquesConfigurationProvider configurationProvider;
    private boolean configurationProviderAcquired;
    private MessageConsumerManager consumerManager;

    private DequeueStatisticCollector dequeueStatisticCollector;
    private QueueStatisticsCollector queueStatisticsCollector;
    private MeterRegistry meterRegistry;
    private MemoryUsageProvider memoryUsageProvider;
    private RedisMonitor redisMonitor;
    private QueueMetrics queueMetrics;

    private QueueRegistryService queueRegistryService;
    private QueueActionsService queueActionsService;
    private QueueStatsService queueStatsService;
    private QueueConfigurationProvider queueConfigurationProvider;
    private MessageConsumer<JsonObject> operationsMessageConsumer;
    private Future<Void> stopFuture;
    private Promise<Void> nativeStopPromise;

    private final RedisQuesExceptionFactory exceptionFactory;
    private PeriodicSkipScheduler periodicSkipScheduler;
    private final Semaphore redisMonitoringReqQuota;
    private final Semaphore checkQueueRequestsQuota;
    private final Semaphore queueStatsRequestQuota;
    private final Semaphore getQueuesItemsCountRedisRequestQuota;
    private final Semaphore activeQueueRegRefreshReqQuota;

    public RedisQues() {
        this(null, null, null, newThriftyExceptionFactory(), new Semaphore(Integer.MAX_VALUE),
                new Semaphore(Integer.MAX_VALUE), new Semaphore(Integer.MAX_VALUE), new Semaphore(Integer.MAX_VALUE),
                new Semaphore(Integer.MAX_VALUE));
        log.warn("Fallback to legacy behavior and allow up to {} simultaneous requests to redis", Integer.MAX_VALUE);
    }

    public RedisQues(
            MemoryUsageProvider memoryUsageProvider,
            RedisquesConfigurationProvider configurationProvider,
            RedisProvider redisProvider,
            RedisQuesExceptionFactory exceptionFactory,
            Semaphore redisMonitoringReqQuota,
            Semaphore activeQueueRegRefreshReqQuota,
            Semaphore checkQueueRequestsQuota,
            Semaphore queueStatsRequestQuota,
            Semaphore getQueuesItemsCountRedisRequestQuota
    ) {
        this(memoryUsageProvider, configurationProvider, redisProvider, exceptionFactory, redisMonitoringReqQuota,
                activeQueueRegRefreshReqQuota, checkQueueRequestsQuota, queueStatsRequestQuota, getQueuesItemsCountRedisRequestQuota, null);
    }

    public RedisQues(
            MemoryUsageProvider memoryUsageProvider,
            RedisquesConfigurationProvider configurationProvider,
            RedisProvider redisProvider,
            RedisQuesExceptionFactory exceptionFactory,
            Semaphore redisMonitoringReqQuota,
            Semaphore activeQueueRegRefreshReqQuota,
            Semaphore checkQueueRequestsQuota,
            Semaphore queueStatsRequestQuota,
            Semaphore getQueuesItemsCountRedisRequestQuota,
            MeterRegistry meterRegistry
    ) {
        this.memoryUsageProvider = memoryUsageProvider;
        this.configurationProvider = configurationProvider;
        this.redisProvider = redisProvider;
        this.exceptionFactory = exceptionFactory;
        this.redisMonitoringReqQuota = redisMonitoringReqQuota;
        this.activeQueueRegRefreshReqQuota = activeQueueRegRefreshReqQuota;
        this.checkQueueRequestsQuota = checkQueueRequestsQuota;
        this.queueStatsRequestQuota = queueStatsRequestQuota;
        this.getQueuesItemsCountRedisRequestQuota = getQueuesItemsCountRedisRequestQuota;
        this.meterRegistry = meterRegistry;
    }

    public static RedisQuesBuilder builder() {
        return new RedisQuesBuilder();
    }

    public String getUid() {
        return uid;
    }

    @Override
    public void start(Promise<Void> promise) {
        log.info("Started with UID {}", uid);

        consumerManager = new MessageConsumerManager(vertx);
        if (this.configurationProvider == null) {
            this.configurationProvider = new DefaultRedisquesConfigurationProvider(vertx, config());
        }
        if (this.configurationProvider instanceof DefaultRedisquesConfigurationProvider) {
            ((DefaultRedisquesConfigurationProvider) this.configurationProvider).acquire().onComplete(acquired -> {
                context.runOnContext(ignored -> {
                    if (acquired.failed()) {
                        promise.fail(acquired.cause());
                    } else {
                        configurationProviderAcquired = true;
                        startWithConfigurationProvider(promise);
                    }
                });
            });
            return;
        }
        startWithConfigurationProvider(promise);
    }

    private void startWithConfigurationProvider(Promise<Void> promise) {
        if (this.periodicSkipScheduler == null) {
            this.periodicSkipScheduler = new PeriodicSkipScheduler(vertx);
        }

        RedisquesConfiguration modConfig = configurationProvider.configuration();
        log.info("Starting Redisques module with configuration: {}", configurationProvider.configuration());

        if (redisProvider == null) {
            redisProvider = new DefaultRedisProvider(vertx, configurationProvider);
        }
        this.keyspaceHelper = new KeyspaceHelper(modConfig, uid);

        redisProvider.redis().onComplete(event -> {
            if (event.succeeded()) {
                redisService = new RedisService(vertx, redisProvider, configurationProvider);
                if (this.dequeueStatisticCollector == null) {
                    this.dequeueStatisticCollector = new DequeueStatisticCollector(vertx, modConfig.isDequeueStatsEnabled(), redisService, keyspaceHelper);
                }
                QueueConfigurationProvider.provider(vertx, configurationProvider.configuration().getQueueConfigurations(),
                        configurationProvider.configuration().getQueueConfigCleanupInterval()).get().onComplete(event1 -> {
                    if (event1.succeeded()) {
                        RedisQues.this.queueConfigurationProvider = event1.result();
                        if (migrationToolDisabled) {
                            initialize();
                            promise.complete();
                            return;
                        }

                        MigrateTool migrateTool = new MigrateTool(vertx, this.configurationProvider, redisService, keyspaceHelper, uid);
                        // add migration task here
                        // migrateTool.addTask();

                        migrateTool.start().onComplete(migrateResult -> {
                            log.info("Migration done, will continue to start the RedisQues");
                            initialize();
                            promise.complete();
                        });
                    } else {
                        log.error("Failed to start Redisques module with configuration: {}", event1.cause().getMessage());
                        promise.fail(new Exception(event1.cause()));
                    }
                });
            } else {
                promise.fail(new Exception(event.cause()));
            }
        });
    }

    private void initialize() {
        RedisquesConfiguration configuration = configurationProvider.configuration();

        this.queueStatisticsCollector = new QueueStatisticsCollector(
                redisService, keyspaceHelper, vertx, exceptionFactory, redisMonitoringReqQuota,
                configuration.getQueueSpeedIntervalSec(), configurationProvider);

        this.queueStatsService = new QueueStatsService(
                vertx, configuration, keyspaceHelper.getAddress(), queueStatisticsCollector, dequeueStatisticCollector,
                exceptionFactory, queueStatsRequestQuota);

        this.queueMetrics = new QueueMetrics(vertx, keyspaceHelper, redisService, meterRegistry, configurationProvider, exceptionFactory);
        queueMetrics.initMicrometerMetrics();
        MeterRegistry resolvedRegistry = queueMetrics.getMeterRegistry();

        RedisquesHttpRequestHandler.init(vertx, configuration, queueStatsService, exceptionFactory);

        // only initialize memoryUsageProvider when not provided in the constructor
        if (memoryUsageProvider == null) {
            memoryUsageProvider = new DefaultMemoryUsageProvider(redisService, vertx,
                    configurationProvider.configuration().getMemoryUsageCheckIntervalSec());
        }
        assert getQueuesItemsCountRedisRequestQuota != null;

        this.queueRegistryService = new QueueRegistryService(vertx, redisService, configurationProvider, exceptionFactory,
                keyspaceHelper, queueMetrics, queueStatsService, queueStatisticsCollector, checkQueueRequestsQuota, activeQueueRegRefreshReqQuota, queueConfigurationProvider, consumerManager);
        this.queueActionsService = new QueueActionsService(vertx, queueRegistryService, redisService, keyspaceHelper, configurationProvider,
                exceptionFactory, memoryUsageProvider, queueStatisticsCollector, getQueuesItemsCountRedisRequestQuota, resolvedRegistry, queueConfigurationProvider, consumerManager);

        // Handles operations
        operationsMessageConsumer = consumerManager.consumer(keyspaceHelper.getAddress(), operationsHandler());
        registerMetricsGathering(configuration);
    }

    private Handler<Message<JsonObject>> operationsHandler() {
        return event -> {
            final JsonObject body = event.body();
            if (body == null)
                throw new NullPointerException("Why is body empty? addr=" + event.address() + "  replyAddr=" + event.replyAddress());
            String operation = body.getString(OPERATION);
            log.trace("RedisQues got operation: {}", operation);

            QueueOperation queueOperation = QueueOperation.fromString(operation);
            if (queueOperation == null) {
                unsupportedOperation(operation, event);
                return;
            }

            // handle system operations
            switch (queueOperation) {
                case check:
                    queueRegistryService.checkQueues().onFailure(ex -> {
                        if (log.isWarnEnabled()) {
                            log.warn("TODO error handling", exceptionFactory.newException(ex));
                        }
                    });
                    return;
                case reset:
                    queueRegistryService.resetConsumers();
                    return;
                case stop:
                    queueRegistryService.gracefulStop(aVoid -> {/*no-op*/});
                    return;
            }

            // handle queue action operations
            queueActionsService.handle(queueOperation, event);
        };
    }

    private void unsupportedOperation(String operation, Message<JsonObject> event) {
        JsonObject reply = new JsonObject();
        String message = "QUEUE_ERROR: Unsupported operation received: " + operation;
        log.error(message);
        reply.put(STATUS, ERROR);
        reply.put(MESSAGE, message);
        event.reply(reply);
    }

    private void registerMetricsGathering(RedisquesConfiguration configuration) {
        if (!configuration.getRedisMonitoringEnabled()) {
            return;
        }

        String metricsAddress = configuration.getPublishMetricsAddress();
        if (Strings.isNullOrEmpty(metricsAddress)) {
            return;
        }
        String metricStorageName = configuration.getMetricStorageName();
        int metricRefreshPeriod = configuration.getMetricRefreshPeriod();

        redisMonitor = new RedisMonitor(vertx, redisService, metricsAddress, metricStorageName, metricRefreshPeriod);
        redisMonitor.start();
    }

    @VisibleForTesting
    public QueueConsumerRunner getQueueConsumerRunner() {
        return queueRegistryService.getQueueConsumerRunner();
    }

    @VisibleForTesting
    public QueueRegistryService getQueueRegistryService() {
        return queueRegistryService;
    }

    @VisibleForTesting
    public KeyspaceHelper getKeyspaceHelper() {
        return keyspaceHelper;
    }

    @VisibleForTesting
    public RedisService getRedisService() {
        return redisService;
    }

    @VisibleForTesting
    public RedisquesConfigurationProvider getConfigurationProvider() {
        return configurationProvider;
    }

    @VisibleForTesting
    public void disableMigrationTool() {
        migrationToolDisabled = true;
    }

    @Override
    public void stop(Promise<Void> stopPromise) {
        Future<Void> sharedStop;
        boolean startStop = false;
        synchronized (this) {
            if (nativeStopPromise == null) {
                nativeStopPromise = Promise.promise();
                this.stopFuture = nativeStopPromise.future();
                startStop = true;
            }
            sharedStop = stopFuture;
        }
        sharedStop.onComplete(stopPromise);
        if (!startStop) {
            return;
        }

        if (redisMonitor != null) {
            redisMonitor.stop();
            redisMonitor = null;
        }

        Future<Void> registryStop = queueRegistryService == null
                ? Future.succeededFuture()
                : queueRegistryService.stop();
        registryStop.onComplete(registryResult -> {
            Future<Void> consumerStop = consumerManager == null || consumerManager.isClosed()
                    ? Future.succeededFuture()
                    : consumerManager.unregisterAll();
            Future<Void> configurationStop = Future.succeededFuture();
            if (configurationProviderAcquired) {
                configurationProviderAcquired = false;
                configurationStop = ((DefaultRedisquesConfigurationProvider) configurationProvider).release();
            }

            Future.join(consumerStop, configurationStop).onComplete(cleanupResult -> {
                if (registryResult.failed()) {
                    nativeStopPromise.tryFail(registryResult.cause());
                } else if (cleanupResult.failed()) {
                    nativeStopPromise.tryFail(cleanupResult.cause());
                } else {
                    nativeStopPromise.tryComplete();
                }
            });
        });
    }

    public QueueStatisticsCollector getQueueStatisticsCollector() {
        return queueStatisticsCollector;
    }
}
