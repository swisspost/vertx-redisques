package org.swisspush.redisques;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Strings;
import io.micrometer.core.instrument.MeterRegistry;
import io.vertx.core.AbstractVerticle;
import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.eventbus.Message;
import io.vertx.core.eventbus.MessageConsumer;
import io.vertx.core.http.HttpServer;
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
    private volatile boolean configurationProviderAcquired;
    private MessageConsumerManager consumerManager;

    private DequeueStatisticCollector dequeueStatisticCollector;
    private QueueStatisticsCollector queueStatisticsCollector;
    private MeterRegistry meterRegistry;
    private MemoryUsageProvider memoryUsageProvider;
    private DefaultMemoryUsageProvider ownedDefaultMemoryUsageProvider;
    private RedisMonitor redisMonitor;
    private QueueMetrics queueMetrics;
    private Future<HttpServer> httpServerStartFuture;

    private QueueRegistryService queueRegistryService;
    private QueueActionsService queueActionsService;
    private QueueStatsService queueStatsService;
    private QueueConfigurationProvider queueConfigurationProvider;
    private MessageConsumer<JsonObject> operationsMessageConsumer;
    private Future<Void> shutdownFuture;
    private volatile Future<Void> configurationReleaseFuture;
    private volatile Future<Void> consumerReleaseFuture;
    private volatile Future<Void> ownedBackgroundStopFuture;
    private volatile Future<Void> httpServerCloseFuture;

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

        httpServerStartFuture = RedisquesHttpRequestHandler.start(vertx, configuration, queueStatsService, exceptionFactory);

        // only initialize memoryUsageProvider when not provided in the constructor
        if (memoryUsageProvider == null) {
            ownedDefaultMemoryUsageProvider = new DefaultMemoryUsageProvider(redisService, vertx,
                    configurationProvider.configuration().getMemoryUsageCheckIntervalSec());
            memoryUsageProvider = ownedDefaultMemoryUsageProvider;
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
                    shutdownForRequest(body)
                            .onComplete(result -> {
                                JsonObject reply = new JsonObject().put(STATUS, result.succeeded() ? OK : ERROR);
                                if (result.failed()) {
                                    reply.put(MESSAGE, Strings.nullToEmpty(result.cause().getMessage()));
                                }
                                if (event.replyAddress() != null) {
                                    event.reply(reply);
                                }
                            });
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

    public Future<Void> shutdown() {
        synchronized (this) {
            if (shutdownFuture != null) {
                return shutdownFuture;
            }
        }
        return shutdown(getShutdownTimeoutMs());
    }

    public Future<Void> shutdown(long timeoutMs) {
        if (!ShutdownDeadline.isSupportedTimeout(timeoutMs)) {
            return Future.failedFuture("shutdown timeout is outside the supported range 1.."
                    + ShutdownDeadline.MAX_TIMEOUT_MILLIS + "ms");
        }
        Promise<Void> result;
        ShutdownDeadline deadline;
        Context shutdownContext;
        synchronized (this) {
            if (shutdownFuture != null) {
                return shutdownFuture;
            }
            if (vertx == null || context == null) {
                return Future.failedFuture("RedisQues has not been started");
            }
            long firstCallNanos = System.nanoTime();
            deadline = new ShutdownDeadline(vertx, timeoutMs, firstCallNanos, false);
            shutdownContext = context;
            result = Promise.promise();
            shutdownFuture = result.future();
        }
        deadline.onExpire(this::expireShutdown);
        deadline.expiredFuture().onFailure(result::tryFail);
        shutdownContext.runOnContext(ignored -> {
            deadline.startTimer();
            beginShutdown(deadline, result);
        });
        return shutdownFuture;
    }

    @Override
    public void stop(Promise<Void> stopPromise) {
        shutdown().onComplete(stopPromise);
    }

    private long getShutdownTimeoutMs() {
        return configurationProvider == null
                ? 240_000L
                : configurationProvider.configuration().getShutdownTimeoutMs();
    }

    private Future<Void> shutdownForRequest(JsonObject body) {
        if (!body.containsKey(PAYLOAD)) {
            return shutdown();
        }
        Object rawPayload = body.getValue(PAYLOAD);
        if (!(rawPayload instanceof JsonObject)) {
            return Future.failedFuture("stop payload must be an object");
        }
        JsonObject payload = (JsonObject) rawPayload;
        if (!payload.containsKey(SHUTDOWN_TIMEOUT_MS)) {
            return shutdown();
        }
        Object rawTimeout = payload.getValue(SHUTDOWN_TIMEOUT_MS);
        if (!(rawTimeout instanceof Integer || rawTimeout instanceof Long
                || rawTimeout instanceof Short || rawTimeout instanceof Byte)) {
            return Future.failedFuture("shutdown timeout must be an integer number of milliseconds");
        }
        return shutdown(((Number) rawTimeout).longValue());
    }

    private void beginShutdown(ShutdownDeadline deadline, Promise<Void> result) {
        deadline.addDiagnosticSupplier(this::consumerCleanupDiagnostic);
        deadline.addDiagnosticSupplier(this::configurationCleanupDiagnostic);
        deadline.addDiagnosticSupplier(this::ownedBackgroundDiagnostic);
        deadline.addDiagnosticSupplier(this::httpCloseDiagnostic);
        try {
            stopRedisMonitor();
        } catch (RuntimeException cleanupFailure) {
            log.warn("Failed to stop Redis monitor during shutdown", cleanupFailure);
        }
        deadline.setPhase("background stop and queue drain");
        Future<Void> backgroundStop = stopOwnedBackgroundResourcesOnce();
        Future<Void> registryStop;
        try {
            registryStop = queueRegistryService == null
                    ? Future.succeededFuture()
                    : queueRegistryService.stop(deadline);
        } catch (RuntimeException ex) {
            registryStop = Future.failedFuture(ex);
        }
        deadline.within(Future.join(backgroundStop, registryStop), "background stop and queue drain").onComplete(drainResult -> {
            if (deadline.isExpired()) {
                return;
            }
            deadline.setPhase("HTTP server close");
            Future<Void> httpClose = closeHttpServerOnce();
            deadline.within(httpClose, "HTTP server close").onComplete(httpResult -> {
                if (deadline.isExpired()) {
                    return;
                }
                deadline.setPhase("consumer unregister and configuration release");
                Future<Void> consumerStop = unregisterConsumersOnce();
                Future<Void> configurationStop = releaseConfigurationOnce();
                deadline.within(Future.join(consumerStop, configurationStop), "consumer unregister and configuration release")
                    .onComplete(cleanupResult -> {
                        if (deadline.isExpired()) {
                            return;
                        }
                        Throwable failure = drainResult.failed() ? drainResult.cause()
                                : httpResult.failed() ? httpResult.cause()
                                : cleanupResult.failed() ? cleanupResult.cause() : null;
                        if (deadline.complete() && failure == null) {
                            result.tryComplete();
                        } else if (!deadline.isExpired()) {
                            deadline.complete();
                            result.tryFail(failure == null ? new IllegalStateException("Shutdown deadline expired") : failure);
                        }
                    });
            });
        });
    }

    private void expireShutdown(ShutdownDeadline.ShutdownTimeoutException failure) {
        log.error("RedisQues shutdown timed out", failure);
        if (queueRegistryService != null) {
            try {
                queueRegistryService.expireStop(failure);
            } catch (RuntimeException cleanupFailure) {
                log.warn("Failed to initiate queue registry cleanup after shutdown timeout", cleanupFailure);
            }
        }
        try {
            stopRedisMonitor();
        } catch (RuntimeException cleanupFailure) {
            log.warn("Failed to stop Redis monitor after shutdown timeout", cleanupFailure);
        }
        try {
            stopOwnedBackgroundResourcesOnce();
        } catch (RuntimeException cleanupFailure) {
            log.warn("Failed to initiate owned background cleanup after shutdown timeout", cleanupFailure);
        }
        try {
            closeHttpServerOnce();
        } catch (RuntimeException cleanupFailure) {
            log.warn("Failed to initiate HTTP server close after shutdown timeout", cleanupFailure);
        }
        try {
            unregisterConsumersOnce();
        } catch (RuntimeException cleanupFailure) {
            log.warn("Failed to initiate event-bus cleanup after shutdown timeout", cleanupFailure);
        }
        try {
            releaseConfigurationOnce();
        } catch (RuntimeException cleanupFailure) {
            log.warn("Failed to initiate configuration cleanup after shutdown timeout", cleanupFailure);
        }
    }

    private void stopRedisMonitor() {
        if (redisMonitor != null) {
            redisMonitor.stop();
            redisMonitor = null;
        }
    }

    private synchronized Future<Void> stopOwnedBackgroundResourcesOnce() {
        if (ownedBackgroundStopFuture != null) {
            return ownedBackgroundStopFuture;
        }
        Future<Void> memoryStop = Future.succeededFuture();
        Future<Void> metricsStop = Future.succeededFuture();
        try {
            if (ownedDefaultMemoryUsageProvider != null) {
                memoryStop = ownedDefaultMemoryUsageProvider.stop();
            }
        } catch (RuntimeException ex) {
            memoryStop = Future.failedFuture(ex);
        }
        try {
            if (queueMetrics != null) {
                metricsStop = queueMetrics.stop();
            }
        } catch (RuntimeException ex) {
            metricsStop = Future.failedFuture(ex);
        }
        ownedBackgroundStopFuture = Future.join(memoryStop, metricsStop).mapEmpty();
        return ownedBackgroundStopFuture;
    }

    private synchronized Future<Void> closeHttpServerOnce() {
        if (httpServerCloseFuture != null) {
            return httpServerCloseFuture;
        }
        Promise<Void> closing = Promise.promise();
        httpServerCloseFuture = closing.future();
        Future<HttpServer> started = httpServerStartFuture;
        if (started == null) {
            closing.complete();
            return httpServerCloseFuture;
        }
        started.onComplete(startResult -> {
            if (startResult.failed() || startResult.result() == null) {
                closing.complete();
                return;
            }
            try {
                startResult.result().close().onComplete(closing);
            } catch (RuntimeException ex) {
                closing.tryFail(ex);
            }
        });
        return httpServerCloseFuture;
    }

    private String ownedBackgroundDiagnostic() {
        Future<Void> stop = ownedBackgroundStopFuture;
        return stop != null && !stop.isComplete() ? "owned background stop future pending" : null;
    }

    private String httpCloseDiagnostic() {
        Future<Void> close = httpServerCloseFuture;
        return close != null && !close.isComplete() ? "HTTP server close future pending" : null;
    }

    private synchronized Future<Void> releaseConfigurationOnce() {
        if (configurationReleaseFuture != null) {
            return configurationReleaseFuture;
        }
        if (!configurationProviderAcquired) {
            configurationReleaseFuture = Future.succeededFuture();
            return configurationReleaseFuture;
        }
        configurationProviderAcquired = false;
        try {
            configurationReleaseFuture = ((DefaultRedisquesConfigurationProvider) configurationProvider).release();
        } catch (RuntimeException ex) {
            configurationReleaseFuture = Future.failedFuture(ex);
        }
        return configurationReleaseFuture;
    }

    private synchronized Future<Void> unregisterConsumersOnce() {
        if (consumerReleaseFuture != null) {
            return consumerReleaseFuture;
        }
        try {
            consumerReleaseFuture = consumerManager == null
                    ? Future.succeededFuture()
                    : consumerManager.unregisterAll();
        } catch (RuntimeException ex) {
            consumerReleaseFuture = Future.failedFuture(ex);
        }
        return consumerReleaseFuture;
    }

    private String consumerCleanupDiagnostic() {
        Future<Void> cleanup = consumerReleaseFuture;
        return cleanup != null && !cleanup.isComplete() ? "consumer unregister future pending" : null;
    }

    private String configurationCleanupDiagnostic() {
        Future<Void> cleanup = configurationReleaseFuture;
        return cleanup != null && !cleanup.isComplete() ? "configuration release future pending" : null;
    }

    public QueueStatisticsCollector getQueueStatisticsCollector() {
        return queueStatisticsCollector;
    }
}
