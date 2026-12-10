package org.swisspush.redisques.metrics;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.netty.util.internal.StringUtil;
import io.vertx.core.AsyncResult;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.Message;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.swisspush.redisques.QueueState;
import org.swisspush.redisques.exception.NoStacktraceException;
import org.swisspush.redisques.lock.Lock;
import org.swisspush.redisques.queue.KeyspaceHelper;
import org.swisspush.redisques.util.LockUtil;
import org.swisspush.redisques.util.MetricMeter;
import org.swisspush.redisques.util.MetricTags;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

import static org.swisspush.redisques.util.DebugInfo.__WHERE__;
import static org.swisspush.redisques.util.RedisquesAPI.*;

public class MetricsCollector {

    private static final Logger log = LoggerFactory.getLogger(MetricsCollector.class);
    private final Vertx vertx;
    private final Lock lock;
    private final KeyspaceHelper keyspaceHelper;
    private final long metricCollectIntervalMs;

    private static final String DEFAULT_IDENTIFIER = "default";
    private final String UPDATE_ACTIVE_QUEUES_LOCK;
    private final String UPDATE_MAX_QUEUE_SIZE_LOCK;
    private final String UPDATE_QUEUE_STATE_COUNT_LOCK;

    private final AtomicLong activeQueuesCount;
    private final AtomicLong maxQueueSize;
    private final AtomicLong queueStateReadyCount = new AtomicLong(0);
    private final AtomicLong queueStateConsumingCount = new AtomicLong(0);

    public MetricsCollector(Vertx vertx, KeyspaceHelper keyspaceHelper,
                            String identifier, MeterRegistry meterRegistry, Lock lock, long metricCollectIntervalSec) {
        this(vertx, keyspaceHelper, identifier, meterRegistry, lock, metricCollectIntervalSec,
                new AtomicLong(), new AtomicLong(), true);
    }

    MetricsCollector(Vertx vertx, KeyspaceHelper keyspaceHelper, String identifier, MeterRegistry meterRegistry,
                     Lock lock, long metricCollectIntervalSec, AtomicLong activeQueuesCount,
                     AtomicLong maxQueueSize, boolean registerGauges) {
        this.vertx = vertx;
        this.keyspaceHelper = keyspaceHelper;
        this.lock = lock;
        this.metricCollectIntervalMs = metricCollectIntervalSec * 1000;
        this.activeQueuesCount = activeQueuesCount;
        this.maxQueueSize = maxQueueSize;

        String id = identifier;

        if (StringUtil.isNullOrEmpty(id)) {
            id = DEFAULT_IDENTIFIER;
        }

        String hostName = "unknown";
        try {
            hostName = InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
            throw new RuntimeException(e);
        }
        UPDATE_ACTIVE_QUEUES_LOCK = "updateActiveQueuesLock_" + hostName + "_"  + id;
        UPDATE_MAX_QUEUE_SIZE_LOCK = "updateMaxQueueSizeLock_" + hostName + "_"  + id;
        UPDATE_QUEUE_STATE_COUNT_LOCK = "updateQueueStateCount" + hostName + "_"  + id;

        if (registerGauges) {
            ensureNoGauge(meterRegistry, MetricMeter.ACTIVE_QUEUES.getId(), id);
            ensureNoGauge(meterRegistry, MetricMeter.MAX_QUEUE_SIZE.getId(), id);
            ensureNoGauge(meterRegistry, MetricMeter.QUEUE_STATE_READY_SIZE.getId(), id);
            ensureNoGauge(meterRegistry, MetricMeter.QUEUE_STATE_CONSUMING_SIZE.getId(), id);
            Gauge.builder(MetricMeter.ACTIVE_QUEUES.getId(), activeQueuesCount, AtomicLong::get)
                    .tag(MetricTags.IDENTIFIER.getId(), id).description(MetricMeter.ACTIVE_QUEUES.getDescription()).register(meterRegistry);
            Gauge.builder(MetricMeter.MAX_QUEUE_SIZE.getId(), maxQueueSize, AtomicLong::get)
                    .tag(MetricTags.IDENTIFIER.getId(), id).description(MetricMeter.MAX_QUEUE_SIZE.getDescription()).register(meterRegistry);
            Gauge.builder(MetricMeter.QUEUE_STATE_READY_SIZE.getId(), queueStateReadyCount, AtomicLong::get)
                    .tag(MetricTags.IDENTIFIER.getId(), id).description(MetricMeter.QUEUE_STATE_READY_SIZE.getDescription()).register(meterRegistry);
            Gauge.builder(MetricMeter.QUEUE_STATE_CONSUMING_SIZE.getId(), queueStateConsumingCount, AtomicLong::get)
                    .tag(MetricTags.IDENTIFIER.getId(), id).description(MetricMeter.QUEUE_STATE_CONSUMING_SIZE.getDescription()).register(meterRegistry);
        }

    }

    private static void ensureNoGauge(MeterRegistry registry, String name, String id) {
        if (registry.find(name).tag(MetricTags.IDENTIFIER.getId(), id).gauge() != null) {
            throw new IllegalStateException("Metrics gauge already registered: " + name + " (" + id + ")");
        }
    }

    public Future<Void> updateActiveQueuesCount() {
        return updateActiveQueuesCount(body -> activeQueuesCount.set(body.getLong(VALUE)));
    }

    Future<Void> updateActiveQueuesCount(Consumer<JsonObject> applyResult) {
        final Promise<Void> promise = Promise.promise();
        acquireLock(UPDATE_ACTIVE_QUEUES_LOCK, createToken(UPDATE_ACTIVE_QUEUES_LOCK)).onComplete(lockEvent -> {
            if (lockEvent.failed()) {
                promise.fail(new NoStacktraceException(__WHERE__(), lockEvent.cause()));
                return;
            }
            if(lockEvent.result()) {
                log.info("About to update queues count with lock {}", UPDATE_ACTIVE_QUEUES_LOCK);
                vertx.eventBus().request(keyspaceHelper.getAddress(), buildGetQueuesCountOperation(), (Handler<AsyncResult<Message<JsonObject>>>) reply -> {
                    if (reply.failed()) {
                        log.warn("TODO error handling", reply.cause());
                    } else if (reply.succeeded() && OK.equals(reply.result().body().getString(STATUS))) {
                        applyResult.accept(reply.result().body());
                    } else {
                        log.warn("Error gathering count of active queues. Cause: {}", reply.result().body().getString(MESSAGE));
                    }
                    promise.complete();
                });
            } else {
                promise.complete();
            }
        });
        return promise.future();
    }

    public Future<Void> updateMaxQueueSize() {
        return updateMaxQueueSize(body -> maxQueueSize.set(extractMaxQueueSize(body)));
    }

    Future<Void> updateMaxQueueSize(Consumer<JsonObject> applyResult) {
        final Promise<Void> promise = Promise.promise();
        acquireLock(UPDATE_MAX_QUEUE_SIZE_LOCK, createToken(UPDATE_MAX_QUEUE_SIZE_LOCK)).onComplete(lockEvent -> {
            if (lockEvent.failed()) {
                promise.fail(new NoStacktraceException(__WHERE__(), lockEvent.cause()));
                return;
            }
            if(lockEvent.result()) {
                log.info("About to update max queue size with lock {}", UPDATE_MAX_QUEUE_SIZE_LOCK);
                vertx.eventBus().request(keyspaceHelper.getAddress(), buildMonitorOperation(true, 1), (Handler<AsyncResult<Message<JsonObject>>>) reply -> {
                    if (reply.failed()) {
                        log.warn("TODO error handling", reply.cause());
                    } else if (reply.succeeded() && OK.equals(reply.result().body().getString(STATUS))) {
                        applyResult.accept(reply.result().body());
                    } else {
                        log.warn("Error gathering max queue size. Cause: {}", reply.result().body().getString(MESSAGE));
                    }
                    promise.complete();
                });
            } else {
                promise.complete();
            }
        });
        return promise.future();
    }

    public Future<Void> updateMyQueuesStateCount() {
        return updateMyQueuesStateCount(this::applyQueueStateCount);
    }

    Future<Void> updateMyQueuesStateCount(Consumer<JsonObject> applyResult) {
        final Promise<Void> promise = Promise.promise();
        acquireLock(UPDATE_QUEUE_STATE_COUNT_LOCK, createToken(UPDATE_QUEUE_STATE_COUNT_LOCK)).onComplete(lockEvent -> {
            if (lockEvent.failed()) {
                promise.fail(new NoStacktraceException(__WHERE__(), lockEvent.cause()));
                return;
            }
            if(lockEvent.result()) {
                log.info("About to queue state count with lock {}", UPDATE_QUEUE_STATE_COUNT_LOCK);
                vertx.eventBus().request(keyspaceHelper.getMetricsCollectorAddress(), null, (Handler<AsyncResult<Message<JsonObject>>>) reply -> {
                    if (reply.failed()) {
                        log.warn("TODO error handling", reply.cause());
                    } else {
                        applyResult.accept(reply.result().body());
                    }
                    promise.complete();
                });
            } else {
                promise.complete();
            }
        });
        return promise.future();
    }

    Future<Boolean> acquireQueueStateCountLock() {
        return acquireLock(UPDATE_QUEUE_STATE_COUNT_LOCK, createToken(UPDATE_QUEUE_STATE_COUNT_LOCK));
    }

    Future<Void> requestMyQueuesStateCount(Consumer<JsonObject> applyResult) {
        Promise<Void> promise = Promise.promise();
        vertx.eventBus().request(keyspaceHelper.getMetricsCollectorAddress(), null, reply -> {
            if (reply.failed()) {
                log.warn("Failed to gather queue state count from {}", keyspaceHelper.getMetricsCollectorAddress(), reply.cause());
            } else {
                applyResult.accept((JsonObject) reply.result().body());
            }
            promise.complete();
        });
        return promise.future();
    }

    void applyQueueStateCount(JsonObject jsonObject) {
        Long readyCount = jsonObject.getLong(QueueState.READY.name());
        Long consumingCount = jsonObject.getLong(QueueState.CONSUMING.name());
        queueStateReadyCount.set(readyCount == null ? 0 : readyCount);
        queueStateConsumingCount.set(consumingCount == null ? 0 : consumingCount);
    }

    long readyCount() { return queueStateReadyCount.get(); }
    long consumingCount() { return queueStateConsumingCount.get(); }

    long extractMaxQueueSize(JsonObject result){
        JsonObject valueObj = result.getJsonObject(VALUE);
        if (valueObj == null) {
            log.warn("No value found in monitor result. Set max queue size to 0");
            return 0;
        }
        JsonArray queuesJsonArr = valueObj.getJsonArray(QUEUES);
        if (queuesJsonArr == null || queuesJsonArr.isEmpty()) {
            log.debug("No queues found. Set max queue size to 0");
            return 0;
        }

        JsonObject item0 = queuesJsonArr.getJsonObject(0);
        if(item0 != null) {
            Long queueSize = item0.getLong(MONITOR_QUEUE_SIZE);
            if(queueSize != null) {
                return queueSize;
            } else {
                log.warn("No queue size found in queue entry. Set max queue size to 0");
                return 0;
            }
        }
        return maxQueueSize.get();
    }

    private Future<Boolean> acquireLock(String lock, String token) {
        final Promise<Boolean> promise = Promise.promise();
        LockUtil.acquireLock(this.lock, lock, token, LockUtil.calcLockExpiry(metricCollectIntervalMs), log).onComplete(lockEvent -> {
            if (lockEvent.succeeded()) {
                if (lockEvent.result()) {
                    promise.complete(Boolean.TRUE);
                } else {
                    promise.complete(Boolean.FALSE);
                }
            } else {
                log.error("Could not acquire lock '{}'. Message: {}", lock, lockEvent.cause().getMessage());
                promise.complete(Boolean.FALSE);
            }
        });
        return promise.future();
    }

    private String createToken(String appendix) {
        return keyspaceHelper.getVerticleUid() + "_" + System.currentTimeMillis() + "_" + appendix;
    }

}
