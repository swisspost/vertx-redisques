package org.swisspush.redisques.queue;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.LongTaskTimer;
import io.micrometer.core.instrument.MeterRegistry;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.micrometer.backends.BackendRegistries;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.swisspush.redisques.exception.RedisQuesExceptionFactory;
import org.swisspush.redisques.lock.Lock;
import org.swisspush.redisques.lock.impl.RedisBasedLock;
import org.swisspush.redisques.metrics.LongTaskTimerSamplePair;
import org.swisspush.redisques.metrics.RebalanceMetrics;
import org.swisspush.redisques.metrics.SharedMetricsOwner;
import org.swisspush.redisques.util.MetricMeter;
import org.swisspush.redisques.util.MetricTags;
import org.swisspush.redisques.util.RedisquesConfigurationProvider;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class QueueMetrics {
    private static final Logger log = LoggerFactory.getLogger(QueueMetrics.class);
    private final RedisquesConfigurationProvider configurationProvider;
    private final Map<String, LongTaskTimerSamplePair> perQueueMetrics = new ConcurrentHashMap<>();
    private final Vertx vertx;
    private final KeyspaceHelper keyspaceHelper;
    private volatile MeterRegistry meterRegistry;
    private Counter dequeueCounter;
    private volatile RebalanceMetrics rebalanceMetrics = new RebalanceMetrics(null, null);
    private final Lock lock;
    private SharedMetricsOwner.Participant metricsParticipant;
    private boolean metricsInitialized;

    void rebalanceClaimRecoveryResult(String result) {
        rebalanceMetrics.claimRecoveryResult(result);
    }

    void rebalanceQueueReleased() {
        rebalanceMetrics.queueReleased();
    }

    void rebalanceQueueActivated() {
        rebalanceMetrics.queueActivated();
    }

    void rebalanceQueueAbandoned() {
        rebalanceMetrics.queueAbandoned();
    }

    /** Updates the gauge of claims this node holds that are neither activated nor rolled back yet. */
    void setPendingRebalanceClaims(int num) {
        if (metricsParticipant == null) {
            return;
        }
        metricsParticipant.setPendingRebalanceClaims(num);
    }

    void dequeueCounterIncrement() {
        if (dequeueCounter == null) {
            return;
        }
        dequeueCounter.increment();
    }

    void setConsumerCounter(int num) {
        if (metricsParticipant == null) {
            return;
        }
        metricsParticipant.setConsumerCount(num);
    }

    public QueueMetrics(Vertx vertx, KeyspaceHelper keyspaceHelper, RedisService redisService, MeterRegistry meterRegistry, RedisquesConfigurationProvider configurationProvider,
                        RedisQuesExceptionFactory exceptionFactory) {
        this(vertx, keyspaceHelper, redisService, meterRegistry, configurationProvider,
                new RedisBasedLock(redisService, exceptionFactory));
    }

    QueueMetrics(Vertx vertx, KeyspaceHelper keyspaceHelper, RedisService redisService, MeterRegistry meterRegistry,
                 RedisquesConfigurationProvider configurationProvider, Lock lock) {
        this.meterRegistry = meterRegistry;
        this.vertx = vertx;
        this.configurationProvider = configurationProvider;
        this.keyspaceHelper = keyspaceHelper;
        this.lock = lock;
    }

    private void createMetricForQueueIfNeeded(String queueName) {
        var cfg = configurationProvider.configuration();
        if (!(cfg.getMicrometerMetricsEnabled() && cfg.getMicrometerPerQueueMetricEnabled())) {
            return;
        }
        LongTaskTimer task = LongTaskTimer.builder(MetricMeter.QUEUE_CONSUMER_LIFE_CYCLE.getId())
                .description(MetricMeter.QUEUE_CONSUMER_LIFE_CYCLE.getDescription())
                .tag(MetricTags.IDENTIFIER.getId(), cfg.getMicrometerMetricsIdentifier())
                .tag(MetricTags.CONSUMER_UID.getId(), keyspaceHelper.getVerticleUid())
                .tag(MetricTags.QUEUE_NAME.getId(), queueName)
                .register(meterRegistry);
        LongTaskTimer.Sample sample = task.start();
        LongTaskTimerSamplePair pair = new LongTaskTimerSamplePair(task, sample);
        perQueueMetrics.put(queueName, pair);
    }

    /**
     * create a timer metric for a queue's consumer, and start a Sample (Consumer Created)
     *
     * @param queueName
     */
    void perQueueMetricsReg(String queueName) {
        var cfg = configurationProvider.configuration();
        if (!(cfg.getMicrometerMetricsEnabled() && cfg.getMicrometerPerQueueMetricEnabled())) {
            return;
        }
        createMetricForQueueIfNeeded(queueName);
    }

    /**
     * create a new Sample for timer metric of queue consumer, and stop previous one (Consumer Refresh)
     *
     * @param queueName
     */
    void perQueueMetricsRefresh(String queueName) {
        var cfg = configurationProvider.configuration();
        if (!(cfg.getMicrometerMetricsEnabled() && cfg.getMicrometerPerQueueMetricEnabled())) {
            return;
        }
        createMetricForQueueIfNeeded(queueName);
        perQueueMetrics.computeIfPresent(queueName, (key, longTaskTimerSamplePair) -> {
            // A refresh cycle, create a new sample
            longTaskTimerSamplePair.getSample().stop();
            longTaskTimerSamplePair.setSample(longTaskTimerSamplePair.getLongTaskTimer().start());
            return longTaskTimerSamplePair;
        });
    }

    /**
     * stop previous Sample of queue consumer, and remove this timer metric. (Consumer EOL)
     *
     * @param queueName
     */
    void perQueueMetricsRemove(String queueName) {
        var cfg = configurationProvider.configuration();
        if (!(cfg.getMicrometerMetricsEnabled() && cfg.getMicrometerPerQueueMetricEnabled())) {
            return;
        }
        perQueueMetrics.computeIfPresent(queueName, (key, longTaskTimerSamplePair) -> {
            // Queue have been Deregistered, remove this LongTaskTimer
            longTaskTimerSamplePair.getSample().stop();
            return null;
        });
        perQueueMetrics.remove(queueName);
    }

    public MeterRegistry getMeterRegistry() {
        return meterRegistry;
    }

    public void initMicrometerMetrics() {
        if (metricsInitialized) return;
        var cfg = configurationProvider.configuration();
        if(cfg.getMicrometerMetricsEnabled()) {
            if (meterRegistry == null) {
                meterRegistry = BackendRegistries.getDefaultNow();
            }

            String metricsIdentifier = cfg.getMicrometerMetricsIdentifier();
            if (metricsIdentifier == null || metricsIdentifier.isEmpty()) metricsIdentifier = "default";
            int metricRefreshPeriod = cfg.getMetricRefreshPeriod();
            rebalanceMetrics = new RebalanceMetrics(meterRegistry, metricsIdentifier);
            dequeueCounter = Counter.builder(MetricMeter.DEQUEUE.getId())
                    .description(MetricMeter.DEQUEUE.getDescription()).tag(MetricTags.IDENTIFIER.getId(), metricsIdentifier).register(meterRegistry);
            metricsParticipant = SharedMetricsOwner.join(vertx, keyspaceHelper, metricsIdentifier, meterRegistry, lock, metricRefreshPeriod);
        }
        metricsInitialized = true;
    }

    public Future<Void> stop() {
        if (metricsParticipant != null) {
            return metricsParticipant.stop();
        }
        return Future.succeededFuture();
    }
}
