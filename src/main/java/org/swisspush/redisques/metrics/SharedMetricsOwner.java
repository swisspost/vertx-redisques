package org.swisspush.redisques.metrics;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.swisspush.redisques.lock.Lock;
import org.swisspush.redisques.queue.KeyspaceHelper;
import org.swisspush.redisques.util.MetricMeter;
import org.swisspush.redisques.util.MetricTags;

import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * Shares the process-wide queue gauges for participants using the same registry and identifier.
 * Participants must target the same logical Redisques source; the Redis backend itself cannot be verified here.
 */
public final class SharedMetricsOwner {
    private static final Logger log = LoggerFactory.getLogger(SharedMetricsOwner.class);
    private static final Map<MeterRegistry, Map<String, SharedMetricsOwner>> OWNERS = new IdentityHashMap<>();

    private final MeterRegistry registry;
    private final String identifier;
    private final String address;
    private final String queuesKey;
    private final String queuesPrefix;
    private final AtomicLong activeQueues = new AtomicLong();
    private final AtomicLong maxQueueSize = new AtomicLong();
    private final AtomicLong readyQueues = new AtomicLong();
    private final AtomicLong consumingQueues = new AtomicLong();
    private final AtomicInteger consumers = new AtomicInteger();
    private final AtomicInteger pendingRebalanceClaims = new AtomicInteger();
    private final List<Meter> ownedMeters = new ArrayList<>();
    private final Set<Participant> participants = new LinkedHashSet<>();
    private long intervalMs;
    private Participant schedulerOwner;
    private long timerId = -1;
    private long generation;
    private boolean roundInFlight;
    private long roundGeneration = -1;
    private Participant roundLeader;

    private SharedMetricsOwner(MeterRegistry registry, String identifier, KeyspaceHelper keyspaceHelper, boolean scheduled) {
        this.registry = registry;
        this.identifier = identifier;
        this.address = keyspaceHelper.getAddress();
        this.queuesKey = keyspaceHelper.getQueuesKey();
        this.queuesPrefix = keyspaceHelper.getQueuesPrefix();
        ensureNoGauge(MetricMeter.QUEUE_CONSUMER_COUNT);
        ensureNoGauge(MetricMeter.REBALANCE_CLAIMS_PENDING);
        if (scheduled) {
            ensureNoGauge(MetricMeter.ACTIVE_QUEUES);
            ensureNoGauge(MetricMeter.MAX_QUEUE_SIZE);
            ensureNoGauge(MetricMeter.QUEUE_STATE_READY_SIZE);
            ensureNoGauge(MetricMeter.QUEUE_STATE_CONSUMING_SIZE);
        }
        try {
            if (scheduled) {
                register(MetricMeter.ACTIVE_QUEUES, activeQueues, AtomicLong::get);
                register(MetricMeter.MAX_QUEUE_SIZE, maxQueueSize, AtomicLong::get);
                register(MetricMeter.QUEUE_STATE_READY_SIZE, readyQueues, AtomicLong::get);
                register(MetricMeter.QUEUE_STATE_CONSUMING_SIZE, consumingQueues, AtomicLong::get);
            }
            register(MetricMeter.QUEUE_CONSUMER_COUNT, consumers, AtomicInteger::get);
            register(MetricMeter.REBALANCE_CLAIMS_PENDING, pendingRebalanceClaims, AtomicInteger::get);
        } catch (RuntimeException | Error failure) {
            removeOwnedMeters();
            throw failure;
        }
    }

    private void ensureNoGauge(MetricMeter metric) {
        if (registry.find(metric.getId()).tag(MetricTags.IDENTIFIER.getId(), identifier).gauge() != null) {
            throw new IllegalStateException("Metrics gauge already registered: " + metric.getId() + " (" + identifier + ")");
        }
    }

    private void removeOwnedMeters() {
        ownedMeters.forEach(registry::remove);
        ownedMeters.clear();
    }

    private Throwable removeOwnedMetersBestEffort() {
        Throwable failure = null;
        for (Meter meter : new ArrayList<>(ownedMeters)) {
            try {
                registry.remove(meter);
            } catch (RuntimeException | Error removalFailure) {
                failure = combineCleanupFailures(failure, removalFailure);
            }
        }
        ownedMeters.clear();
        return failure;
    }

    private Throwable combineCleanupFailures(Throwable failure, Throwable additionalFailure) {
        if (additionalFailure == null) return failure;
        if (failure == null) return additionalFailure;
        if (failure != additionalFailure) failure.addSuppressed(additionalFailure);
        return failure;
    }

    private <T> void register(MetricMeter metric, T value, java.util.function.ToDoubleFunction<T> reader) {
        Gauge gauge = Gauge.builder(metric.getId(), value, reader)
                .description(metric.getDescription())
                .tag(MetricTags.IDENTIFIER.getId(), identifier).register(registry);
        ownedMeters.add(gauge);
    }

    public static Participant join(Vertx vertx, KeyspaceHelper helper, String identifier, MeterRegistry registry,
                                   Lock lock, long intervalSec) {
        String normalized = identifier == null || identifier.isEmpty() ? "default" : identifier;
        SharedMetricsOwner owner;
        Participant participant;
        boolean newOwner;
        long scheduleGeneration = -1;
        synchronized (OWNERS) {
            Map<String, SharedMetricsOwner> byIdentifier = OWNERS.get(registry);
            owner = byIdentifier == null ? null : byIdentifier.get(normalized);
            newOwner = owner == null;
            if (owner == null) {
                owner = new SharedMetricsOwner(registry, normalized, helper, intervalSec > 0);
            }
            synchronized (owner) {
                try {
                    owner.checkCompatible(helper, intervalSec);
                    if (owner.intervalMs == 0 && intervalSec > 0 && !owner.participants.isEmpty()) {
                        throw new IllegalStateException("Metrics identifier '" + normalized + "' has incompatible refresh periods");
                    }
                    participant = owner.new Participant(vertx, helper, lock, intervalSec);
                } catch (RuntimeException | Error failure) {
                    if (newOwner) owner.removeOwnedMeters();
                    throw failure;
                }
                owner.participants.add(participant);
                if (intervalSec > 0) {
                    if (owner.intervalMs == 0) owner.intervalMs = intervalSec * 1000;
                    if (owner.schedulerOwner == null) scheduleGeneration = owner.elect(participant);
                }
            }
            if (newOwner) {
                if (byIdentifier == null) {
                    byIdentifier = new LinkedHashMap<>();
                    OWNERS.put(registry, byIdentifier);
                }
                byIdentifier.put(normalized, owner);
            }
        }
        if (scheduleGeneration >= 0) {
            try {
                owner.startTimer(participant, scheduleGeneration);
            } catch (RuntimeException | Error failure) {
                participant.close();
                throw failure;
            }
        }
        return participant;
    }

    private void checkCompatible(KeyspaceHelper helper, long intervalSec) {
        if (!Objects.equals(address, helper.getAddress()) || !Objects.equals(queuesKey, helper.getQueuesKey())
                || !Objects.equals(queuesPrefix, helper.getQueuesPrefix())) {
            throw new IllegalStateException("Metrics identifier '" + identifier + "' is already used for a different Redisques source");
        }
        if (intervalMs > 0 && intervalMs != intervalSec * 1000) {
            throw new IllegalStateException("Metrics identifier '" + identifier + "' has incompatible refresh periods");
        }
    }

    private synchronized long elect(Participant participant) {
        schedulerOwner = participant;
        timerId = -1;
        return ++generation;
    }

    private void startTimer(Participant participant, long scheduleGeneration) {
        participant.context.runOnContext(ignored -> {
            Throwable startFailure = null;
            synchronized (this) {
                if (schedulerOwner != participant || generation != scheduleGeneration || !participants.contains(participant)) return;
                try {
                    timerId = participant.vertx.setPeriodic(intervalMs, id -> tick(participant, scheduleGeneration));
                } catch (RuntimeException | Error failure) {
                    startFailure = failure;
                }
            }
            if (startFailure != null) {
                log.warn("Failed to start shared metrics timer", startFailure);
                participant.close();
            }
        });
    }

    private void tick(Participant leader, long tickGeneration) {
        synchronized (this) {
            if (!valid(leader, tickGeneration)
                    || (roundInFlight && roundGeneration == tickGeneration)) return;
            roundInFlight = true;
            roundGeneration = tickGeneration;
            roundLeader = leader;
            // Reserve the whole batch before a synchronous callback can initiate stop.
            leader.inFlight += 3;
        }
        Future<Void> activeUpdate = invokeReserved(leader, () -> leader.collector.updateActiveQueuesCount(body -> {
            synchronized (this) {
                if (valid(leader, tickGeneration)) activeQueues.set(body.getLong(org.swisspush.redisques.util.RedisquesAPI.VALUE));
            }
        }));
        Future<Void> maxUpdate = invokeReserved(leader, () -> leader.collector.updateMaxQueueSize(body -> {
            synchronized (this) {
                if (valid(leader, tickGeneration)) maxQueueSize.set(leader.collector.extractMaxQueueSize(body));
            }
        }));
        Future<Void> stateUpdate = collectState(leader, tickGeneration);
        Future.join(activeUpdate, maxUpdate, stateUpdate).onComplete(roundResult -> {
            if (roundResult.failed()) {
                log.warn("Shared metrics collection round failed", roundResult.cause());
            }
            synchronized (this) {
                if (roundInFlight && roundGeneration == tickGeneration && roundLeader == leader
                        && valid(leader, tickGeneration)) {
                    roundInFlight = false;
                    roundLeader = null;
                }
            }
        });
    }

    private Future<Void> collectState(Participant leader, long tickGeneration) {
        return invokeReserved(leader, leader.collector::acquireQueueStateCountLock)
                .compose(lockResult -> {
                    if (!lockResult) return Future.succeededFuture();
                    List<Participant> snapshot;
                    synchronized (this) {
                        if (!valid(leader, tickGeneration)) return Future.succeededFuture();
                        snapshot = new ArrayList<>(participants);
                    }
                    Promise<Void> collected = Promise.promise();
                    collectState(snapshot, 0, leader, tickGeneration, collected);
                    return collected.future();
                })
                .recover(failure -> {
                    log.warn("Failed to acquire or collect queue state metrics", failure);
                    return Future.succeededFuture();
                });
    }

    private void collectState(List<Participant> snapshot, int index, Participant leader, long tickGeneration,
                              Promise<Void> promise) {
        int next = index;
        while (next < snapshot.size()) {
            Participant participant = snapshot.get(next++);
            if (!reserveStateRequest(leader, tickGeneration, participant)) continue;
            int nextIndex = next;
            invokeReserved(participant, () -> participant.collector.requestMyQueuesStateCount(body -> {
                synchronized (this) {
                    if (valid(leader, tickGeneration) && participants.contains(participant)) {
                        participant.collector.applyQueueStateCount(body);
                    }
                }
            })).onComplete(requestResult -> {
                if (requestResult.failed()) {
                    log.warn("Failed to collect queue state metrics for a participant", requestResult.cause());
                }
                collectState(snapshot, nextIndex, leader, tickGeneration, promise);
            });
            return;
        }
        synchronized (this) {
            if (valid(leader, tickGeneration)) {
                long ready = 0, consuming = 0;
                for (Participant participant : snapshot) {
                    if (participants.contains(participant)) {
                        ready += participant.collector.readyCount();
                        consuming += participant.collector.consumingCount();
                    }
                }
                readyQueues.set(ready);
                consumingQueues.set(consuming);
            }
        }
        promise.tryComplete();
    }

    private boolean reserveStateRequest(Participant leader, long tickGeneration, Participant participant) {
        synchronized (this) {
            if (!valid(leader, tickGeneration) || participant.closed || !participants.contains(participant)) {
                return false;
            }
            participant.inFlight++;
            return true;
        }
    }

    private <T> Future<T> invokeReserved(Participant participant, Supplier<Future<T>> operation) {
        Future<T> operationFuture;
        try {
            operationFuture = operation.get();
        } catch (RuntimeException | Error failure) {
            participant.operationFinished();
            return Future.failedFuture(failure);
        }
        Promise<T> result = Promise.promise();
        operationFuture.onComplete(operationResult -> {
            participant.operationFinished();
            if (operationResult.succeeded()) result.tryComplete(operationResult.result());
            else result.tryFail(operationResult.cause());
        });
        return result.future();
    }

    private void operationFinished(Participant participant) {
        boolean completeStop;
        synchronized (this) {
            participant.inFlight--;
            completeStop = participant.cleanupComplete && participant.cleanupFailure == null && participant.inFlight == 0;
        }
        if (completeStop) participant.stopPromise.tryComplete();
    }

    private boolean valid(Participant owner, long expectedGeneration) {
        return generation == expectedGeneration && schedulerOwner == owner && participants.contains(owner);
    }

    private Future<Void> leave(Participant participant) {
        try {
            return leaveParticipant(participant);
        } catch (RuntimeException | Error failure) {
            participant.stopPromise.tryFail(failure);
            return participant.stopFuture;
        }
    }

    private Future<Void> leaveParticipant(Participant participant) {
        Participant replacement = null;
        long replacementGeneration = -1;
        Throwable cleanupFailure = null;
        synchronized (OWNERS) {
            synchronized (this) {
                if (!participants.remove(participant)) return participant.stopFuture;
                participant.closed = true;
                consumers.addAndGet(-participant.consumerCount.get());
                participant.consumerCount.set(0);
                pendingRebalanceClaims.addAndGet(-participant.pendingClaims.get());
                participant.pendingClaims.set(0);
                long ready = 0, consuming = 0;
                for (Participant remaining : participants) {
                    if (remaining.collector != null) {
                        ready += remaining.collector.readyCount();
                        consuming += remaining.collector.consumingCount();
                    }
                }
                readyQueues.set(ready);
                consumingQueues.set(consuming);
                if (schedulerOwner == participant) {
                    ++generation;
                    if (timerId >= 0) {
                        try {
                            participant.vertx.cancelTimer(timerId);
                        } catch (RuntimeException | Error cancellationFailure) {
                            cleanupFailure = combineCleanupFailures(cleanupFailure, cancellationFailure);
                        }
                    }
                    timerId = -1;
                    schedulerOwner = null;
                    if (!participants.isEmpty()) {
                        replacement = participants.iterator().next();
                        replacementGeneration = elect(replacement);
                    }
                }
                if (participants.isEmpty()) {
                    ++generation;
                    if (timerId >= 0) {
                        try {
                            participant.vertx.cancelTimer(timerId);
                        } catch (RuntimeException | Error cancellationFailure) {
                            cleanupFailure = combineCleanupFailures(cleanupFailure, cancellationFailure);
                        }
                    }
                    timerId = -1;
                    schedulerOwner = null;
                    cleanupFailure = combineCleanupFailures(cleanupFailure, removeOwnedMetersBestEffort());
                    Map<String, SharedMetricsOwner> byIdentifier = OWNERS.get(registry);
                    if (byIdentifier != null && byIdentifier.get(identifier) == this) {
                        byIdentifier.remove(identifier);
                        if (byIdentifier.isEmpty()) OWNERS.remove(registry);
                    }
                }
            }
        }
        if (replacement != null) {
            try {
                startTimer(replacement, replacementGeneration);
            } catch (RuntimeException | Error failure) {
                log.warn("Failed to start replacement shared metrics timer", failure);
                replacement.close();
            }
        }
        boolean completeStop;
        synchronized (this) {
            participant.cleanupComplete = true;
            participant.cleanupFailure = cleanupFailure;
            completeStop = participant.inFlight == 0;
        }
        if (cleanupFailure != null) participant.stopPromise.tryFail(cleanupFailure);
        else if (completeStop) participant.stopPromise.tryComplete();
        return participant.stopFuture;
    }

    public final class Participant implements AutoCloseable {
        private final Vertx vertx;
        private final Context context;
        private final MetricsCollector collector;
        private final AtomicInteger consumerCount = new AtomicInteger();
        private final AtomicInteger pendingClaims = new AtomicInteger();
        private final Promise<Void> stopPromise = Promise.promise();
        private final Future<Void> stopFuture = stopPromise.future();
        private boolean closed;
        private boolean cleanupComplete;
        private Throwable cleanupFailure;
        private int inFlight;

        private Participant(Vertx vertx, KeyspaceHelper helper, Lock lock, long intervalSec) {
            this.vertx = vertx;
            Context current = Vertx.currentContext();
            this.context = current == null ? vertx.getOrCreateContext() : current;
            this.collector = intervalSec > 0
                    ? new MetricsCollector(vertx, helper, identifier, registry, lock, intervalSec,
                            activeQueues, maxQueueSize, false)
                    : null;
        }

        public void setConsumerCount(int count) {
            synchronized (SharedMetricsOwner.this) {
                if (closed) return;
                consumers.addAndGet(count - consumerCount.getAndSet(count));
            }
        }

        public void setPendingRebalanceClaims(int count) {
            synchronized (SharedMetricsOwner.this) {
                if (closed) return;
                pendingRebalanceClaims.addAndGet(count - pendingClaims.getAndSet(count));
            }
        }

        /** Leaves immediately, then waits for this participant's admitted operations, not its peers' work. */
        public Future<Void> stop() {
            return leave(this);
        }

        @Override public void close() {
            stop();
        }

        private void operationFinished() {
            SharedMetricsOwner.this.operationFinished(this);
        }
    }
}
