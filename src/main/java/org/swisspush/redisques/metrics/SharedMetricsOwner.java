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

/**
 * Shares the five process-wide queue gauges for participants using the same registry and identifier.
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
        }
        Future<Void> activeUpdate = leader.collector.updateActiveQueuesCount(body -> {
            synchronized (this) {
                if (valid(leader, tickGeneration)) activeQueues.set(body.getLong(org.swisspush.redisques.util.RedisquesAPI.VALUE));
            }
        });
        Future<Void> maxUpdate = leader.collector.updateMaxQueueSize(body -> {
            synchronized (this) {
                if (valid(leader, tickGeneration)) maxQueueSize.set(leader.collector.extractMaxQueueSize(body));
            }
        });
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
        Promise<Void> promise = Promise.promise();
        leader.collector.acquireQueueStateCountLock().onComplete(lockResult -> {
            if (lockResult.failed()) {
                log.warn("Failed to acquire queue state metrics lock", lockResult.cause());
                promise.complete();
                return;
            }
            if (!lockResult.result() || !valid(leader, tickGeneration)) {
                promise.complete();
                return;
            }
            List<Participant> snapshot;
            synchronized (this) {
                if (!valid(leader, tickGeneration)) {
                    promise.complete();
                    return;
                }
                snapshot = new ArrayList<>(participants);
            }
            collectState(snapshot, 0, leader, tickGeneration, promise);
        });
        return promise.future();
    }

    private void collectState(List<Participant> snapshot, int index, Participant leader, long tickGeneration,
                              Promise<Void> promise) {
        if (!valid(leader, tickGeneration)) {
            promise.complete();
            return;
        }
        if (index == snapshot.size()) {
            synchronized (this) {
                if (!valid(leader, tickGeneration)) {
                    promise.complete();
                    return;
                }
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
            promise.complete();
            return;
        }
        Participant participant = snapshot.get(index);
        if (!valid(leader, tickGeneration)) {
            promise.complete();
            return;
        }
        participant.collector.requestMyQueuesStateCount(body -> {
            synchronized (this) {
                if (valid(leader, tickGeneration) && participants.contains(participant)) {
                    participant.collector.applyQueueStateCount(body);
                }
            }
        })
                .onComplete(result -> collectState(snapshot, index + 1, leader, tickGeneration, promise));
    }

    private synchronized boolean valid(Participant owner, long expectedGeneration) {
        return generation == expectedGeneration && schedulerOwner == owner && participants.contains(owner);
    }

    private void leave(Participant participant) {
        Participant replacement = null;
        long replacementGeneration = -1;
        synchronized (OWNERS) {
            synchronized (this) {
                if (!participants.remove(participant)) return;
                participant.closed = true;
                consumers.addAndGet(-participant.consumerCount.get());
                participant.consumerCount.set(0);
                long ready = 0, consuming = 0;
                for (Participant remaining : participants) {
                    ready += remaining.collector.readyCount();
                    consuming += remaining.collector.consumingCount();
                }
                readyQueues.set(ready);
                consumingQueues.set(consuming);
                if (schedulerOwner == participant) {
                    ++generation;
                    if (timerId >= 0) participant.vertx.cancelTimer(timerId);
                    timerId = -1;
                    schedulerOwner = null;
                    if (!participants.isEmpty()) {
                        replacement = participants.iterator().next();
                        replacementGeneration = elect(replacement);
                    }
                }
                if (participants.isEmpty()) {
                    ++generation;
                    if (timerId >= 0) participant.vertx.cancelTimer(timerId);
                    timerId = -1;
                    schedulerOwner = null;
                    ownedMeters.forEach(registry::remove);
                    Map<String, SharedMetricsOwner> byIdentifier = OWNERS.get(registry);
                    if (byIdentifier != null && byIdentifier.get(identifier) == this) {
                        byIdentifier.remove(identifier);
                        if (byIdentifier.isEmpty()) OWNERS.remove(registry);
                    }
                }
            }
        }
        if (replacement != null) startTimer(replacement, replacementGeneration);
    }

    public final class Participant implements AutoCloseable {
        private final Vertx vertx;
        private final Context context;
        private final MetricsCollector collector;
        private final AtomicInteger consumerCount = new AtomicInteger();
        private boolean closed;

        private Participant(Vertx vertx, KeyspaceHelper helper, Lock lock, long intervalSec) {
            this.vertx = vertx;
            Context current = Vertx.currentContext();
            this.context = current == null ? vertx.getOrCreateContext() : current;
            this.collector = new MetricsCollector(vertx, helper, identifier, registry, lock, intervalSec,
                    activeQueues, maxQueueSize, false);
        }

        public void setConsumerCount(int count) {
            synchronized (SharedMetricsOwner.this) {
                if (closed) return;
                consumers.addAndGet(count - consumerCount.getAndSet(count));
            }
        }

        @Override public void close() {
            leave(this);
        }
    }
}
