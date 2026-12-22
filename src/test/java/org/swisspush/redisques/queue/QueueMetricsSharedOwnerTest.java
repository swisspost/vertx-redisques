package org.swisspush.redisques.queue;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.vertx.core.AbstractVerticle;
import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.Message;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import org.junit.Test;
import org.swisspush.redisques.QueueState;
import org.swisspush.redisques.lock.Lock;
import org.swisspush.redisques.metrics.MetricsCollector;
import org.swisspush.redisques.util.MetricMeter;
import org.swisspush.redisques.util.MetricTags;
import org.swisspush.redisques.util.RedisquesConfiguration;
import org.swisspush.redisques.util.RedisquesConfigurationProvider;

import static org.junit.Assert.*;
import static org.mockito.Mockito.*;
import static org.swisspush.redisques.util.RedisquesAPI.*;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class QueueMetricsSharedOwnerTest {

    @Test
    public void sharesSixGaugesAndSumsContributionsUntilLastClose() {
        Vertx vertx = Vertx.vertx();
        MeterRegistry registry = new SimpleMeterRegistry();
        QueueMetrics first = metrics(vertx, registry, null, "redisques", "redisques:queues:", 60);
        QueueMetrics second = metrics(vertx, registry, "", "redisques", "redisques:queues:", 60);
        try {
            first.initMicrometerMetrics();
            second.initMicrometerMetrics();

            assertEquals(6, registry.getMeters().stream().filter(m -> m instanceof Gauge).count());
            first.setConsumerCounter(3);
            second.setConsumerCounter(4);
            assertEquals(7.0, gauge(registry, MetricMeter.QUEUE_CONSUMER_COUNT).value(), 0.0);

            first.stop();
            assertEquals(4.0, gauge(registry, MetricMeter.QUEUE_CONSUMER_COUNT).value(), 0.0);
            assertEquals(6, registry.getMeters().stream().filter(m -> m instanceof Gauge).count());
            second.stop();
            assertTrue(registry.getMeters().stream().noneMatch(m -> m instanceof Gauge));

            QueueMetrics rejoined = metrics(vertx, registry, "default", "redisques", "redisques:queues:", 60);
            try {
                rejoined.initMicrometerMetrics();
                assertEquals(6, registry.getMeters().stream().filter(m -> m instanceof Gauge).count());
            } finally {
                rejoined.stop();
            }
        } finally {
            first.stop();
            second.stop();
            vertx.close().toCompletionStage().toCompletableFuture().join();
        }
    }

    @Test
    public void isolatesOwnersByRegistryIdentityAndIdentifierAndRejectsIncompatibleSource() {
        Vertx vertx = Vertx.vertx();
        MeterRegistry registry = new SimpleMeterRegistry();
        MeterRegistry otherRegistry = new SimpleMeterRegistry();
        QueueMetrics first = metrics(vertx, registry, "id", "redisques", "redisques:queues:", 60);
        QueueMetrics second = metrics(vertx, registry, "other", "redisques", "redisques:queues:", 60);
        QueueMetrics third = metrics(vertx, otherRegistry, "id", "redisques", "redisques:queues:", 60);
        QueueMetrics incompatible = metrics(vertx, registry, "id", "other-address", "redisques:queues:", 60);
        QueueMetrics incompatibleInterval = metrics(vertx, registry, "id", "redisques", "redisques:queues:", 30);
        try {
            first.initMicrometerMetrics();
            second.initMicrometerMetrics();
            third.initMicrometerMetrics();
            assertEquals(12, registry.getMeters().stream().filter(m -> m instanceof Gauge).count());
            assertEquals(6, otherRegistry.getMeters().stream().filter(m -> m instanceof Gauge).count());
            try {
                incompatible.initMicrometerMetrics();
                fail("expected incompatible shared metrics source to fail");
            } catch (IllegalStateException expected) {
                assertTrue(expected.getMessage().contains("different Redisques source"));
            }
            try {
                incompatibleInterval.initMicrometerMetrics();
                fail("expected incompatible refresh period to fail");
            } catch (IllegalStateException expected) {
                assertTrue(expected.getMessage().contains("incompatible refresh periods"));
            }
        } finally {
            first.stop();
            second.stop();
            third.stop();
            incompatible.stop();
            incompatibleInterval.stop();
            vertx.close().toCompletionStage().toCompletableFuture().join();
        }
    }

    @Test
    public void handsPeriodicOwnerToSurvivorAcrossVertxInstancesAfterUndeploy() throws Exception {
        MeterRegistry registry = new SimpleMeterRegistry();
        Vertx firstVertx = Vertx.vertx();
        Vertx secondVertx = Vertx.vertx();
        AtomicInteger globalRequests = new AtomicInteger();
        AtomicInteger stateRequests = new AtomicInteger();
        AtomicInteger stateLockAcquires = new AtomicInteger();
        AtomicReference<LockMode> firstLockMode = new AtomicReference<>(LockMode.ALLOW);
        AtomicBoolean holdFirstStateReply = new AtomicBoolean();
        AtomicBoolean failFirstStateReply = new AtomicBoolean();
        AtomicReference<Message<JsonObject>> pendingFirstStateReply = new AtomicReference<>();
        ScheduledParticipant first = new ScheduledParticipant(registry, "first", 1, 7, 9,
                globalRequests, stateRequests, stateLockAcquires, firstLockMode, holdFirstStateReply,
                failFirstStateReply, pendingFirstStateReply);
        ScheduledParticipant second = new ScheduledParticipant(registry, "second", 2, 70, 90,
                globalRequests, stateRequests, stateLockAcquires, new AtomicReference<>(LockMode.ALLOW),
                new AtomicBoolean(), new AtomicBoolean(), new AtomicReference<>());
        String firstId = null;
        String secondId = null;
        try {
            firstId = await(firstVertx.deployVerticle(first));
            secondId = await(secondVertx.deployVerticle(second));
            awaitCondition(() -> gauge(registry, MetricMeter.QUEUE_STATE_READY_SIZE, "lifecycle").value() == 3.0
                    && gauge(registry, MetricMeter.QUEUE_STATE_CONSUMING_SIZE, "lifecycle").value() == 5.0
                    && gauge(registry, MetricMeter.ACTIVE_QUEUES, "lifecycle").value() == 7.0
                    && gauge(registry, MetricMeter.MAX_QUEUE_SIZE, "lifecycle").value() == 9.0
                    && globalRequests.get() >= 2, 8);
            assertTrue(stateRequests.get() >= 2);
            assertTrue(stateLockAcquires.get() > 0);
            assertTrue("one state lock should cover both participant requests",
                    stateRequests.get() / stateLockAcquires.get() >= 2);

            first.readyValue.set(80);
            firstLockMode.set(LockMode.DENY);
            verifyStateLockDenial(stateRequests, stateLockAcquires, registry, "lifecycle");
            first.readyValue.set(100);
            firstLockMode.set(LockMode.FAIL);
            verifyStateLockDenial(stateRequests, stateLockAcquires, registry, "lifecycle");

            first.readyValue.set(80);
            firstLockMode.set(LockMode.ALLOW);
            first.failStateReply.set(true);
            int failedReplyBaseline = stateRequests.get();
            awaitCondition(() -> stateRequests.get() > failedReplyBaseline
                    && gauge(registry, MetricMeter.QUEUE_STATE_READY_SIZE, "lifecycle").value() == 3.0
                    && gauge(registry, MetricMeter.QUEUE_STATE_CONSUMING_SIZE, "lifecycle").value() == 5.0, 4);
            awaitCounterStable(stateRequests, TimeUnit.MILLISECONDS.toNanos(300));
            assertEquals(3.0, gauge(registry, MetricMeter.QUEUE_STATE_READY_SIZE, "lifecycle").value(), 0.0);
            assertEquals(5.0, gauge(registry, MetricMeter.QUEUE_STATE_CONSUMING_SIZE, "lifecycle").value(), 0.0);
            first.failStateReply.set(false);

            first.readyValue.set(1);
            firstLockMode.set(LockMode.ALLOW);
            awaitCondition(() -> gauge(registry, MetricMeter.QUEUE_STATE_READY_SIZE, "lifecycle").value() == 3.0
                    && gauge(registry, MetricMeter.QUEUE_STATE_CONSUMING_SIZE, "lifecycle").value() == 5.0, 4);
            holdFirstStateReply.set(true);
            awaitCondition(() -> pendingFirstStateReply.get() != null, 4);

            int requestsBeforeUndeploy = globalRequests.get();
            Future<Void> firstUndeploy = firstVertx.undeploy(firstId);
            awaitCondition(() -> gauge(registry, MetricMeter.QUEUE_STATE_READY_SIZE, "lifecycle").value() == 2.0
                    && gauge(registry, MetricMeter.QUEUE_STATE_CONSUMING_SIZE, "lifecycle").value() == 3.0
                    && gauge(registry, MetricMeter.ACTIVE_QUEUES, "lifecycle").value() == 70.0
                    && gauge(registry, MetricMeter.MAX_QUEUE_SIZE, "lifecycle").value() == 90.0
                    && globalRequests.get() >= requestsBeforeUndeploy + 4, 8);
            assertEquals(6, registry.getMeters().stream().filter(m -> m instanceof Gauge).count());
            assertFalse("undeploy drains the held state request while the survivor keeps collecting",
                    firstUndeploy.isComplete());

            Message<JsonObject> heldReply = pendingFirstStateReply.getAndSet(null);
            heldReply.reply(new JsonObject()
                    .put(QueueState.READY.name(), 999L)
                    .put(QueueState.CONSUMING.name(), 888L));
            await(firstUndeploy);
            firstId = null;
            int afterLateReply = globalRequests.get();
            awaitCondition(() -> globalRequests.get() >= afterLateReply + 2
                    && gauge(registry, MetricMeter.QUEUE_STATE_READY_SIZE, "lifecycle").value() == 2.0
                    && gauge(registry, MetricMeter.QUEUE_STATE_CONSUMING_SIZE, "lifecycle").value() == 3.0, 4);

            await(secondVertx.undeploy(secondId));
            secondId = null;
            assertTrue(registry.getMeters().stream().noneMatch(m -> m instanceof Gauge));
            awaitCounterStable(globalRequests, TimeUnit.MILLISECONDS.toNanos(1200));
        } finally {
            if (firstId != null) {
                Message<JsonObject> heldReply = pendingFirstStateReply.getAndSet(null);
                if (heldReply != null) {
                    heldReply.reply(new JsonObject()
                            .put(QueueState.READY.name(), 999L)
                            .put(QueueState.CONSUMING.name(), 888L));
                }
                await(firstVertx.undeploy(firstId));
            }
            if (secondId != null) await(secondVertx.undeploy(secondId));
            await(firstVertx.close());
            await(secondVertx.close());
        }
    }

    @Test
    public void standaloneCollectorRejectsConflictingGaugeIdentityBeforePartialRegistration() throws Exception {
        Vertx vertx = Vertx.vertx();
        MeterRegistry registry = new SimpleMeterRegistry();
        KeyspaceHelper helper = mock(KeyspaceHelper.class);
        try {
            new MetricsCollector(vertx, helper, "standalone", registry, mock(Lock.class), 60);
            try {
                new MetricsCollector(vertx, helper, "standalone", registry, mock(Lock.class), 60);
                fail("expected duplicate collector identity to fail");
            } catch (IllegalStateException expected) {
                assertTrue(expected.getMessage().contains("gauge already registered"));
            }
            assertEquals(4, registry.getMeters().stream().filter(m -> m instanceof Gauge).count());
        } finally {
            await(vertx.close());
        }
    }

    @Test
    public void failedInitialOwnerAcquisitionCleansMetersAndCanBeRetried() {
        MeterRegistry registry = new SimpleMeterRegistry();
        Vertx brokenVertx = mock(Vertx.class);
        Context context = mock(Context.class);
        AtomicReference<Handler<Void>> queuedStart = new AtomicReference<>();
        when(brokenVertx.getOrCreateContext()).thenReturn(context);
        doAnswer(invocation -> {
            queuedStart.set(invocation.getArgument(0));
            return null;
        }).when(context).runOnContext(any());
        when(brokenVertx.setPeriodic(anyLong(), any())).thenThrow(new IllegalStateException("timer start failed"));
        QueueMetrics failed = metrics(brokenVertx, registry, "retry", "redisques", "redisques:queues:", 60);
        try {
            failed.initMicrometerMetrics();
            assertNotNull(queuedStart.get());
            queuedStart.get().handle(null);
            assertTrue(registry.getMeters().stream().noneMatch(m -> m instanceof Gauge));

            Vertx retryVertx = Vertx.vertx();
            QueueMetrics retry = metrics(retryVertx, registry, "retry", "redisques", "redisques:queues:", 60);
            try {
                retry.initMicrometerMetrics();
                assertEquals(6, registry.getMeters().stream().filter(m -> m instanceof Gauge).count());
            } finally {
                retry.stop();
                retryVertx.close().toCompletionStage().toCompletableFuture().join();
            }
        } finally {
            failed.stop();
        }
    }

    @Test
    public void partialGaugeRegistrationIsRemovedOnConflict() {
        Vertx vertx = Vertx.vertx();
        MeterRegistry registry = new SimpleMeterRegistry();
        Counter conflictingMeter = Counter.builder(MetricMeter.QUEUE_CONSUMER_COUNT.getId())
                .tag(MetricTags.IDENTIFIER.getId(), "partial").register(registry);
        QueueMetrics metrics = metrics(vertx, registry, "partial", "redisques", "redisques:queues:", 60);
        try {
            try {
                metrics.initMicrometerMetrics();
                fail("expected conflicting meter type to fail");
            } catch (IllegalArgumentException expected) {
                assertTrue(registry.getMeters().stream().noneMatch(m -> m instanceof Gauge));
            }
            registry.remove(conflictingMeter);
            metrics.initMicrometerMetrics();
            assertEquals(6, registry.getMeters().stream().filter(m -> m instanceof Gauge).count());
        } finally {
            metrics.stop();
            vertx.close().toCompletionStage().toCompletableFuture().join();
        }
    }

    @Test
    public void meterRemovalFailureStillEvictsEmptyOwnerAndAllowsFreshJoin() {
        Vertx vertx = Vertx.vertx();
        MeterRegistry registry = new SimpleMeterRegistry();
        AtomicBoolean failFirstRemoval = new AtomicBoolean(true);
        registry.config().onMeterRemoved(meter -> {
            if (failFirstRemoval.compareAndSet(true, false)) {
                throw new IllegalStateException("meter removal listener failed");
            }
        });
        QueueMetrics first = metrics(vertx, registry, "remove-failure", "redisques", "redisques:queues:", 0);
        QueueMetrics retry = null;
        try {
            first.initMicrometerMetrics();
            Future<Void> firstStop = first.stop();
            assertTrue(firstStop.failed());
            assertTrue(firstStop.cause().getMessage().contains("meter removal listener failed"));

            retry = metrics(vertx, registry, "remove-failure", "redisques", "redisques:queues:", 0);
            retry.initMicrometerMetrics();
            assertEquals("fresh owner registers its always-on gauges", 2,
                    registry.getMeters().stream().filter(meter -> meter instanceof Gauge).count());
            assertTrue(retry.stop().succeeded());
            assertTrue(registry.getMeters().stream().noneMatch(meter -> meter instanceof Gauge));
        } finally {
            first.stop();
            if (retry != null) retry.stop();
            vertx.close().toCompletionStage().toCompletableFuture().join();
        }
    }

    @Test
    public void queuedTimerStartAfterLastLeaveDoesNotCreateATimer() {
        MeterRegistry registry = new SimpleMeterRegistry();
        Vertx vertx = mock(Vertx.class);
        Context context = mock(Context.class);
        AtomicReference<Handler<Void>> queuedStart = new AtomicReference<>();
        when(vertx.getOrCreateContext()).thenReturn(context);
        doAnswer(invocation -> {
            queuedStart.set(invocation.getArgument(0));
            return null;
        }).when(context).runOnContext(any());
        QueueMetrics metrics = metrics(vertx, registry, "queued", "redisques", "redisques:queues:", 60);
        metrics.initMicrometerMetrics();
        assertNotNull(queuedStart.get());

        metrics.stop();
        queuedStart.get().handle(null);

        verify(vertx, never()).setPeriodic(anyLong(), any());
        assertTrue(registry.getMeters().stream().noneMatch(m -> m instanceof Gauge));
    }

    private static QueueMetrics metrics(Vertx vertx, MeterRegistry registry, String identifier, String address,
                                        String queuesPrefix, int interval) {
        RedisquesConfiguration configuration = mock(RedisquesConfiguration.class);
        when(configuration.getMicrometerMetricsEnabled()).thenReturn(true);
        when(configuration.getMicrometerMetricsIdentifier()).thenReturn(identifier);
        when(configuration.getMetricRefreshPeriod()).thenReturn(interval);
        RedisquesConfigurationProvider provider = mock(RedisquesConfigurationProvider.class);
        when(provider.configuration()).thenReturn(configuration);
        KeyspaceHelper helper = mock(KeyspaceHelper.class);
        when(helper.getAddress()).thenReturn(address);
        when(helper.getQueuesPrefix()).thenReturn(queuesPrefix);
        when(helper.getVerticleUid()).thenReturn("test-uid");
        when(helper.getMetricsCollectorAddress()).thenReturn(address + "-state-test-uid");
        return new QueueMetrics(vertx, helper, mock(RedisService.class), registry, provider,
                mock(Lock.class));
    }

    private static Gauge gauge(MeterRegistry registry, MetricMeter meter) {
        return gauge(registry, meter, "default");
    }

    private static Gauge gauge(MeterRegistry registry, MetricMeter meter, String identifier) {
        return registry.get(meter.getId()).tag(MetricTags.IDENTIFIER.getId(), identifier).gauge();
    }

    private static <T> T await(Future<T> future) throws Exception {
        return future.toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
    }

    private static void awaitCondition(java.util.concurrent.Callable<Boolean> condition, int timeoutSeconds) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds);
        while (System.nanoTime() < deadline) {
            if (condition.call()) return;
            Thread.sleep(25);
        }
        fail("condition was not met within " + timeoutSeconds + " seconds");
    }

    private static void verifyStateLockDenial(AtomicInteger stateRequests, AtomicInteger lockAttempts,
                                              MeterRegistry registry, String identifier) throws Exception {
        awaitCounterStable(stateRequests, TimeUnit.MILLISECONDS.toNanos(300));
        int requestsBefore = stateRequests.get();
        int attemptsBefore = lockAttempts.get();
        double ready = gauge(registry, MetricMeter.QUEUE_STATE_READY_SIZE, identifier).value();
        double consuming = gauge(registry, MetricMeter.QUEUE_STATE_CONSUMING_SIZE, identifier).value();
        awaitCondition(() -> lockAttempts.get() > attemptsBefore, 3);
        assertEquals(requestsBefore, stateRequests.get());
        assertTrue(lockAttempts.get() > attemptsBefore);
        assertEquals(ready, gauge(registry, MetricMeter.QUEUE_STATE_READY_SIZE, identifier).value(), 0.0);
        assertEquals(consuming, gauge(registry, MetricMeter.QUEUE_STATE_CONSUMING_SIZE, identifier).value(), 0.0);
    }

    private static void awaitCounterStable(AtomicInteger counter, long stableNanos) throws Exception {
        long lastChange = System.nanoTime();
        int lastValue = counter.get();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (System.nanoTime() < deadline) {
            Thread.sleep(25);
            int current = counter.get();
            if (current != lastValue) {
                lastValue = current;
                lastChange = System.nanoTime();
            } else if (System.nanoTime() - lastChange >= stableNanos) {
                return;
            }
        }
        fail("state requests did not remain stable");
    }

    private static final class ScheduledParticipant extends AbstractVerticle {
        private final MeterRegistry registry;
        private final String uid;
        private final AtomicLong readyValue;
        private final long activeValue;
        private final long maxValue;
        private final AtomicInteger globalRequests;
        private final AtomicInteger stateRequests;
        private final AtomicInteger stateLockAcquires;
        private final AtomicReference<LockMode> lockMode;
        private final AtomicBoolean holdStateReply;
        private final AtomicBoolean failStateReply;
        private final AtomicReference<Message<JsonObject>> pendingStateReply;
        private QueueMetrics metrics;

        private ScheduledParticipant(MeterRegistry registry, String uid, long ready, long activeValue, long maxValue,
                                     AtomicInteger globalRequests, AtomicInteger stateRequests, AtomicInteger stateLockAcquires,
                                     AtomicReference<LockMode> lockMode, AtomicBoolean holdStateReply,
                                     AtomicBoolean failStateReply,
                                     AtomicReference<Message<JsonObject>> pendingStateReply) {
            this.registry = registry;
            this.uid = uid;
            this.readyValue = new AtomicLong(ready);
            this.activeValue = activeValue;
            this.maxValue = maxValue;
            this.globalRequests = globalRequests;
            this.stateRequests = stateRequests;
            this.stateLockAcquires = stateLockAcquires;
            this.lockMode = lockMode;
            this.holdStateReply = holdStateReply;
            this.failStateReply = failStateReply;
            this.pendingStateReply = pendingStateReply;
        }

        @Override public void start(Promise<Void> startPromise) {
            KeyspaceHelper helper = mock(KeyspaceHelper.class);
            when(helper.getAddress()).thenReturn("shared-ops");
            when(helper.getQueuesPrefix()).thenReturn("shared-queues:");
            when(helper.getMetricsCollectorAddress()).thenReturn("state-" + uid);
            when(helper.getVerticleUid()).thenReturn(uid);
            vertx.eventBus().consumer("shared-ops", message -> {
                globalRequests.incrementAndGet();
                JsonObject operation = (JsonObject) message.body();
                if ("monitor".equals(operation.getString(OPERATION))) {
                    message.reply(new JsonObject().put(STATUS, OK).put(VALUE, new JsonObject().put(QUEUES,
                            new JsonArray().add(new JsonObject().put(MONITOR_QUEUE_SIZE, maxValue)))));
                } else {
                    message.reply(new JsonObject().put(STATUS, OK).put(VALUE, activeValue));
                }
            });
            vertx.eventBus().<JsonObject>consumer("state-" + uid, message -> {
                stateRequests.incrementAndGet();
                JsonObject result = new JsonObject().put(QueueState.READY.name(), readyValue.get())
                        .put(QueueState.CONSUMING.name(), readyValue.get() + 1);
                if (failStateReply.get()) message.fail(500, "state request failed");
                else if (holdStateReply.get()) pendingStateReply.compareAndSet(null, message);
                else message.reply(result);
            });

            RedisquesConfiguration configuration = mock(RedisquesConfiguration.class);
            when(configuration.getMicrometerMetricsEnabled()).thenReturn(true);
            when(configuration.getMicrometerMetricsIdentifier()).thenReturn("lifecycle");
            when(configuration.getMetricRefreshPeriod()).thenReturn(1);
            RedisquesConfigurationProvider provider = mock(RedisquesConfigurationProvider.class);
            when(provider.configuration()).thenReturn(configuration);
            Lock lock = mock(Lock.class);
            when(lock.acquireLock(anyString(), anyString(), anyLong())).thenAnswer(invocation -> {
                if (((String) invocation.getArgument(0)).startsWith("updateQueueStateCount")) {
                    stateLockAcquires.incrementAndGet();
                    if (lockMode.get() == LockMode.DENY) return Future.succeededFuture(false);
                    if (lockMode.get() == LockMode.FAIL) return Future.failedFuture("state lock failed");
                }
                return Future.succeededFuture(true);
            });
            metrics = new QueueMetrics(vertx, helper, mock(RedisService.class), registry, provider, lock);
            metrics.initMicrometerMetrics();
            startPromise.complete();
        }

        @Override public void stop(Promise<Void> stopPromise) {
            metrics.stop().onComplete(stopPromise);
        }
    }

    private enum LockMode { ALLOW, DENY, FAIL }
}
