package org.swisspush.redisques.queue;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.vertx.core.AsyncResult;
import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.EventBus;
import io.vertx.core.eventbus.Message;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import org.junit.Test;
import org.swisspush.redisques.QueueState;
import org.swisspush.redisques.lock.Lock;
import org.swisspush.redisques.util.MetricMeter;
import org.swisspush.redisques.util.MetricTags;
import org.swisspush.redisques.util.RedisquesConfiguration;
import org.swisspush.redisques.util.RedisquesConfigurationProvider;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.swisspush.redisques.util.RedisquesAPI.*;

public class QueueMetricsSharedRoundTest {

    @Test
    public void roundWaitsForGlobalAndStateBranchesAndRejectsRepeatedTicks() {
        MeterRegistry registry = new SimpleMeterRegistry();
        Harness harness = new Harness(registry, "one");
        try {
            harness.startTimer();
            harness.tick();
            assertEquals(3, harness.requests.size()); // active, max, one local state sample
            harness.tick();
            assertEquals(3, harness.requests.size());
            assertEquals(3, harness.lockCalls);

            harness.replyActive(5);
            harness.replyMax(9);
            harness.tick(); // globals are done, but the state branch is still pending
            assertEquals(3, harness.requests.size());

            harness.replyState(3, 4);
            assertGauge(registry, MetricMeter.ACTIVE_QUEUES, "round-shared", 5);
            assertGauge(registry, MetricMeter.MAX_QUEUE_SIZE, "round-shared", 9);
            assertGauge(registry, MetricMeter.QUEUE_STATE_READY_SIZE, "round-shared", 3);
            assertGauge(registry, MetricMeter.QUEUE_STATE_CONSUMING_SIZE, "round-shared", 4);

            harness.tick();
            assertEquals(6, harness.requests.size());
            harness.replyState(6, 8);
            harness.tick(); // state is done, but both global branches remain outstanding
            assertEquals(6, harness.requests.size());
            harness.replyActive(7);
            harness.replyMax(11);
            assertGauge(registry, MetricMeter.ACTIVE_QUEUES, "round-shared", 7);
            assertGauge(registry, MetricMeter.MAX_QUEUE_SIZE, "round-shared", 11);
            assertGauge(registry, MetricMeter.QUEUE_STATE_READY_SIZE, "round-shared", 6);
            assertGauge(registry, MetricMeter.QUEUE_STATE_CONSUMING_SIZE, "round-shared", 8);

            harness.tick();
            assertEquals("the next timer tick starts one fresh round", 9, harness.requests.size());
        } finally {
            harness.metrics.stop();
        }
    }

    @Test
    public void deniedFailedAndRejectedBranchesRetainValuesAndEventuallyReleaseRound() {
        MeterRegistry registry = new SimpleMeterRegistry();
        Harness harness = new Harness(registry, "failure");
        try {
            harness.startTimer();
            harness.tick();
            harness.replyActive(5);
            harness.replyMax(9);
            harness.replyState(3, 4);

            harness.stateLocks.add(Future.succeededFuture(false));
            int beforeDeniedRound = harness.requests.size();
            harness.tick();
            assertEquals(beforeDeniedRound + 2, harness.requests.size()); // no local count request
            harness.tick();
            assertEquals(beforeDeniedRound + 2, harness.requests.size());
            harness.replyActive(50);
            harness.replyMax(90);
            assertGauge(registry, MetricMeter.QUEUE_STATE_READY_SIZE, "round-shared", 3);
            assertGauge(registry, MetricMeter.QUEUE_STATE_CONSUMING_SIZE, "round-shared", 4);

            harness.stateLocks.add(Future.failedFuture("state lock failed"));
            int beforeFailedLock = harness.requests.size();
            harness.tick();
            assertEquals(beforeFailedLock + 2, harness.requests.size());
            harness.replyActive(51);
            harness.replyMax(91);

            harness.activeLocks.add(Future.failedFuture("active lock failed"));
            int beforeFailedBranch = harness.requests.size();
            harness.tick();
            assertEquals(beforeFailedBranch + 2, harness.requests.size()); // max plus local state
            harness.failStateRequest("state count failed");
            harness.tick(); // failed local request cannot release the round while max is pending
            assertEquals(beforeFailedBranch + 2, harness.requests.size());
            harness.failMaxRequest("monitor failed");

            assertGauge(registry, MetricMeter.ACTIVE_QUEUES, "round-shared", 51);
            assertGauge(registry, MetricMeter.MAX_QUEUE_SIZE, "round-shared", 91);
            assertGauge(registry, MetricMeter.QUEUE_STATE_READY_SIZE, "round-shared", 3);
            assertGauge(registry, MetricMeter.QUEUE_STATE_CONSUMING_SIZE, "round-shared", 4);

            harness.tick();
            assertEquals("all branch completions release the round guard", beforeFailedBranch + 5, harness.requests.size());
        } finally {
            harness.metrics.stop();
        }
    }

    @Test
    public void oldGenerationCompletionCannotClearOrOverwriteSurvivorRound() {
        MeterRegistry registry = new SimpleMeterRegistry();
        Harness departing = new Harness(registry, "departing");
        Harness survivor = new Harness(registry, "survivor");
        try {
            departing.startTimer();
            departing.tick();
            assertEquals(3, departing.requests.size());

            departing.metrics.stop();
            survivor.startTimer();
            survivor.tick();
            assertEquals(3, survivor.requests.size());

            survivor.replyActive(70);
            survivor.replyMax(90);
            assertGauge(registry, MetricMeter.ACTIVE_QUEUES, "round-shared", 70);
            assertGauge(registry, MetricMeter.MAX_QUEUE_SIZE, "round-shared", 90);

            departing.replyActive(999);
            departing.replyMax(888);
            departing.replyState(999, 888);
            assertGauge(registry, MetricMeter.ACTIVE_QUEUES, "round-shared", 70);
            assertGauge(registry, MetricMeter.MAX_QUEUE_SIZE, "round-shared", 90);

            survivor.tick();
            assertEquals("old completion must not clear the survivor's active round", 3, survivor.requests.size());
            survivor.replyState(2, 3);
            survivor.tick();
            assertEquals(6, survivor.requests.size());

            survivor.metrics.stop();
            survivor.replyActive(1000);
            survivor.replyMax(1000);
            survivor.replyState(1000, 1000);
            assertTrue(registry.getMeters().stream().noneMatch(m -> m instanceof Gauge));
            verify(survivor.vertx, times(1)).setPeriodic(anyLong(), any());
        } finally {
            departing.metrics.stop();
            survivor.metrics.stop();
        }
    }

    @Test
    public void stopDrainsEveryStartedLeaderBranchAndRejectsTicksDuringDrain() {
        MeterRegistry registry = new SimpleMeterRegistry();
        Harness harness = new Harness(registry, "stop-drain");
        try {
            harness.startTimer();
            harness.tick();
            assertEquals(3, harness.requests.size());

            Future<Void> stop = harness.metrics.stop();
            assertFalse("stop waits for the in-flight round", stop.isComplete());
            assertSame("repeated stop calls share the in-flight drain", stop, harness.metrics.stop());
            harness.tick();
            assertEquals("a queued timer tick cannot start work after stop", 3, harness.requests.size());

            harness.replyActive(12);
            harness.failMaxRequest("max collection failed");
            assertFalse("stop waits for the outstanding state branch after a failure", stop.isComplete());
            harness.replyState(4, 5);

            assertTrue(stop.succeeded());
        } finally {
            harness.metrics.stop();
        }
    }

    @Test
    public void departingLeaderDrainsItsRoundWithoutWaitingForSurvivorsNewRound() {
        MeterRegistry registry = new SimpleMeterRegistry();
        Harness departing = new Harness(registry, "draining-leader");
        Harness survivor = new Harness(registry, "draining-survivor");
        try {
            departing.startTimer();
            departing.tick();
            assertEquals(3, departing.requests.size());

            Future<Void> departingStop = departing.metrics.stop();
            assertFalse("departing leader waits for its pre-stop round", departingStop.isComplete());

            survivor.startTimer();
            survivor.tick();
            assertEquals("survivor can start a round after handoff", 3, survivor.requests.size());
            survivor.replyActive(70);
            survivor.replyMax(90);
            survivor.replyState(7, 8);

            survivor.tick();
            assertEquals("survivor can start another round while old work drains", 6, survivor.requests.size());
            assertFalse("departing drain is still held by its own old round", departingStop.isComplete());

            departing.replyActive(999);
            departing.replyMax(888);
            departing.replyState(999, 888);
            assertTrue("departing stop does not wait for survivor work", departingStop.succeeded());
            assertGauge(registry, MetricMeter.ACTIVE_QUEUES, "round-shared", 70);
            assertGauge(registry, MetricMeter.MAX_QUEUE_SIZE, "round-shared", 90);
            assertGauge(registry, MetricMeter.QUEUE_STATE_READY_SIZE, "round-shared", 7);
            assertGauge(registry, MetricMeter.QUEUE_STATE_CONSUMING_SIZE, "round-shared", 8);

            survivor.tick();
            assertEquals("late departing completion cannot clear the survivor's round", 6, survivor.requests.size());
            survivor.replyActive(71);
            survivor.replyMax(91);
            survivor.replyState(8, 9);
        } finally {
            departing.metrics.stop();
            survivor.metrics.stop();
        }
    }

    @Test
    public void followerStopDrainsItsInFlightStateRequestButLeavesLeaderRunning() {
        MeterRegistry registry = new SimpleMeterRegistry();
        Harness leader = new Harness(registry, "state-leader");
        Harness follower = new Harness(registry, "state-follower");
        try {
            leader.startTimer();
            leader.tick();
            leader.replyActive(5);
            leader.replyMax(9);
            leader.replyState(1, 2);
            assertEquals("leader round has reached the follower state request", 1, follower.requests.size());

            Future<Void> followerStop = follower.metrics.stop();
            assertFalse("follower stop waits for its already-started state request", followerStop.isComplete());

            follower.replyState(100, 200);
            assertTrue(followerStop.succeeded());

            leader.tick();
            assertEquals("leader continues collecting after follower leaves", 6, leader.requests.size());
            assertEquals("later rounds do not request state from the departed follower", 1, follower.requests.size());
            leader.replyActive(6);
            leader.replyMax(10);
            leader.replyState(3, 4);
        } finally {
            follower.metrics.stop();
            leader.metrics.stop();
        }
    }

    @Test
    public void stopDrainsPendingStateLockFailureAndGlobalBranches() {
        MeterRegistry registry = new SimpleMeterRegistry();
        Harness harness = new Harness(registry, "pending-lock");
        Promise<Boolean> stateLock = Promise.promise();
        try {
            harness.stateLocks.add(stateLock.future());
            harness.startTimer();
            harness.tick();
            assertEquals("state sampling waits on the pending lock", 2, harness.requests.size());

            Future<Void> stop = harness.metrics.stop();
            assertFalse(stop.isComplete());
            harness.tick();
            assertEquals("closed participant admits no new round", 2, harness.requests.size());
            harness.replyActive(3);
            harness.replyMax(4);
            assertFalse("stop also waits for the admitted state-lock operation", stop.isComplete());
            stateLock.fail("state lock failed");

            assertTrue("a failed lock attempt settles participant drain", stop.succeeded());
            assertEquals(2, harness.requests.size());
        } finally {
            harness.metrics.stop();
        }
    }

    @Test
    public void departedFollowerInCapturedStateSnapshotIsSkipped() {
        MeterRegistry registry = new SimpleMeterRegistry();
        Harness leader = new Harness(registry, "sampling-leader");
        Harness follower = new Harness(registry, "sampling-follower");
        try {
            leader.startTimer();
            leader.tick();
            assertEquals("snapshot includes the follower after the successful state lock", 3, leader.requests.size());
            assertTrue(follower.requests.isEmpty());

            assertTrue("follower leaves after the state snapshot but before its request", follower.metrics.stop().succeeded());
            leader.replyState(1, 2);
            assertTrue("a departed follower receives no state request", follower.requests.isEmpty());

            leader.replyActive(5);
            leader.replyMax(9);
        } finally {
            follower.metrics.stop();
            leader.metrics.stop();
        }
    }

    @Test
    public void reentrantStopDuringFirstLockCallWaitsForAllPreAdmittedOperations() {
        MeterRegistry registry = new SimpleMeterRegistry();
        Harness harness = new Harness(registry, "reentrant-stop");
        Promise<Boolean> stateLock = Promise.promise();
        AtomicReference<Future<Void>> reentrantStop = new AtomicReference<>();
        try {
            harness.stateLocks.add(stateLock.future());
            harness.onActiveLockAcquire.set(() -> reentrantStop.set(harness.metrics.stop()));
            harness.startTimer();
            harness.tick();

            Future<Void> stop = reentrantStop.get();
            assertNotNull("first active lock acquisition requested stop", stop);
            assertSame("stop remains idempotent while reentrant work drains", stop, harness.metrics.stop());
            assertFalse("all branches were reserved before the first lock call", stop.isComplete());
            assertEquals(2, harness.requests.size());

            harness.tick();
            assertEquals("a queued tick starts no new work after reentrant stop", 2, harness.requests.size());
            harness.replyActive(5);
            harness.replyMax(9);
            assertFalse("the admitted state-lock operation still holds stop", stop.isComplete());
            stateLock.complete(true);

            assertTrue(stop.succeeded());
        } finally {
            harness.metrics.stop();
        }
    }

    @Test
    public void cleanupExceptionFailsAndCachesParticipantStopFuture() {
        MeterRegistry registry = new SimpleMeterRegistry();
        Harness departing = new Harness(registry, "cleanup-failure");
        Harness survivor = new Harness(registry, "cleanup-survivor");
        try {
            departing.startTimer();
            when(departing.vertx.cancelTimer(anyLong()))
                    .thenThrow(new IllegalStateException("timer cancellation failed"))
                    .thenReturn(true);

            Future<Void> stop = departing.metrics.stop();
            assertTrue("cleanup exception fails the stop future", stop.failed());
            assertTrue(stop.cause().getMessage().contains("timer cancellation failed"));
            assertSame("repeated stop returns the same failed future", stop, departing.metrics.stop());
            verify(departing.vertx, times(1)).cancelTimer(anyLong());

            assertTrue("the surviving participant can still clean up the owner", survivor.metrics.stop().succeeded());
            assertTrue(registry.getMeters().stream().noneMatch(m -> m instanceof Gauge));
        } finally {
            departing.metrics.stop();
            survivor.metrics.stop();
        }
    }

    @Test
    public void leaderDrainDoesNotWaitForForeignFollowerRequestButFollowerDrainDoes() {
        MeterRegistry registry = new SimpleMeterRegistry();
        Harness leader = new Harness(registry, "foreign-leader");
        Harness follower = new Harness(registry, "foreign-follower");
        try {
            leader.startTimer();
            leader.tick();
            leader.replyActive(5);
            leader.replyMax(9);
            leader.replyState(1, 2);
            assertEquals("leader state request advanced to the follower", 1, follower.requests.size());

            Future<Void> leaderStop = leader.metrics.stop();
            assertTrue("leader owns no operation for the follower's held reply", leaderStop.succeeded());
            Future<Void> followerStop = follower.metrics.stop();
            assertFalse("follower stop owns its already-started state request", followerStop.isComplete());

            follower.replyState(3, 4);
            assertTrue(followerStop.succeeded());
        } finally {
            follower.metrics.stop();
            leader.metrics.stop();
        }
    }

    @Test
    public void synchronousOperationExceptionReleasesItsParticipantReservation() {
        MeterRegistry registry = new SimpleMeterRegistry();
        Harness harness = new Harness(registry, "sync-failure");
        try {
            harness.stateLockExceptions.add(new IllegalStateException("synchronous lock failure"));
            harness.startTimer();
            harness.tick();
            assertEquals("active and max operations start despite state-lock throw", 2, harness.requests.size());

            Future<Void> stop = harness.metrics.stop();
            assertFalse(stop.isComplete());
            harness.failActiveRequest("active request failed");
            harness.failMaxRequest("max request failed");

            assertTrue("synchronous state-lock exception does not leak its reservation", stop.succeeded());
        } finally {
            harness.metrics.stop();
        }
    }

    private static void assertGauge(MeterRegistry registry, MetricMeter meter, String id, double expected) {
        Gauge gauge = registry.get(meter.getId()).tag(MetricTags.IDENTIFIER.getId(), id).gauge();
        assertEquals(expected, gauge.value(), 0.0);
    }

    private static final class Harness {
        private final Vertx vertx = mock(Vertx.class);
        private final Context context = mock(Context.class);
        private final EventBus eventBus = mock(EventBus.class);
        private final Lock lock = mock(Lock.class);
        private final AtomicReference<Handler<Void>> timerStart = new AtomicReference<>();
        private final AtomicReference<Handler<Long>> timer = new AtomicReference<>();
        private final List<PendingRequest> requests = new ArrayList<>();
        private final Deque<Future<Boolean>> stateLocks = new ArrayDeque<>();
        private final Deque<Future<Boolean>> activeLocks = new ArrayDeque<>();
        private final Deque<RuntimeException> stateLockExceptions = new ArrayDeque<>();
        private final AtomicReference<Runnable> onActiveLockAcquire = new AtomicReference<>();
        private final String stateAddress;
        private final QueueMetrics metrics;
        private int lockCalls;

        private Harness(MeterRegistry registry, String uid) {
            stateAddress = "state-" + uid;
            when(vertx.getOrCreateContext()).thenReturn(context);
            when(vertx.eventBus()).thenReturn(eventBus);
            doAnswer(invocation -> {
                timerStart.set(invocation.getArgument(0));
                return null;
            }).when(context).runOnContext(any());
            when(vertx.setPeriodic(anyLong(), any())).thenAnswer(invocation -> {
                timer.set(invocation.getArgument(1));
                return 1L;
            });
            when(lock.acquireLock(anyString(), anyString(), anyLong())).thenAnswer(invocation -> {
                lockCalls++;
                String name = invocation.getArgument(0);
                if (name.startsWith("updateQueueStateCount")) {
                    if (!stateLockExceptions.isEmpty()) throw stateLockExceptions.removeFirst();
                    if (!stateLocks.isEmpty()) return stateLocks.removeFirst();
                }
                if (name.startsWith("updateActiveQueuesLock")) {
                    Runnable callback = onActiveLockAcquire.getAndSet(null);
                    if (callback != null) callback.run();
                    if (!activeLocks.isEmpty()) return activeLocks.removeFirst();
                }
                return Future.succeededFuture(true);
            });
            doAnswer(invocation -> {
                requests.add(new PendingRequest((String) invocation.getArgument(0), invocation.getArgument(1),
                        invocation.getArgument(2)));
                return null;
            }).when(eventBus).request(anyString(), any(), any(Handler.class));

            RedisquesConfiguration configuration = mock(RedisquesConfiguration.class);
            when(configuration.getMicrometerMetricsEnabled()).thenReturn(true);
            when(configuration.getMicrometerMetricsIdentifier()).thenReturn("round-shared");
            when(configuration.getMetricRefreshPeriod()).thenReturn(1);
            RedisquesConfigurationProvider provider = mock(RedisquesConfigurationProvider.class);
            when(provider.configuration()).thenReturn(configuration);
            KeyspaceHelper helper = mock(KeyspaceHelper.class);
            when(helper.getAddress()).thenReturn("ops");
            when(helper.getQueuesKey()).thenReturn("queues");
            when(helper.getQueuesPrefix()).thenReturn("queues:");
            when(helper.getVerticleUid()).thenReturn(uid);
            when(helper.getMetricsCollectorAddress()).thenReturn(stateAddress);
            metrics = new QueueMetrics(vertx, helper, mock(RedisService.class), registry, provider, lock);
            metrics.initMicrometerMetrics();
        }

        private void startTimer() {
            assertNotNull(timerStart.get());
            timerStart.get().handle(null);
            assertNotNull(timer.get());
        }

        private void tick() {
            timer.get().handle(1L);
        }

        private void replyActive(long value) {
            reply(request(null, buildGetQueuesCountOperation()), new JsonObject().put(STATUS, OK).put(VALUE, value));
        }

        private void replyMax(long value) {
            reply(request(null, buildMonitorOperation(true, 1)), new JsonObject().put(STATUS, OK)
                    .put(VALUE, new JsonObject().put(QUEUES,
                            new JsonArray().add(new JsonObject().put(MONITOR_QUEUE_SIZE, value)))));
        }

        private void replyState(long ready, long consuming) {
            reply(request(stateAddress, null), new JsonObject().put(QueueState.READY.name(), ready)
                    .put(QueueState.CONSUMING.name(), consuming));
        }

        private void failStateRequest(String cause) {
            fail(request(stateAddress, null), cause);
        }

        private void failMaxRequest(String cause) {
            fail(request(null, buildMonitorOperation(true, 1)), cause);
        }

        private void failActiveRequest(String cause) {
            fail(request(null, buildGetQueuesCountOperation()), cause);
        }

        private PendingRequest request(String address, Object body) {
            for (PendingRequest request : requests) {
                if (!request.completed && (address == null || address.equals(request.address))
                        && (body == null ? request.body == null : body.equals(request.body))) return request;
            }
            throw new AssertionError("No pending event-bus request for address=" + address + " body=" + body);
        }

        private void reply(PendingRequest request, JsonObject body) {
            request.completed = true;
            Message<JsonObject> message = mock(Message.class);
            when(message.body()).thenReturn(body);
            request.handler.handle(Future.succeededFuture(message));
        }

        private void fail(PendingRequest request, String cause) {
            request.completed = true;
            request.handler.handle(Future.failedFuture(cause));
        }
    }

    private static final class PendingRequest {
        private final String address;
        private final Object body;
        private final Handler<AsyncResult<Message<JsonObject>>> handler;
        private boolean completed;

        @SuppressWarnings("unchecked")
        private PendingRequest(String address, Object body, Handler<?> handler) {
            this.address = address;
            this.body = body;
            this.handler = (Handler<AsyncResult<Message<JsonObject>>>) handler;
        }
    }
}
