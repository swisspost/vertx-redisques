package org.swisspush.redisques.queue;

import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.VertxOptions;
import io.vertx.core.eventbus.Message;
import io.vertx.core.eventbus.MessageConsumer;
import io.vertx.core.json.JsonObject;
import io.vertx.redis.client.Response;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.swisspush.redisques.QueueState;
import org.swisspush.redisques.QueueStatsService;
import org.swisspush.redisques.util.MessageConsumerManager;
import org.swisspush.redisques.util.QueueConfigurationProvider;
import org.swisspush.redisques.util.QueueStatisticsCollector;
import org.swisspush.redisques.util.RedisquesConfiguration;
import org.swisspush.redisques.util.RedisquesConfigurationProvider;
import org.swisspush.redisques.util.ShutdownDeadline;

import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.junit.Assert.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.swisspush.redisques.exception.RedisQuesExceptionFactory.newWastefulExceptionFactory;

public class QueueOwnerShutdownTest {
    private static final String QUEUE = "shutdown-queue";
    private static final String QUEUE_KEY = "queues:" + QUEUE;
    private static final String CONSUMER_ID = "shutdown-consumer";
    private static final String PROCESSOR_ADDRESS = "shutdown-processor";
    private static final long WAIT_SECONDS = 5;

    private Vertx vertx;
    private Context ownerContext;
    private RedisService redisService;
    private QueueStatisticsCollector statisticsCollector;
    private QueueRegistryService registry;
    private Promise<Response> heldDequeue;
    private Promise<Boolean> heldRelease;
    private Promise<Response> heldRegistrationRefresh;
    private final AtomicReference<BooleanSupplier> heartbeatBatchAdmission = new AtomicReference<>();
    private final AtomicReference<Message<JsonObject>> processorRequest = new AtomicReference<>();
    private final AtomicInteger processorDispatchCount = new AtomicInteger();
    private final AtomicBoolean processorReplySent = new AtomicBoolean();
    private final CountDownLatch processorRequestReceived = new CountDownLatch(1);
    private final CountDownLatch dequeueStarted = new CountDownLatch(1);
    private final CountDownLatch deleteStarted = new CountDownLatch(1);
    private final AtomicInteger deniedDequeueSubmissions = new AtomicInteger();
    private volatile long queueLengthAfterDequeue;

    @Before
    public void setUp() throws Exception {
        // A single worker makes the blocking-task checkpoint in startStopAndWaitForEventLoopBarrier ordered.
        vertx = Vertx.vertx(new VertxOptions().setWorkerPoolSize(1));
        ownerContext = vertx.getOrCreateContext();
        redisService = mock(RedisService.class);
        statisticsCollector = mock(QueueStatisticsCollector.class);
        QueueMetrics metrics = mock(QueueMetrics.class);
        QueueStatsService queueStatsService = mock(QueueStatsService.class);
        QueueConfigurationProvider queueConfigurationProvider = mock(QueueConfigurationProvider.class);
        RedisquesConfiguration configuration = mock(RedisquesConfiguration.class);
        RedisquesConfigurationProvider configurationProvider = mock(RedisquesConfigurationProvider.class);
        when(configurationProvider.configuration()).thenReturn(configuration);
        when(configuration.getAddress()).thenReturn("shutdown-test");
        when(configuration.getRedisPrefix()).thenReturn("");
        when(configuration.getRefreshPeriod()).thenReturn(2);
        when(configuration.getConsumerLockMultiplier()).thenReturn(2);
        when(configuration.getShutdownTimeoutMs()).thenReturn(240_000);
        when(configuration.getMetricRefreshPeriod()).thenReturn(0);
        when(configuration.getProcessorAddress()).thenReturn(PROCESSOR_ADDRESS);
        when(configuration.getProcessorTimeout()).thenReturn(10_000);
        when(configuration.getProcessorDelayMax()).thenReturn(0L);
        when(configuration.getEmptyQueueLiveTimeMillis()).thenReturn(0);
        when(configuration.getCheckIntervalTimerMs()).thenReturn(60_000);
        when(configuration.getCheckInterval()).thenReturn(60);
        when(configuration.getCheckQueueRequestsQuotaAcquireRetryTimeMs()).thenReturn(1);

        Response consumerResponse = response(CONSUMER_ID);
        when(redisService.batch(anyList(), any(BooleanSupplier.class))).thenAnswer(invocation -> {
            heartbeatBatchAdmission.set(invocation.getArgument(1));
            return Future.succeededFuture(Arrays.asList(null, consumerResponse));
        });
        KeyspaceHelper keyspaceHelper = new KeyspaceHelper(configuration, CONSUMER_ID);
        MessageConsumerManager consumerManager = new MessageConsumerManager(vertx);
        onContext(() -> registry = new QueueRegistryService(vertx, redisService, configurationProvider,
                newWastefulExceptionFactory(), keyspaceHelper, metrics, queueStatsService,
                statisticsCollector, new java.util.concurrent.Semaphore(1), new java.util.concurrent.Semaphore(1),
                queueConfigurationProvider, consumerManager));

        AtomicReference<Throwable> processorRegistrationFailure = new AtomicReference<>();
        AtomicReference<MessageConsumer<JsonObject>> processorConsumer = new AtomicReference<>();
        onContext(() -> processorConsumer.set(vertx.eventBus().consumer(PROCESSOR_ADDRESS, request -> {
                processorDispatchCount.incrementAndGet();
                processorRequest.set(request);
                processorRequestReceived.countDown();
            })));
        CountDownLatch processorRegistered = new CountDownLatch(1);
        onContext(() -> processorConsumer.get().completionHandler(result -> {
                if (result.failed()) {
                    processorRegistrationFailure.set(result.cause());
                }
                processorRegistered.countDown();
            }));
        await(processorRegistered, "processor consumer registration");
        assertNull("processor consumer registration failed", processorRegistrationFailure.get());
        Response oneResponse = response("1");
        Response payloadResponse = response("payload");
        when(redisService.refreshOwnershipAndGet(anyString(), eq(CONSUMER_ID), anyLong(), any()))
                .thenReturn(Future.succeededFuture(consumerResponse));
        when(redisService.renewOwnership(anyString(), eq(CONSUMER_ID), anyLong()))
                .thenReturn(Future.succeededFuture(true));
        when(redisService.releaseOwnership(anyString(), eq(CONSUMER_ID)))
                .thenReturn(Future.succeededFuture(true));
        when(redisService.get(anyString())).thenReturn(Future.succeededFuture(consumerResponse));
        when(redisService.hexists(anyString(), anyString())).thenReturn(Future.succeededFuture());
        when(redisService.zadd(anyString(), anyString(), anyString())).thenReturn(Future.succeededFuture(oneResponse));
        when(redisService.lindex(eq(QUEUE_KEY), eq("0"))).thenReturn(Future.succeededFuture(payloadResponse));
        heldDequeue = Promise.promise();
        when(redisService.removeHeadIfUnchanged(eq(QUEUE_KEY), anyList(), any())).thenAnswer(invocation -> {
            if (!((java.util.function.BooleanSupplier) invocation.getArgument(2)).getAsBoolean()) {
                deniedDequeueSubmissions.incrementAndGet();
                return Future.failedFuture("Head removal submission denied by test fixture");
            }
            dequeueStarted.countDown();
            return heldDequeue.future().map(held -> 1L);
        });
        when(redisService.llen(QUEUE_KEY)).thenAnswer(invocation ->
                Future.succeededFuture(response(String.valueOf(queueLengthAfterDequeue))));
        when(statisticsCollector.queueMessageFailed(QUEUE)).thenReturn(1L);

        onContext(() -> {
            registry.getQueueConsumerRunner().setMyQueuesState(QUEUE, QueueState.READY);
            registry.getQueueConsumerRunner().consume(QUEUE);
        });
        await(processorRequestReceived, "processor dispatch");
    }

    @After
    public void tearDown() throws Exception {
        try {
            if (vertx != null && ownerContext != null) {
                onContext(() -> {
                    replyToProcessorIfNeeded();
                    if (heldDequeue != null) {
                        heldDequeue.tryComplete();
                    }
                    if (heldRelease != null) {
                        heldRelease.tryComplete(true);
                    }
                    if (heldRegistrationRefresh != null) {
                        heldRegistrationRefresh.tryComplete(response(CONSUMER_ID));
                    }
                });
            }
        } finally {
            if (vertx != null) {
                CountDownLatch closed = new CountDownLatch(1);
                vertx.close(ignored -> closed.countDown());
                assertTrue("Vert.x did not close", closed.await(WAIT_SECONDS, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    public void stopWaitsForOutstandingProcessorReplyBeforeReleasingQueueOwnership() throws Exception {
        queueLengthAfterDequeue = 0;
        Future<Void> stop = startStopAndWaitForEventLoopBarrier();
        assertSame("concurrent stop calls must share their future", stop, stopAgain());

        assertShutdownStillOwnsInFlightQueue(stop);
        verifyNoOwnershipRelease();
        verify(redisService, never()).removeHeadIfUnchanged(anyString(), anyList(), any());
        verify(redisService, times(1)).lindex(QUEUE_KEY, "0");

        onContext(this::replyToProcessorIfNeeded);
        await(dequeueStarted, "dequeue after processor success");
        onContext(() -> heldDequeue.complete());

        awaitFuture(stop, "shutdown after processor reply and dequeue");
        assertTrue("shutdown should succeed after the in-flight item drains", stop.succeeded());
        assertFalse("queue ownership should be released after draining",
                registry.getQueueConsumerRunner().getMyQueues().containsKey(QUEUE));
        verifyOwnershipReleaseOnce();
        verify(redisService, times(1)).lindex(QUEUE_KEY, "0");
    }

    @Test
    public void failedProcessorReplyDoesNotRetryDuringShutdown() throws Exception {
        queueLengthAfterDequeue = 1;
        Future<Void> stop = startStopAndWaitForEventLoopBarrier();
        assertShutdownStillOwnsInFlightQueue(stop);

        onContext(() -> {
            if (processorReplySent.compareAndSet(false, true)) {
                processorRequest.get().reply(new JsonObject().put("status", "error").put("message", "expected"));
            }
        });
        awaitFuture(stop, "shutdown after failed processor reply");

        assertTrue("shutdown should release ownership after the failed attempt settles", stop.succeeded());
        verify(redisService, never()).removeHeadIfUnchanged(anyString(), anyList(), any());
        verify(redisService, times(1)).lindex(QUEUE_KEY, "0");
        assertEquals("failed work must not be retried after shutdown starts", 1, processorDispatchCount.get());
        verifyOwnershipReleaseOnce();
    }

    @Test
    public void nullProcessorReplySettlesShutdownWithoutRetry() throws Exception {
        assertMalformedProcessorReplySettlesShutdown(true);
    }

    @Test
    public void processorReplyWithoutStatusSettlesShutdownWithoutRetry() throws Exception {
        assertMalformedProcessorReplySettlesShutdown(false);
    }

    @Test
    public void failedDequeueFailsShutdownAndRetainsOwnership() throws Exception {
        queueLengthAfterDequeue = 1;
        onContext(this::replyToProcessorIfNeeded);
        await(dequeueStarted, "held dequeue before shutdown");
        Future<Void> stop = startStopAndWaitForEventLoopBarrier();

        onContext(() -> heldDequeue.fail("dequeue outcome uncertain"));
        awaitFuture(stop, "shutdown failure after dequeue error");

        assertTrue("dequeue failure must fail shutdown", stop.failed());
        assertTrue("ownership must remain when dequeue outcome is uncertain",
                registry.getQueueConsumerRunner().getMyQueues().containsKey(QUEUE));
        verifyNoOwnershipRelease();
        verify(redisService, times(1)).lindex(QUEUE_KEY, "0");
    }

    @Test
    public void replyAfterDeadlineCannotSubmitLpopOrReleaseOwnership() throws Exception {
        Future<Void> stop = startStopAndWaitForEventLoopBarrier(new ShutdownDeadline(vertx, 150));
        awaitFuture(stop, "shutdown deadline while processor reply is held");

        assertTrue("shutdown must report its deadline", stop.failed());
        assertTrue(stop.cause() instanceof ShutdownDeadline.ShutdownTimeoutException);
        assertTrue("timeout diagnostics should identify unresolved work",
                stop.cause().getMessage().contains(QUEUE));
        onContext(this::replyToProcessorIfNeeded);
        eventLoopBarrier();

        assertEquals("late processor success must be denied before LPOP submission", 1,
                deniedDequeueSubmissions.get());
        assertEquals("no dequeue request may be accepted after the deadline", 1L, dequeueStarted.getCount());
        verifyNoOwnershipRelease();
        assertTrue("unresolved queue remains tracked", registry.getQueueConsumerRunner().getMyQueues().containsKey(QUEUE));
    }

    @Test
    public void heldLpopDeadlineFailsAndLateDequeueDoesNotReleaseOwnership() throws Exception {
        onContext(this::replyToProcessorIfNeeded);
        await(dequeueStarted, "held LPOP before shutdown deadline");
        Future<Void> stop = startStopAndWaitForEventLoopBarrier(new ShutdownDeadline(vertx, 150));
        awaitFuture(stop, "shutdown deadline while LPOP is held");

        assertTrue(stop.failed());
        assertTrue(stop.cause() instanceof ShutdownDeadline.ShutdownTimeoutException);
        verifyNoOwnershipRelease();
        onContext(() -> heldDequeue.complete());
        eventLoopBarrier();
        verifyNoOwnershipRelease();
        assertTrue("late LPOP completion cannot remove local ownership",
                registry.getQueueConsumerRunner().getMyQueues().containsKey(QUEUE));
    }

    @Test
    public void lateSameQueueAcquisitionCannotReleaseOwnershipWithUncertainLpop() throws Exception {
        onContext(this::replyToProcessorIfNeeded);
        await(dequeueStarted, "held LPOP before late same-queue acquisition");

        Promise<Boolean> lateAcquisition = Promise.promise();
        CountDownLatch acquisitionStarted = new CountDownLatch(1);
        when(redisService.setNxPx(eq("{consumers}:" + QUEUE), eq(CONSUMER_ID), eq(true), anyLong()))
                .thenAnswer(invocation -> {
                    acquisitionStarted.countDown();
                    return lateAcquisition.future();
                });
        onContext(() -> registry.registerQueue(QUEUE));
        await(acquisitionStarted, "same-queue acquisition before shutdown deadline");

        Future<Void> stop = startStopAndWaitForEventLoopBarrier(new ShutdownDeadline(vertx, 150));
        awaitFuture(stop, "shutdown deadline while same-queue acquisition and LPOP are held");

        assertTrue(stop.failed());
        assertTrue(stop.cause() instanceof ShutdownDeadline.ShutdownTimeoutException);
        onContext(() -> lateAcquisition.complete(true));
        eventLoopBarrier();

        assertFalse("late acquisition must not settle the original uncertain LPOP", heldDequeue.future().isComplete());
        assertTrue("the uncertain queue remains tracked", registry.getQueueConsumerRunner().getUnresolvedQueueNames().contains(QUEUE));
        verify(redisService, times(1)).removeHeadIfUnchanged(anyString(), anyList(), any());
        verifyNoOwnershipRelease();
    }

    @Test
    public void heartbeatBatchAdmissionClosesWhenRegistryStopExpires() throws Exception {
        heartbeatBatchAdmission.set(null);
        AtomicReference<Future<Void>> heartbeat = new AtomicReference<>();
        onContext(() -> heartbeat.set(registry.updateConsumerIdAndRemoveExpired(CONSUMER_ID, 4_000)));

        BooleanSupplier admission = heartbeatBatchAdmission.get();
        assertNotNull("heartbeat batch must receive the registry admission guard", admission);
        assertTrue(heartbeat.get().succeeded());

        Future<Void> stop = startStopAndWaitForEventLoopBarrier(new ShutdownDeadline(vertx, 150));
        awaitFuture(stop, "registry stop deadline while processor reply is held");

        assertTrue(stop.failed());
        assertFalse("heartbeat batches must be denied after registry deadline expiry", admission.getAsBoolean());
    }

    @Test
    public void heldConditionalReleaseTimesOutAndLateResultCannotChangeShutdownResult() throws Exception {
        prepareQueueForStop();
        heldRelease = Promise.promise();
        when(redisService.releaseOwnership(anyString(), eq(CONSUMER_ID))).thenAnswer(invocation -> {
            deleteStarted.countDown();
            return heldRelease.future();
        });

        Future<Void> stop = startStopAndWaitForEventLoopBarrier(new ShutdownDeadline(vertx, 150));
        await(deleteStarted, "conditional ownership release before deadline");
        awaitFuture(stop, "shutdown deadline while conditional release is held");

        assertTrue(stop.failed());
        assertTrue(stop.cause() instanceof ShutdownDeadline.ShutdownTimeoutException);
        assertTrue("ownership remains locally tracked until original release result arrives",
                registry.getQueueConsumerRunner().getMyQueues().containsKey(QUEUE));
        verifyOwnershipReleaseOnce();

        onContext(() -> heldRelease.complete(true));
        eventLoopBarrier();
        assertTrue("late cleanup cannot turn timeout into success", stop.failed());
        verifyOwnershipReleaseOnce();
    }

    @Test
    public void stopWaitsForHeldOwnershipDeleteAndRepeatedCallsShareOneRelease() throws Exception {
        prepareQueueForStop();
        heldRelease = Promise.promise();
        when(redisService.releaseOwnership(anyString(), eq(CONSUMER_ID))).thenAnswer(invocation -> {
            deleteStarted.countDown();
            return heldRelease.future();
        });

        Future<Void> stop = startStopAndWaitForEventLoopBarrier();
        await(deleteStarted, "held ownership delete");
        assertFalse("stop must await the original delete future", stop.isComplete());
        assertTrue("ownership must remain tracked until delete succeeds",
                registry.getQueueConsumerRunner().getMyQueues().containsKey(QUEUE));
        assertSame("repeated stop must return the cached future", stop, stopAgain());
        verifyOwnershipReleaseOnce();

        onContext(() -> heldRelease.complete(true));
        awaitFuture(stop, "held ownership delete completion");
        assertTrue("shutdown should succeed after delete settles", stop.succeeded());
        verifyOwnershipReleaseOnce();
        assertFalse(registry.getQueueConsumerRunner().getMyQueues().containsKey(QUEUE));
    }

    @Test
    public void failedOwnershipDeleteFailsStopAndRetainsLocalOwnership() throws Exception {
        prepareQueueForStop();
        heldRelease = Promise.promise();
        when(redisService.releaseOwnership(anyString(), eq(CONSUMER_ID))).thenAnswer(invocation -> {
            deleteStarted.countDown();
            return heldRelease.future();
        });

        Future<Void> stop = startStopAndWaitForEventLoopBarrier();
        await(deleteStarted, "held ownership delete before failure");
        onContext(() -> heldRelease.fail("delete failed"));
        awaitFuture(stop, "shutdown failure after delete error");

        assertTrue("delete failure must fail shutdown", stop.failed());
        assertTrue("local ownership must remain tracked after failed release",
                registry.getQueueConsumerRunner().getMyQueues().containsKey(QUEUE));
        verifyOwnershipReleaseOnce();
    }

    @Test
    public void idleReleaseAbandonsPendingAcquisitionWhenStopBegins() throws Exception {
        prepareQueueForStop();
        heldRegistrationRefresh = Promise.promise();
        CountDownLatch registrationRefreshStarted = new CountDownLatch(1);
        Response ownerResponse = response(CONSUMER_ID);
        AtomicInteger refreshCalls = new AtomicInteger();
        when(redisService.refreshOwnershipAndGet(anyString(), eq(CONSUMER_ID), anyLong(), any())).thenAnswer(invocation -> {
            if (refreshCalls.getAndIncrement() == 0) {
                registrationRefreshStarted.countDown();
                return heldRegistrationRefresh.future();
            }
            return Future.succeededFuture(ownerResponse);
        });

        AtomicReference<Future<Void>> acquisition = new AtomicReference<>();
        onContext(() -> acquisition.set(registry.getQueueConsumerRunner().consume(QUEUE)));
        await(registrationRefreshStarted, "preexisting queue acquisition");
        Future<Void> idleRelease = startIdleUnregistration();
        Future<Void> stop = startStopAndWaitForEventLoopBarrier();
        assertFalse("stop must wait for the accepted acquisition and idle cleanup", stop.isComplete());
        verifyNoOwnershipRelease();

        onContext(() -> heldRegistrationRefresh.complete(ownerResponse));
        awaitFuture(acquisition.get(), "preexisting acquisition observes shutdown");
        awaitFuture(idleRelease, "idle cleanup abandons before release commit");
        awaitFuture(stop, "shutdown release after idle cleanup abandons");

        assertTrue("shutdown should release ownership after the idle cleanup yields", stop.succeeded());
        verifyOwnershipReleaseOnce();
        verify(redisService, times(1)).lindex(QUEUE_KEY, "0");
        assertFalse(registry.getQueueConsumerRunner().getMyQueues().containsKey(QUEUE));
    }

    @Test
    public void idleReleaseHeldDeleteBlocksLocalConsumeAndStopWaitsWithoutDeletingTwice() throws Exception {
        prepareQueueForStop();
        heldRelease = Promise.promise();
        when(redisService.releaseOwnership(anyString(), eq(CONSUMER_ID))).thenAnswer(invocation -> {
            deleteStarted.countDown();
            return heldRelease.future();
        });

        Future<Void> idleRelease = startIdleUnregistration();
        await(deleteStarted, "idle cleanup committed delete");

        AtomicReference<Future<Void>> blockedConsume = new AtomicReference<>();
        onContext(() -> blockedConsume.set(registry.getQueueConsumerRunner().consume(QUEUE)));
        awaitFuture(blockedConsume.get(), "local consume rejected during idle release");
        verify(redisService, times(1)).lindex(QUEUE_KEY, "0");
        assertEquals("idle release must prevent another local processor dispatch", 1, processorDispatchCount.get());

        Future<Void> stop = startStopAndWaitForEventLoopBarrier();
        assertFalse("stop must wait for the original committed delete", stop.isComplete());
        verifyOwnershipReleaseOnce();
        assertTrue("ownership remains local while the committed delete is pending",
                registry.getQueueConsumerRunner().getMyQueues().containsKey(QUEUE));

        onContext(() -> heldRelease.complete(true));
        awaitFuture(idleRelease, "original idle delete completion");
        awaitFuture(stop, "stop after original idle delete completion");

        assertTrue("stop should complete after the original delete settles", stop.succeeded());
        verifyOwnershipReleaseOnce();
        assertFalse(registry.getQueueConsumerRunner().getMyQueues().containsKey(QUEUE));
    }

    @Test
    public void stopWaitsForOutstandingDequeueBeforeReleasingAndDoesNotDispatchBacklog() throws Exception {
        queueLengthAfterDequeue = 1;
        onContext(this::replyToProcessorIfNeeded);
        await(dequeueStarted, "held dequeue after processor success");

        Future<Void> stop = startStopAndWaitForEventLoopBarrier();
        assertShutdownStillOwnsInFlightQueue(stop);
        verifyNoOwnershipRelease();

        onContext(() -> heldDequeue.complete());
        awaitFuture(stop, "shutdown after dequeue completes");
        assertTrue("shutdown should succeed after the dequeue settles", stop.succeeded());
        eventLoopBarrier();

        assertFalse("queue ownership should be released after draining",
                registry.getQueueConsumerRunner().getMyQueues().containsKey(QUEUE));
        verifyOwnershipReleaseOnce();
        verify(redisService, times(1)).lindex(QUEUE_KEY, "0");
        verify(redisService, never()).llen(QUEUE_KEY);
        assertEquals("backlog must not be dispatched after shutdown starts", 1, processorDispatchCount.get());
    }

    @Test
    public void stopWaitsForAcceptedPreparationReadAndDoesNotDispatchItsLateResult() throws Exception {
        prepareQueueForStop();
        assertEquals(QueueState.READY, registry.getQueueConsumerRunner().getMyQueues().get(QUEUE).getState());

        Promise<Response> heldPreparationRead = Promise.promise();
        CountDownLatch preparationReadStarted = new CountDownLatch(1);
        when(redisService.lindex(QUEUE_KEY, "0")).thenAnswer(invocation -> {
            preparationReadStarted.countDown();
            return heldPreparationRead.future();
        });
        AtomicReference<Future<Void>> preparation = new AtomicReference<>();
        try {
            onContext(() -> preparation.set(registry.getQueueConsumerRunner().consume(QUEUE)));
            await(preparationReadStarted, "accepted preparation read");

            Future<Void> stop = startStopAndWaitForEventLoopBarrier();
            assertFalse("stop must await the accepted preparation read", stop.isComplete());
            assertTrue("queue ownership remains while preparation is pending",
                    registry.getQueueConsumerRunner().getMyQueues().containsKey(QUEUE));
            verifyNoOwnershipRelease();

            onContext(() -> heldPreparationRead.complete(response("late payload")));
            eventLoopBarrier();
            awaitFuture(preparation.get(), "preparation read settled during shutdown");
            awaitFuture(stop, "shutdown after accepted preparation read settles");

            assertTrue("shutdown should release ownership after preparation settles", stop.succeeded());
            assertEquals("the late preparation result must not dispatch another processor request",
                    1, processorDispatchCount.get());
            verify(redisService, times(2)).lindex(QUEUE_KEY, "0");
            verifyOwnershipReleaseOnce();
            assertFalse(registry.getQueueConsumerRunner().getMyQueues().containsKey(QUEUE));
        } finally {
            if (!heldPreparationRead.future().isComplete()) {
                onContext(() -> heldPreparationRead.tryComplete(response("late payload")));
            }
        }
    }

    private void assertShutdownStillOwnsInFlightQueue(Future<Void> stop) {
        assertFalse("stop must remain pending while the in-flight operation is held", stop.isComplete());
        assertTrue("the same queue owner must remain registered until its work drains",
                registry.getQueueConsumerRunner().getMyQueues().containsKey(QUEUE));
    }

    private void verifyNoOwnershipRelease() {
        verify(redisService, never()).releaseOwnership(anyString(), anyString());
        verify(redisService, never()).del(anyList());
    }

    private void verifyOwnershipReleaseOnce() {
        verify(redisService, times(1)).releaseOwnership(eq("{consumers}:" + QUEUE), eq(CONSUMER_ID));
        verify(redisService, never()).del(anyList());
    }

    /**
     * Invoke stop on the queue owner's Vert.x context, then queue a worker-pool sentinel and an
     * event-loop turn. The single worker ensures any blocking task stop already submitted has run
     * before the sentinel; the checkpoint does not depend on entering the Redis release path.
     */
    private Future<Void> startStopAndWaitForEventLoopBarrier() throws Exception {
        return startStopAndWaitForEventLoopBarrier(null);
    }

    private Future<Void> startStopAndWaitForEventLoopBarrier(ShutdownDeadline deadline) throws Exception {
        AtomicReference<Future<Void>> stop = new AtomicReference<>();
        CountDownLatch barrier = new CountDownLatch(1);
        ownerContext.runOnContext(ignored -> {
            stop.set(deadline == null ? registry.stop() : registry.stop(deadline));
            vertx.executeBlocking(() -> null, true, result ->
                    ownerContext.runOnContext(event -> barrier.countDown()));
        });
        await(barrier, "event-loop checkpoint after stop invocation");
        return stop.get();
    }

    private Future<Void> stopAgain() throws Exception {
        AtomicReference<Future<Void>> stop = new AtomicReference<>();
        onContext(() -> stop.set(registry.stop()));
        return stop.get();
    }

    private void prepareQueueForStop() throws Exception {
        queueLengthAfterDequeue = 0;
        onContext(this::replyToProcessorIfNeeded);
        await(dequeueStarted, "initial dequeue before ownership-release test");
        onContext(() -> heldDequeue.complete());
        eventLoopBarrier();
    }

    private Future<Void> startIdleUnregistration() throws Exception {
        QueueProcessingState expectedState = registry.getQueueConsumerRunner().getMyQueues().get(QUEUE);
        assertNotNull("queue must be locally owned before idle release", expectedState);
        AtomicReference<Future<Void>> idleRelease = new AtomicReference<>();
        onContext(() -> idleRelease.set(registry.unregisterQueue(QUEUE, expectedState, true)));
        return idleRelease.get();
    }

    private void assertMalformedProcessorReplySettlesShutdown(boolean nullBody) throws Exception {
        Future<Void> stop = startStopAndWaitForEventLoopBarrier();
        assertShutdownStillOwnsInFlightQueue(stop);

        onContext(() -> {
            if (processorReplySent.compareAndSet(false, true)) {
                if (nullBody) {
                    processorRequest.get().reply((JsonObject) null);
                } else {
                    processorRequest.get().reply(new JsonObject().put("message", "missing status"));
                }
            }
        });
        awaitFuture(stop, "shutdown after malformed processor reply");

        assertTrue("malformed reply is a settled failed attempt, not a drain hang", stop.succeeded());
        verify(redisService, never()).removeHeadIfUnchanged(anyString(), anyList(), any());
        verify(redisService, times(1)).lindex(QUEUE_KEY, "0");
        assertEquals("malformed reply must not be retried after shutdown starts", 1, processorDispatchCount.get());
        verifyOwnershipReleaseOnce();
    }

    private void onContext(Runnable task) throws Exception {
        CountDownLatch done = new CountDownLatch(1);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        ownerContext.runOnContext(ignored -> {
            try {
                task.run();
            } catch (Throwable throwable) {
                failure.set(throwable);
            } finally {
                done.countDown();
            }
        });
        await(done, "event-loop task");
        if (failure.get() != null) {
            if (failure.get() instanceof Error) {
                throw (Error) failure.get();
            }
            if (failure.get() instanceof RuntimeException) {
                throw (RuntimeException) failure.get();
            }
            throw new AssertionError("event-loop task failed", failure.get());
        }
    }

    private void eventLoopBarrier() throws Exception {
        CountDownLatch barrier = new CountDownLatch(1);
        ownerContext.runOnContext(ignored -> barrier.countDown());
        await(barrier, "event-loop barrier");
    }

    private void replyToProcessorIfNeeded() {
        Message<JsonObject> request = processorRequest.get();
        if (request != null && processorReplySent.compareAndSet(false, true)) {
            request.reply(new JsonObject().put("status", "ok"));
        }
    }

    private static void awaitFuture(Future<?> future, String description) throws Exception {
        CountDownLatch completed = new CountDownLatch(1);
        future.onComplete(ignored -> completed.countDown());
        await(completed, description);
    }

    private static void await(CountDownLatch latch, String description) throws InterruptedException {
        assertTrue("Timed out waiting for " + description, latch.await(WAIT_SECONDS, TimeUnit.SECONDS));
    }

    private static Response response(String value) {
        Response response = mock(Response.class);
        when(response.toString()).thenReturn(value);
        try {
            long numericValue = Long.parseLong(value);
            int integerValue = Integer.parseInt(value);
            when(response.toLong()).thenReturn(numericValue);
            when(response.toInteger()).thenReturn(integerValue);
        } catch (NumberFormatException ignored) {
            // String-valued Redis responses are only inspected through toString().
        }
        return response;
    }
}
