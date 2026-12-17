package org.swisspush.redisques.queue;

import io.vertx.core.AsyncResult;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.eventbus.EventBus;
import io.vertx.core.eventbus.Message;
import io.vertx.core.json.JsonObject;
import io.vertx.redis.client.Response;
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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.BooleanSupplier;
import static org.junit.Assert.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.swisspush.redisques.exception.RedisQuesExceptionFactory.newWastefulExceptionFactory;

public class QueueConsumerRunnerFailureTest {
    private static final String QUEUE = "failure-queue";
    private static final String QUEUE_KEY = "queues:" + QUEUE;
    private static final String CONSUMER_ID = "consumer-id";
    private static final String NOTIFY_ADDRESS = "notify-consumer";
    private static final String FAILURE_MESSAGE = "Redis waiting queue is full";

    private Vertx vertx;
    private EventBus eventBus;
    private RedisService redisService;
    private QueueMetrics metrics;
    private QueueStatsService queueStatsService;
    private QueueStatisticsCollector statisticsCollector;
    private QueueConfigurationProvider queueConfigurationProvider;
    private RedisquesConfigurationProvider configurationProvider;
    private QueueConsumerRunner runner;
    private Handler<Long> retryHandler;

    @Before
    public void setUp() {
        vertx = mock(Vertx.class);
        eventBus = mock(EventBus.class);
        redisService = mock(RedisService.class);
        metrics = mock(QueueMetrics.class);
        queueStatsService = mock(QueueStatsService.class);
        statisticsCollector = mock(QueueStatisticsCollector.class);
        queueConfigurationProvider = mock(QueueConfigurationProvider.class);
        KeyspaceHelper keyspaceHelper = mock(KeyspaceHelper.class);
        configurationProvider = mock(RedisquesConfigurationProvider.class);
        RedisquesConfiguration configuration = mock(RedisquesConfiguration.class);

        when(configurationProvider.configuration()).thenReturn(configuration);
        when(configuration.getRefreshPeriod()).thenReturn(2);
        when(configuration.getConsumerLockMultiplier()).thenReturn(2);
        when(keyspaceHelper.getVerticleUid()).thenReturn(CONSUMER_ID);
        when(keyspaceHelper.getQueuesPrefix()).thenReturn("queues:");
        when(keyspaceHelper.getConsumersPrefix()).thenReturn("consumers:");
        when(keyspaceHelper.getLocksKey()).thenReturn("locks");
        when(keyspaceHelper.getVerticleNotifyConsumerKey()).thenReturn(NOTIFY_ADDRESS);
        when(vertx.eventBus()).thenReturn(eventBus);
        when(vertx.setTimer(anyLong(), any())).thenAnswer(invocation -> {
            retryHandler = invocation.getArgument(1);
            return 1L;
        });
        Response consumer = stringResponse(CONSUMER_ID);
        when(redisService.batch(anyList())).thenReturn(
                Future.succeededFuture(Arrays.asList(null, consumer)));
        when(redisService.refreshOwnershipAndGet(anyString(), eq(CONSUMER_ID), anyLong(), any())).thenReturn(Future.succeededFuture(consumer));
        when(redisService.hexists("locks", QUEUE)).thenReturn(Future.succeededFuture());
        when(statisticsCollector.queueMessageFailed(QUEUE)).thenReturn(1L);
        when(eventBus.request(NOTIFY_ADDRESS, QUEUE)).thenReturn(Future.succeededFuture());

        runner = new QueueConsumerRunner(vertx, redisService, metrics, queueStatsService, keyspaceHelper,
                configurationProvider, newWastefulExceptionFactory(), statisticsCollector,
                queueConfigurationProvider, mock(MessageConsumerManager.class));
        runner.setMyQueuesState(QUEUE, QueueState.READY);
    }

    @Test
    public void consumeCompletesWhenRegistrationRefreshFails() {
        when(redisService.refreshOwnershipAndGet(anyString(), eq(CONSUMER_ID), anyLong(), any())).thenReturn(Future.failedFuture(FAILURE_MESSAGE));

        assertRegistrationFailureCompletes();
    }

    @Test
    public void consumeRenotifiesWhenOwnershipKeyIsMissing() {
        when(redisService.refreshOwnershipAndGet(anyString(), eq(CONSUMER_ID), anyLong(), any())).thenReturn(Future.succeededFuture());

        assertCompletedSuccessfully(runner.consume(QUEUE));

        assertNull(state());
        verify(eventBus).request(NOTIFY_ADDRESS, QUEUE);
        verify(queueStatsService).dequeueStatisticRemoveFromLocal(QUEUE);
        verify(redisService, never()).hexists(anyString(), anyString());
    }

    @Test
    public void consumeRenotifiesWhenOwnershipMovesToAnotherConsumer() {
        Response otherConsumer = stringResponse("another-consumer");
        when(redisService.refreshOwnershipAndGet(anyString(), eq(CONSUMER_ID), anyLong(), any())).thenReturn(Future.succeededFuture(otherConsumer));

        assertCompletedSuccessfully(runner.consume(QUEUE));

        assertNull(state());
        verify(eventBus).request(NOTIFY_ADDRESS, QUEUE);
        verify(queueStatsService).dequeueStatisticRemoveFromLocal(QUEUE);
        verify(redisService, never()).hexists(anyString(), anyString());
    }

    @Test
    public void consumeOnLockedQueueRefreshesItemCountFromRedis() {
        mockLockedQueue();
        Response length = mock(Response.class);
        when(length.toInteger()).thenReturn(0);
        when(redisService.llen(QUEUE_KEY)).thenReturn(Future.succeededFuture(length));
        state().setQueueItemSize(5);

        assertCompletedSuccessfully(runner.consume(QUEUE));

        assertEquals(QueueState.READY, state().getState());
        assertEquals(0L, state().getQueueItemSizeCounter());
        verify(redisService, never()).lindex(anyString(), anyString());
        verify(redisService, never()).removeHeadIfUnchanged(anyString(), anyList(), any());
    }

    /**
     * A locked consume must replace a stale count with Redis LLEN without reading or removing items.
     * This protects the non-empty queue count used by the HTTP monitor in issue #440.
     */
    @Test
    public void consumeOnLockedQueueRefreshesNonzeroItemCountFromRedis() {
        mockLockedQueue();
        state().setQueueItemSize(2);
        Response length = integerResponse(5);
        when(redisService.llen(QUEUE_KEY)).thenReturn(Future.succeededFuture(length));

        assertCompletedSuccessfully(runner.consume(QUEUE));

        assertEquals(QueueState.READY, state().getState());
        assertEquals(5L, state().getQueueItemSizeCounter());
        verify(redisService, never()).lindex(anyString(), anyString());
        verify(redisService, never()).removeHeadIfUnchanged(anyString(), anyList(), any());
    }

    @Test
    public void consumeOnLockedQueueKeepsRecordedItemCountWhenSizeLookupFails() {
        mockLockedQueue();
        when(redisService.llen(QUEUE_KEY)).thenReturn(Future.failedFuture(FAILURE_MESSAGE));
        state().setQueueItemSize(5);

        assertCompletedSuccessfully(runner.consume(QUEUE));

        assertEquals(QueueState.READY, state().getState());
        assertEquals(5L, state().getQueueItemSizeCounter());
        verify(redisService, never()).removeHeadIfUnchanged(anyString(), anyList(), any());
    }

    @Test
    public void staleLockedQueueSizeReplyDoesNotRecreateRemovedQueue() {
        mockLockedQueue();
        Promise<Response> pendingSize = Promise.promise();
        when(redisService.llen(QUEUE_KEY)).thenReturn(pendingSize.future());

        Future<Void> consume = runner.consume(QUEUE);
        assertFalse(consume.isComplete());
        runner.getMyQueues().remove(QUEUE);
        pendingSize.complete(integerResponse(7));

        assertCompletedSuccessfully(consume);
        assertFalse("stale LLEN reply must not recreate a queue this runner no longer owns",
                runner.getMyQueues().containsKey(QUEUE));
    }

    @Test
    public void staleLockedQueueSizeReplyDoesNotChangeReplacementConsumingState() {
        Response locked = mock(Response.class);
        when(locked.toInteger()).thenReturn(1);
        // first consume sees the lock, the replacement consume does not
        when(redisService.hexists("locks", QUEUE)).thenReturn(
                Future.succeededFuture(locked), Future.succeededFuture());
        Promise<Response> pendingSize = Promise.promise();
        when(redisService.llen(QUEUE_KEY)).thenReturn(pendingSize.future());
        Promise<Response> pendingRead = Promise.promise();
        when(redisService.lindex(QUEUE_KEY, "0")).thenReturn(pendingRead.future());

        Future<Void> staleConsume = runner.consume(QUEUE);
        assertFalse(staleConsume.isComplete());

        // Lose ownership, then mirror registerQueue: mark READY and start consuming again.
        runner.getMyQueues().remove(QUEUE);
        runner.setMyQueuesState(QUEUE, QueueState.READY);
        Future<Void> replacementConsume = runner.consume(QUEUE);
        assertFalse(replacementConsume.isComplete());
        QueueProcessingState replacementState = state();
        assertEquals(QueueState.CONSUMING, replacementState.getState());
        verify(redisService, times(1)).lindex(QUEUE_KEY, "0");

        pendingSize.complete(integerResponse(7));

        assertCompletedSuccessfully(staleConsume);
        assertSame("stale LLEN reply must not replace the state of the newer consume", replacementState, state());
        assertEquals(QueueState.CONSUMING, state().getState());
        assertEquals("stale LLEN reply must not write its count into the newer state",
                0L, state().getQueueItemSizeCounter());
        assertFalse(replacementConsume.isComplete());

        // the protection against overlapping reads must still hold
        runner.consume(QUEUE);
        verify(redisService, times(1)).lindex(QUEUE_KEY, "0");
    }

    /**
     * An old empty-read reply must not clear the count or reset a replacement consume to READY.
     * The replacement must stay CONSUMING to prevent overlapping reads.
     */
    @Test
    public void delayedEmptyReadDoesNotResetReplacementConsumingState() {
        Promise<Response> oldRead = Promise.promise();
        Promise<Response> replacementRead = Promise.promise();
        when(redisService.lindex(QUEUE_KEY, "0")).thenReturn(oldRead.future(), replacementRead.future());

        Future<Void> oldConsume = runner.consume(QUEUE);
        // Model ownership loss and re-registration while the old read still waits for Redis.
        runner.getMyQueues().remove(QUEUE);
        runner.setMyQueuesState(QUEUE, QueueState.READY);
        Future<Void> replacementConsume = runner.consume(QUEUE);
        QueueProcessingState replacementState = state();
        replacementState.setQueueItemSize(9);
        assertFalse(replacementConsume.isComplete());
        assertEquals(QueueState.CONSUMING, replacementState.getState());

        // Return "empty" for the old read while the replacement read remains pending.
        oldRead.complete();

        assertCompletedSuccessfully(oldConsume);
        assertSame(replacementState, state());
        assertEquals(QueueState.CONSUMING, state().getState());
        assertEquals(9L, state().getQueueItemSizeCounter());
        assertFalse(replacementConsume.isComplete());
        // A stale reply must not make another consume request start a third read.
        runner.consume(QUEUE);
        verify(redisService, times(2)).lindex(QUEUE_KEY, "0");
    }

    /**
     * A failed late LLEN reply must finish its consume without recreating a removed local queue.
     * Error handling must not restore state for a queue this runner no longer owns.
     */
    @Test
    public void failedLockedQueueSizeReplyDoesNotRecreateRemovedQueue() {
        mockLockedQueue();
        Promise<Response> pendingSize = Promise.promise();
        when(redisService.llen(QUEUE_KEY)).thenReturn(pendingSize.future());

        Future<Void> consume = runner.consume(QUEUE);
        assertFalse(consume.isComplete());
        runner.getMyQueues().remove(QUEUE);
        pendingSize.fail(FAILURE_MESSAGE);

        assertCompletedSuccessfully(consume);
        assertFalse("failed stale LLEN reply must not recreate a removed queue",
                runner.getMyQueues().containsKey(QUEUE));
        verify(redisService, never()).lindex(anyString(), anyString());
        verify(redisService, never()).removeHeadIfUnchanged(anyString(), anyList(), any());
    }

    /**
     * A failed old LLEN request must leave a newer consume's identity, count, and state unchanged.
     * The failure path needs the same protection against overlapping reads as the successful reply path.
     */
    @Test
    public void failedLockedQueueSizeReplyDoesNotChangeReplacementConsumingState() {
        Response locked = mock(Response.class);
        when(locked.toInteger()).thenReturn(1);
        when(redisService.hexists("locks", QUEUE)).thenReturn(
                Future.succeededFuture(locked), Future.succeededFuture());
        Promise<Response> pendingSize = Promise.promise();
        when(redisService.llen(QUEUE_KEY)).thenReturn(pendingSize.future());
        Promise<Response> pendingRead = Promise.promise();
        when(redisService.lindex(QUEUE_KEY, "0")).thenReturn(pendingRead.future());

        Future<Void> staleConsume = runner.consume(QUEUE);
        // Start a replacement read before the old size request fails.
        runner.getMyQueues().remove(QUEUE);
        runner.setMyQueuesState(QUEUE, QueueState.READY);
        Future<Void> replacementConsume = runner.consume(QUEUE);
        QueueProcessingState replacementState = state();
        replacementState.setQueueItemSize(9);
        assertFalse(replacementConsume.isComplete());

        pendingSize.fail(FAILURE_MESSAGE);

        assertCompletedSuccessfully(staleConsume);
        assertSame(replacementState, state());
        assertEquals(QueueState.CONSUMING, state().getState());
        assertEquals(9L, state().getQueueItemSizeCounter());
        assertFalse(replacementConsume.isComplete());
        runner.consume(QUEUE);
        verify(redisService, times(1)).lindex(QUEUE_KEY, "0");
        verify(redisService, never()).removeHeadIfUnchanged(anyString(), anyList(), any());
    }

    private void mockLockedQueue() {
        Response locked = mock(Response.class);
        when(locked.toInteger()).thenReturn(1);
        when(redisService.hexists("locks", QUEUE)).thenReturn(Future.succeededFuture(locked));
    }

    @Test
    public void consumeCompletesWhenLocallyOwnedQueueIsEmpty() {
        when(redisService.lindex(QUEUE_KEY, "0")).thenReturn(Future.succeededFuture());

        assertCompletedSuccessfully(runner.consume(QUEUE));

        assertEquals(QueueState.READY, state().getState());
        assertTrue(state().getLastRegisterRefreshedMillis() > 0);
        verify(metrics).perQueueMetricsRefresh(QUEUE);
        verify(queueStatsService).dequeueStatisticMarkedForRemoval(QUEUE);
        verify(eventBus, never()).request(NOTIFY_ADDRESS, QUEUE);
        verify(redisService).hexists("locks", QUEUE);
        verify(vertx, never()).setTimer(anyLong(), any());
    }

    @Test
    public void consumeOnEmptyQueueResetsRecordedItemCount() {
        when(redisService.lindex(QUEUE_KEY, "0")).thenReturn(Future.succeededFuture());
        state().setQueueItemSize(5);

        assertCompletedSuccessfully(runner.consume(QUEUE));

        assertEquals(QueueState.READY, state().getState());
        assertEquals("an empty queue must not keep a stale item count", 0L, state().getQueueItemSizeCounter());
    }

    @Test
    public void singleItemReadFailureSchedulesRetryAndQueueCanBeConsumedAgain() {
        when(redisService.lindex(QUEUE_KEY, "0")).thenReturn(
                Future.failedFuture(FAILURE_MESSAGE), Future.succeededFuture());

        assertCompletedSuccessfully(runner.consume(QUEUE));

        assertRetryScheduled(2000L);
        verifyNoInteractions(eventBus);
        retryHandler.handle(1L);

        assertEquals(QueueState.READY, state().getState());
        verify(eventBus).request(NOTIFY_ADDRESS, QUEUE);
        verify(queueStatsService).dequeueStatisticSetNextDequeueDueTimestamp(
                eq(QUEUE), anyLong(), eq("readQueue failed: " + FAILURE_MESSAGE));

        assertCompletedSuccessfully(runner.consume(QUEUE));

        verify(redisService, times(2)).lindex(QUEUE_KEY, "0");
        verify(statisticsCollector).queueMessageFailed(QUEUE);
        verify(queueStatsService).dequeueStatisticMarkedForRemoval(QUEUE);
        assertEquals(QueueState.READY, state().getState());
    }

    @Test
    public void readFailureUsesConfiguredRetryInterval() {
        when(queueConfigurationProvider.findRetryIntervalConfig(QUEUE)).thenReturn(List.of(3, 7));
        when(redisService.lindex(QUEUE_KEY, "0")).thenReturn(Future.failedFuture(FAILURE_MESSAGE));

        assertCompletedSuccessfully(runner.consume(QUEUE));

        assertRetryScheduled(3000L);
        verify(statisticsCollector).setQueueSlowDownTime(QUEUE, 3);
    }

    @Test
    public void consumeDuringRetryDelayDoesNotReadOrScheduleAnotherRetry() {
        when(redisService.lindex(QUEUE_KEY, "0")).thenReturn(Future.failedFuture(FAILURE_MESSAGE));

        assertCompletedSuccessfully(runner.consume(QUEUE));
        assertCompletedSuccessfully(runner.consume(QUEUE));

        assertRetryScheduled(2000L);
        verify(redisService).lindex(QUEUE_KEY, "0");
        verify(vertx, times(1)).setTimer(anyLong(), any());
        verifyNoInteractions(eventBus);
    }

    @Test
    public void previouslyScheduledRetryCannotReadOrNotifyAfterDrainStarts() {
        when(redisService.lindex(QUEUE_KEY, "0")).thenReturn(Future.failedFuture(FAILURE_MESSAGE));

        assertCompletedSuccessfully(runner.consume(QUEUE));
        assertRetryScheduled(2000L);
        Handler<Long> previouslyScheduledRetry = retryHandler;

        assertCompletedSuccessfully(runner.stopAcceptingAndDrain());
        verify(vertx).cancelTimer(1L);
        previouslyScheduledRetry.handle(1L);

        assertNotNull(state());
        assertEquals(QueueState.READY, state().getState());
        verify(redisService, times(1)).lindex(QUEUE_KEY, "0");
        verify(eventBus, never()).request(NOTIFY_ADDRESS, QUEUE);
    }

    /**
     * Draining must wait for an accepted locked consume, but reject new dispatch requests.
     * A pending LLEN reply must settle the drain and preserve the refreshed count in READY.
     */
    @Test
    public void drainWaitsForPendingLockedQueueSizeRefreshAndRejectsNewDispatch() {
        mockLockedQueue();
        Promise<Response> pendingSize = Promise.promise();
        when(redisService.llen(QUEUE_KEY)).thenReturn(pendingSize.future());

        Future<Void> consume = runner.consume(QUEUE);
        Future<Void> drain = runner.stopAcceptingAndDrain();
        assertFalse(consume.isComplete());
        assertFalse(drain.isComplete());
        // The rejected consume completes without issuing another Redis size request.
        assertCompletedSuccessfully(runner.consume(QUEUE));
        verify(redisService, times(1)).llen(QUEUE_KEY);

        pendingSize.complete(integerResponse(5));

        assertCompletedSuccessfully(consume);
        assertCompletedSuccessfully(drain);
        assertEquals(QueueState.READY, state().getState());
        assertEquals(5L, state().getQueueItemSizeCounter());
        verify(redisService, never()).lindex(anyString(), anyString());
        verify(redisService, never()).removeHeadIfUnchanged(anyString(), anyList(), any());
    }

    /**
     * Deadline expiry fails the drain and blocks new work, even while a size request remains pending.
     * Its later reply completes the accepted consume, but the deadline policy prevents a READY reset.
     */
    @Test
    public void expiredDeadlineSettlesPendingLockedQueueSizeWithoutReplacingState() {
        mockLockedQueue();
        Promise<Response> pendingSize = Promise.promise();
        when(redisService.llen(QUEUE_KEY)).thenReturn(pendingSize.future());

        Future<Void> consume = runner.consume(QUEUE);
        QueueProcessingState consumingState = state();
        // Use a deadline already in the past so expiry does not depend on sleeping or a real timer.
        long startTime = System.nanoTime() - 10_000_000L;
        ShutdownDeadline deadline = new ShutdownDeadline(vertx, 1, startTime, false);
        Future<Void> drain = runner.stopAcceptingAndDrain(deadline);
        deadline.startTimer();

        assertTrue(drain.isComplete());
        assertTrue(drain.failed());
        assertTrue(drain.cause() instanceof ShutdownDeadline.ShutdownTimeoutException);
        assertCompletedSuccessfully(runner.consume(QUEUE));
        assertFalse(consume.isComplete());

        pendingSize.complete(integerResponse(5));

        assertCompletedSuccessfully(consume);
        assertSame(consumingState, state());
        // The existing deadline guard keeps the state CONSUMING; stopping already prevents new dispatch.
        assertEquals(QueueState.CONSUMING, state().getState());
        assertEquals(5L, state().getQueueItemSizeCounter());
        verify(redisService, times(1)).llen(QUEUE_KEY);
        verify(redisService, never()).lindex(anyString(), anyString());
        verify(redisService, never()).removeHeadIfUnchanged(anyString(), anyList(), any());
    }

    @Test
    public void repeatedReadFailuresIncreaseRetryInterval() {
        when(queueConfigurationProvider.findRetryIntervalConfig(QUEUE)).thenReturn(List.of(3, 7));
        when(statisticsCollector.queueMessageFailed(QUEUE)).thenReturn(1L, 2L);
        when(redisService.lindex(QUEUE_KEY, "0")).thenReturn(Future.failedFuture(FAILURE_MESSAGE));

        assertCompletedSuccessfully(runner.consume(QUEUE));
        assertRetryScheduled(3000L);
        retryHandler.handle(1L);
        assertEquals(QueueState.READY, state().getState());

        assertCompletedSuccessfully(runner.consume(QUEUE));

        assertEquals(QueueState.CONSUMING, state().getState());
        verify(vertx).setTimer(eq(7000L), any());
        verify(statisticsCollector, times(2)).queueMessageFailed(QUEUE);
        verify(statisticsCollector).setQueueSlowDownTime(QUEUE, 7);
        retryHandler.handle(1L);
        assertEquals(QueueState.READY, state().getState());
    }

    @Test
    public void batchReadFailureSchedulesRetry() {
        configureBatch(0);
        when(redisService.lrange(QUEUE_KEY, "0", "2")).thenReturn(Future.failedFuture(FAILURE_MESSAGE));

        assertCompletedSuccessfully(runner.consume(QUEUE));

        assertRetryScheduled(2000L);
        verify(redisService, never()).lindex(anyString(), anyString());
        retryHandler.handle(1L);
        assertEquals(QueueState.READY, state().getState());
    }

    @Test
    public void batchSizeReadFailureSchedulesRetry() {
        configureBatch(2);
        when(redisService.llen(QUEUE_KEY)).thenReturn(Future.failedFuture(FAILURE_MESSAGE));

        assertCompletedSuccessfully(runner.consume(QUEUE));

        assertRetryScheduled(2000L);
        verify(redisService, never()).lrange(anyString(), anyString(), anyString());
        retryHandler.handle(1L);
        assertEquals(QueueState.READY, state().getState());
    }

    @Test
    public void failedRetryNotificationStillResetsQueueToReady() {
        when(redisService.lindex(QUEUE_KEY, "0")).thenReturn(Future.failedFuture(FAILURE_MESSAGE));
        when(eventBus.request(NOTIFY_ADDRESS, QUEUE)).thenReturn(Future.failedFuture("notification failed"));

        assertCompletedSuccessfully(runner.consume(QUEUE));
        assertRetryScheduled(2000L);
        retryHandler.handle(1L);

        verify(eventBus).request(NOTIFY_ADDRESS, QUEUE);
        assertEquals(QueueState.READY, state().getState());
    }

    @Test
    public void retryWaitsForNotificationToCompleteBeforeResettingState() {
        Promise<Message<Object>> notification = Promise.promise();
        when(redisService.lindex(QUEUE_KEY, "0")).thenReturn(Future.failedFuture(FAILURE_MESSAGE));
        when(eventBus.request(NOTIFY_ADDRESS, QUEUE)).thenReturn(notification.future());

        assertCompletedSuccessfully(runner.consume(QUEUE));
        assertRetryScheduled(2000L);
        retryHandler.handle(1L);
        assertEquals(QueueState.CONSUMING, state().getState());

        notification.complete();

        assertEquals(QueueState.READY, state().getState());
    }

    @Test
    public void readFailureDoesNotScheduleRetryWhenQueueIsAlreadyReady() {
        Promise<Response> read = Promise.promise();
        when(redisService.lindex(QUEUE_KEY, "0")).thenReturn(read.future());

        Future<Void> consume = runner.consume(QUEUE);
        assertFalse(consume.isComplete());
        assertEquals(QueueState.CONSUMING, state().getState());
        runner.setMyQueuesState(QUEUE, QueueState.READY);
        read.fail(FAILURE_MESSAGE);

        assertCompletedSuccessfully(consume);
        assertEquals(QueueState.READY, state().getState());
        verifyNoInteractions(statisticsCollector, eventBus);
        verify(vertx, never()).setTimer(anyLong(), any());
    }

    @Test
    public void readFailureDoesNotScheduleRetryWhenQueueIsNoLongerOwned() {
        Promise<Response> read = Promise.promise();
        when(redisService.lindex(QUEUE_KEY, "0")).thenReturn(read.future());

        Future<Void> consume = runner.consume(QUEUE);
        assertFalse(consume.isComplete());
        runner.getMyQueues().remove(QUEUE);
        read.fail(FAILURE_MESSAGE);

        assertCompletedSuccessfully(consume);
        assertFalse(runner.getMyQueues().containsKey(QUEUE));
        verifyNoInteractions(statisticsCollector, eventBus);
        verify(vertx, never()).setTimer(anyLong(), any());
    }

    @Test
    public void staleReadFailureRetryDoesNotRecreateRemovedQueue() {
        when(redisService.lindex(QUEUE_KEY, "0")).thenReturn(Future.failedFuture(FAILURE_MESSAGE));

        assertCompletedSuccessfully(runner.consume(QUEUE));
        assertRetryScheduled(2000L);
        runner.getMyQueues().remove(QUEUE);

        retryHandler.handle(1L);

        assertFalse(runner.getMyQueues().containsKey(QUEUE));
        verify(redisService, times(1)).lindex(QUEUE_KEY, "0");
        verify(queueStatsService, never()).dequeueStatisticSetNextDequeueDueTimestamp(anyString(), anyLong(), anyString());
    }

    @Test
    public void staleReadFailureRetryMustNotStartConcurrentReadAfterReregistration() {
        Promise<Response> pendingRead = Promise.promise();
        when(redisService.lindex(QUEUE_KEY, "0")).thenReturn(
                Future.failedFuture(FAILURE_MESSAGE), pendingRead.future());

        assertCompletedSuccessfully(runner.consume(QUEUE));
        assertRetryScheduled(2000L);
        Handler<Long> oldRetry = retryHandler;

        // Lose ownership, then mirror registerQueue: mark READY and start consuming again.
        runner.getMyQueues().remove(QUEUE);
        runner.setMyQueuesState(QUEUE, QueueState.READY);
        Future<Void> replacementConsume = runner.consume(QUEUE);
        assertFalse(replacementConsume.isComplete());
        assertEquals(QueueState.CONSUMING, state().getState());
        verify(redisService, times(2)).lindex(QUEUE_KEY, "0");

        // The old retry must not allow another read while the replacement read is pending.
        oldRetry.handle(1L);
        assertFalse(replacementConsume.isComplete());
        runner.consume(QUEUE);

        verify(redisService, times(2)).lindex(QUEUE_KEY, "0");
    }

    @Test
    public void staleRetryDoesNotResetQueueReplacedWhileNotificationIsPending() {
        Promise<Message<Object>> notification = Promise.promise();
        when(redisService.lindex(QUEUE_KEY, "0")).thenReturn(Future.failedFuture(FAILURE_MESSAGE));
        when(eventBus.request(NOTIFY_ADDRESS, QUEUE)).thenReturn(notification.future());

        assertCompletedSuccessfully(runner.consume(QUEUE));
        assertRetryScheduled(2000L);
        retryHandler.handle(1L);

        runner.getMyQueues().remove(QUEUE);
        runner.setMyQueuesState(QUEUE, QueueState.CONSUMING);
        QueueProcessingState replacement = state();
        notification.complete();

        assertSame(replacement, state());
        assertEquals(QueueState.CONSUMING, state().getState());
    }

    @Test
    public void readFailingAfterReregistrationMustNotResetReplacementRead() {
        Promise<Response> oldRead = Promise.promise();
        Promise<Response> replacementRead = Promise.promise();
        when(redisService.lindex(QUEUE_KEY, "0")).thenReturn(
                oldRead.future(), replacementRead.future(), Promise.<Response>promise().future());

        Future<Void> oldConsume = runner.consume(QUEUE);

        // Lose ownership while the old read is in flight, then mirror registerQueue: mark READY and consume again.
        runner.getMyQueues().remove(QUEUE);
        runner.setMyQueuesState(QUEUE, QueueState.READY);
        Future<Void> replacementConsume = runner.consume(QUEUE);
        verify(redisService, times(2)).lindex(QUEUE_KEY, "0");

        // The old read fails while the replacement read is still pending; its retry must not touch the replacement.
        oldRead.fail(FAILURE_MESSAGE);
        assertCompletedSuccessfully(oldConsume);
        verify(vertx, never()).setTimer(anyLong(), any());
        assertEquals(QueueState.CONSUMING, state().getState());
        assertFalse(replacementConsume.isComplete());

        runner.consume(QUEUE);
        verify(redisService, times(2)).lindex(QUEUE_KEY, "0");
    }

    @Test
    public void processorFailingAfterReregistrationMustNotResetReplacementRead() {
        Response message = stringResponse("{}");
        Promise<Response> replacementRead = Promise.promise();
        when(redisService.lindex(QUEUE_KEY, "0")).thenReturn(
                Future.succeededFuture(message), replacementRead.future(), Promise.<Response>promise().future());
        when(redisService.llen(QUEUE_KEY)).thenReturn(Future.succeededFuture());
        when(redisService.zadd(any(), eq(QUEUE), anyString())).thenReturn(Future.succeededFuture());
        when(configurationProvider.configuration().getProcessorAddress()).thenReturn("processor");
        when(configurationProvider.configuration().getProcessorTimeout()).thenReturn(1000);
        doAnswer(invocation -> {
            invocation.<Handler<Void>>getArgument(0).handle(null);
            return null;
        }).when(vertx).runOnContext(any());
        List<Handler<AsyncResult<Message<JsonObject>>>> processorReplyHandlers = new ArrayList<>();
        doAnswer(invocation -> {
            processorReplyHandlers.add(invocation.getArgument(3));
            return eventBus;
        }).when(eventBus).request(eq("processor"), any(), any(DeliveryOptions.class), any());

        Future<Void> oldConsume = runner.consume(QUEUE);
        assertEquals(1, processorReplyHandlers.size());

        // Lose ownership while the old message is being processed, then re-register and start a replacement read.
        runner.getMyQueues().remove(QUEUE);
        runner.setMyQueuesState(QUEUE, QueueState.READY);
        Future<Void> replacementConsume = runner.consume(QUEUE);
        verify(redisService, times(2)).lindex(QUEUE_KEY, "0");

        // The old processing fails while the replacement read is still pending; its retry must not touch the replacement.
        processorReplyHandlers.get(0).handle(Future.failedFuture("processor failed"));
        assertCompletedSuccessfully(oldConsume);
        QueueProcessingState replacement = state();
        assertNotNull(retryHandler);
        retryHandler.handle(1L);
        assertSame(replacement, state());
        assertEquals(QueueState.CONSUMING, state().getState());
        assertFalse(replacementConsume.isComplete());

        runner.consume(QUEUE);
        verify(redisService, times(2)).lindex(QUEUE_KEY, "0");
    }

    @Test
    public void failedAcknowledgementWhileDispatchIsBlockedMustNotLeaveQueueConsumingForever() {
        Response message = stringResponse("{}");
        when(redisService.lindex(QUEUE_KEY, "0")).thenReturn(Future.succeededFuture(message), Future.succeededFuture());
        Promise<Long> acknowledgement = Promise.promise();
        when(redisService.removeHeadIfUnchanged(eq(QUEUE_KEY), anyList(), any())).thenAnswer(invocation -> {
            invocation.<BooleanSupplier>getArgument(2).getAsBoolean();
            return acknowledgement.future();
        });
        when(redisService.zadd(any(), eq(QUEUE), anyString())).thenReturn(Future.succeededFuture());
        when(configurationProvider.configuration().getProcessorAddress()).thenReturn("processor");
        when(configurationProvider.configuration().getProcessorTimeout()).thenReturn(1000);
        doAnswer(invocation -> {
            invocation.<Handler<Void>>getArgument(0).handle(null);
            return null;
        }).when(vertx).runOnContext(any());
        List<Handler<AsyncResult<Message<JsonObject>>>> processorReplyHandlers = new ArrayList<>();
        doAnswer(invocation -> {
            processorReplyHandlers.add(invocation.getArgument(3));
            return eventBus;
        }).when(eventBus).request(eq("processor"), any(), any(DeliveryOptions.class), any());
        @SuppressWarnings("unchecked")
        Message<JsonObject> processorReply = mock(Message.class);
        when(processorReply.body()).thenReturn(new JsonObject().put("status", "ok"));

        Future<Void> consume = runner.consume(QUEUE);
        processorReplyHandlers.get(0).handle(Future.succeededFuture(processorReply));
        verify(redisService).removeHeadIfUnchanged(eq(QUEUE_KEY), anyList(), any());

        // the queue gets blocked while the acknowledgement is in flight, then the acknowledgement fails
        Future<Void> drained = runner.blockQueueAndDrain(QUEUE);
        assertFalse(drained.isComplete());
        acknowledgement.fail(FAILURE_MESSAGE);
        assertCompletedSuccessfully(consume);
        assertTrue("an unconfirmed removal is reported to the drain", drained.failed());
        runner.allowQueueDispatch(QUEUE);

        assertEquals("a failed acknowledgement must not leave the queue CONSUMING, nothing would ever read it again",
                QueueState.READY, state().getState());
        assertCompletedSuccessfully(runner.consume(QUEUE));
        verify(redisService, times(2)).lindex(QUEUE_KEY, "0");
    }

    @Test
    public void consumeAdoptsQueueOwnedByMeWithoutLocalState() {
        runner.getMyQueues().remove(QUEUE);
        when(redisService.lindex(QUEUE_KEY, "0")).thenReturn(Future.succeededFuture());

        assertCompletedSuccessfully(runner.consume(QUEUE));

        verify(redisService).lindex(QUEUE_KEY, "0");
        assertNotNull("the queue must be tracked again", state());
        assertEquals(QueueState.READY, state().getState());
    }

    @Test
    public void consumeDoesNotAdoptQueueWhileDispatchIsBlocked() {
        runner.getMyQueues().remove(QUEUE);
        runner.blockQueueAndDrain(QUEUE);

        assertCompletedSuccessfully(runner.consume(QUEUE));

        assertNull(state());
        verify(redisService, never()).lindex(anyString(), anyString());
    }

    private void assertRegistrationFailureCompletes() {
        assertCompletedSuccessfully(runner.consume(QUEUE));
        assertEquals(QueueState.READY, state().getState());
        assertEquals(0L, state().getLastRegisterRefreshedMillis());
        verifyNoInteractions(metrics, statisticsCollector, eventBus);
        verify(redisService, never()).hexists(anyString(), anyString());
        verify(vertx, never()).setTimer(anyLong(), any());
    }

    private void assertRetryScheduled(long delayMillis) {
        assertEquals(QueueState.CONSUMING, state().getState());
        verify(statisticsCollector).queueMessageFailed(QUEUE);
        verify(vertx).setTimer(eq(delayMillis), any());
        assertNotNull(retryHandler);
    }

    private void configureBatch(int minimumItems) {
        QueueConfigurationProvider.BatchQueueItemsConfig batch = new QueueConfigurationProvider.BatchQueueItemsConfig();
        batch.maximumItemInBatchDispatch = 3;
        batch.minimumItemInBatchDispatch = minimumItems;
        when(queueConfigurationProvider.findBatchQueueItemsConfig(QUEUE)).thenReturn(batch);
    }

    private QueueProcessingState state() {
        return runner.getMyQueues().get(QUEUE);
    }

    private static void assertCompletedSuccessfully(Future<Void> future) {
        assertTrue("consume must complete instead of hanging", future.isComplete());
        assertTrue("consume must succeed, but failed with " + future.cause(), future.succeeded());
    }

    private static Response integerResponse(int value) {
        Response response = mock(Response.class);
        when(response.toInteger()).thenReturn(value);
        return response;
    }

    private static Response stringResponse(String value) {
        Response response = mock(Response.class);
        when(response.toString()).thenReturn(value);
        return response;
    }
}
