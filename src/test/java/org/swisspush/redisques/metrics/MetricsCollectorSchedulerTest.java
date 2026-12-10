package org.swisspush.redisques.metrics;

import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import org.junit.Test;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class MetricsCollectorSchedulerTest {

    @Test
    public void stopWaitsForCurrentOperationsAndRejectsQueuedTick() {
        Vertx vertx = mock(Vertx.class);
        MetricsCollector collector = mock(MetricsCollector.class);
        Promise<Void> activeQueues = Promise.promise();
        Promise<Void> maxQueueSize = Promise.promise();
        Promise<Void> queueStateCount = Promise.promise();
        when(vertx.setPeriodic(anyLong(), any())).thenReturn(17L);
        when(collector.updateActiveQueuesCount()).thenReturn(activeQueues.future());
        when(collector.updateMaxQueueSize()).thenReturn(maxQueueSize.future());
        when(collector.updateMyQueuesStateCount()).thenReturn(queueStateCount.future());

        @SuppressWarnings("unchecked")
        org.mockito.ArgumentCaptor<Handler<Long>> tick = org.mockito.ArgumentCaptor.forClass(Handler.class);
        MetricsCollectorScheduler scheduler = new MetricsCollectorScheduler(vertx, collector, 1);
        verify(vertx).setPeriodic(anyLong(), tick.capture());
        tick.getValue().handle(1L);

        Future<Void> stop = scheduler.stop();
        assertSame(stop, scheduler.stop());
        assertFalse(stop.succeeded());

        // A periodic event already queued when the timer is cancelled must not start another cycle.
        tick.getValue().handle(2L);
        verify(collector, times(1)).updateActiveQueuesCount();
        verify(collector, times(1)).updateMaxQueueSize();
        verify(collector, times(1)).updateMyQueuesStateCount();

        activeQueues.complete();
        maxQueueSize.complete();
        assertFalse(stop.succeeded());
        queueStateCount.fail("collection read failed");
        assertTrue(stop.succeeded());
        verify(vertx).cancelTimer(17L);
    }

    @Test
    public void stopTracksOperationsAcrossOverlappingCycles() {
        Vertx vertx = mock(Vertx.class);
        MetricsCollector collector = mock(MetricsCollector.class);
        Promise<Void>[] operations = new Promise[6];
        for (int i = 0; i < operations.length; i++) {
            operations[i] = Promise.promise();
        }
        when(vertx.setPeriodic(anyLong(), any())).thenReturn(29L);
        when(collector.updateActiveQueuesCount()).thenReturn(operations[0].future(), operations[3].future());
        when(collector.updateMaxQueueSize()).thenReturn(operations[1].future(), operations[4].future());
        when(collector.updateMyQueuesStateCount()).thenReturn(operations[2].future(), operations[5].future());

        @SuppressWarnings("unchecked")
        org.mockito.ArgumentCaptor<Handler<Long>> tick = org.mockito.ArgumentCaptor.forClass(Handler.class);
        MetricsCollectorScheduler scheduler = new MetricsCollectorScheduler(vertx, collector, 1);
        verify(vertx).setPeriodic(anyLong(), tick.capture());
        tick.getValue().handle(1L);
        tick.getValue().handle(2L);

        Future<Void> stop = scheduler.stop();
        for (int i = 0; i < 3; i++) {
            operations[i].complete();
        }
        assertFalse(stop.succeeded());
        for (int i = 3; i < operations.length; i++) {
            operations[i].complete();
        }
        assertTrue(stop.succeeded());
        verify(collector, times(2)).updateActiveQueuesCount();
        verify(collector, times(2)).updateMaxQueueSize();
        verify(collector, times(2)).updateMyQueuesStateCount();
    }

    @Test
    public void collectorInvocationDoesNotHoldLifecycleLockAndReservesWholeCycle() throws Exception {
        Vertx vertx = mock(Vertx.class);
        MetricsCollector collector = mock(MetricsCollector.class);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        AtomicReference<MetricsCollectorScheduler> schedulerReference = new AtomicReference<>();
        when(vertx.setPeriodic(anyLong(), any())).thenReturn(31L);
        when(collector.updateActiveQueuesCount()).thenAnswer(invocation -> {
            Future<Void> stop = executor.submit((java.util.concurrent.Callable<Future<Void>>) () ->
                    schedulerReference.get().stop()).get(2, TimeUnit.SECONDS);
            assertFalse("stop must remain pending until this accepted cycle settles", stop.succeeded());
            return Future.succeededFuture();
        });
        when(collector.updateMaxQueueSize()).thenReturn(Future.succeededFuture());
        when(collector.updateMyQueuesStateCount()).thenReturn(Future.succeededFuture());

        try {
            @SuppressWarnings("unchecked")
            org.mockito.ArgumentCaptor<Handler<Long>> tick = org.mockito.ArgumentCaptor.forClass(Handler.class);
            MetricsCollectorScheduler scheduler = new MetricsCollectorScheduler(vertx, collector, 1);
            schedulerReference.set(scheduler);
            verify(vertx).setPeriodic(anyLong(), tick.capture());

            tick.getValue().handle(1L);

            assertTrue(scheduler.stop().succeeded());
            verify(collector).updateMaxQueueSize();
            verify(collector).updateMyQueuesStateCount();
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(2, TimeUnit.SECONDS));
        }
    }

    @Test
    public void synchronousSupplierFailureSettlesItsReservation() {
        Vertx vertx = mock(Vertx.class);
        MetricsCollector collector = mock(MetricsCollector.class);
        Promise<Void> maxQueueSize = Promise.promise();
        Promise<Void> queueStateCount = Promise.promise();
        when(vertx.setPeriodic(anyLong(), any())).thenReturn(37L);
        when(collector.updateActiveQueuesCount()).thenThrow(new IllegalStateException("collector unavailable"));
        when(collector.updateMaxQueueSize()).thenReturn(maxQueueSize.future());
        when(collector.updateMyQueuesStateCount()).thenReturn(queueStateCount.future());

        @SuppressWarnings("unchecked")
        org.mockito.ArgumentCaptor<Handler<Long>> tick = org.mockito.ArgumentCaptor.forClass(Handler.class);
        MetricsCollectorScheduler scheduler = new MetricsCollectorScheduler(vertx, collector, 1);
        verify(vertx).setPeriodic(anyLong(), tick.capture());
        tick.getValue().handle(1L);

        Future<Void> stop = scheduler.stop();
        assertFalse(stop.succeeded());
        maxQueueSize.complete();
        assertFalse(stop.succeeded());
        queueStateCount.complete();
        assertTrue(stop.succeeded());
    }
}
