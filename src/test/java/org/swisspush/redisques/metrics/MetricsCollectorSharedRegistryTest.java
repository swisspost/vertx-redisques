package org.swisspush.redisques.metrics;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.vertx.core.AsyncResult;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.EventBus;
import io.vertx.core.eventbus.Message;
import io.vertx.core.json.JsonObject;
import org.junit.Test;
import org.swisspush.redisques.lock.Lock;
import org.swisspush.redisques.queue.KeyspaceHelper;
import org.swisspush.redisques.util.MetricMeter;
import org.swisspush.redisques.util.MetricTags;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.swisspush.redisques.util.RedisquesAPI.OK;
import static org.swisspush.redisques.util.RedisquesAPI.STATUS;
import static org.swisspush.redisques.util.RedisquesAPI.VALUE;

public class MetricsCollectorSharedRegistryTest {

    private static final String IDENTIFIER = "shared";
    private static final String ADDRESS = "redisques";

    @Test
    public void secondCollectorWithSameRegistryAndIdentifierCannotOverwriteFirstGauge() throws Exception {
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        Vertx vertx = mock(Vertx.class);
        EventBus eventBus = mock(EventBus.class);
        when(vertx.eventBus()).thenReturn(eventBus);

        KeyspaceHelper keyspaceHelperA = keyspaceHelper("node-A");
        KeyspaceHelper keyspaceHelperB = keyspaceHelper("node-B");
        List<Boolean> lockGrants = Arrays.asList(true, false, true);
        List<String> lockNames = new ArrayList<>();
        List<String> lockTokens = new ArrayList<>();
        AtomicInteger lockRequest = new AtomicInteger();
        Lock lock = mock(Lock.class);
        when(lock.acquireLock(anyString(), anyString(), anyLong())).thenAnswer(invocation -> {
            lockNames.add(invocation.getArgument(0));
            lockTokens.add(invocation.getArgument(1));
            return Future.succeededFuture(lockGrants.get(lockRequest.getAndIncrement()));
        });

        List<Long> returnedCounts = Arrays.asList(500L, 20000L);
        AtomicInteger countRequest = new AtomicInteger();
        doAnswer(invocation -> {
            Handler<AsyncResult<Message<JsonObject>>> replyHandler = invocation.getArgument(2);
            Message<JsonObject> reply = mock(Message.class);
            when(reply.body()).thenReturn(new JsonObject()
                    .put(STATUS, OK)
                    .put(VALUE, returnedCounts.get(countRequest.getAndIncrement())));
            replyHandler.handle(Future.succeededFuture(reply));
            return null;
        }).when(eventBus).request(eq(ADDRESS), any(JsonObject.class),
                org.mockito.ArgumentMatchers.<Handler<AsyncResult<Message<JsonObject>>>>any());

        MetricsCollector collectorA = new MetricsCollector(vertx, keyspaceHelperA, IDENTIFIER,
                meterRegistry, lock, 10);
        Gauge exportedGauge = activeQueuesGauge(meterRegistry);
        assertEquals(1L, activeQueueMeterCount(meterRegistry));

        try {
            new MetricsCollector(vertx, keyspaceHelperB, IDENTIFIER, meterRegistry, lock, 10);
            fail("expected duplicate collector identity to fail");
        } catch (IllegalStateException expected) {
            assertTrue(expected.getMessage().contains("gauge already registered"));
        }
        assertEquals(1L, activeQueueMeterCount(meterRegistry));
        assertSame(exportedGauge, activeQueuesGauge(meterRegistry));
        assertEquals("rejected collector must not request queue updates", 0, countRequest.get());
        assertEquals("rejected collector must not request locks", 0, lockRequest.get());
        assertTrue(lockNames.isEmpty());

        await(collectorA.updateActiveQueuesCount());
        assertEquals(500.0, exportedGauge.value(), 0.0);
        assertEquals("original collector must complete its successful count request", 1, countRequest.get());

        await(collectorA.updateActiveQueuesCount());
        assertEquals(500.0, exportedGauge.value(), 0.0);
        assertEquals("A denied lock must not request the queue count", 1, countRequest.get());

        await(collectorA.updateActiveQueuesCount());
        assertEquals(20000.0, exportedGauge.value(), 0.0);
        assertEquals(2, countRequest.get());

        assertEquals(3, lockNames.size());
        assertTrue(lockNames.stream().allMatch(lockNames.get(0)::equals));
        assertTrue(lockTokens.stream().allMatch(token -> token.startsWith("node-A_")));
    }

    private static KeyspaceHelper keyspaceHelper(String uid) {
        KeyspaceHelper keyspaceHelper = mock(KeyspaceHelper.class);
        when(keyspaceHelper.getVerticleUid()).thenReturn(uid);
        when(keyspaceHelper.getAddress()).thenReturn(ADDRESS);
        return keyspaceHelper;
    }

    private static Gauge activeQueuesGauge(SimpleMeterRegistry meterRegistry) {
        return meterRegistry.get(MetricMeter.ACTIVE_QUEUES.getId())
                .tag(MetricTags.IDENTIFIER.getId(), IDENTIFIER)
                .gauge();
    }

    private static long activeQueueMeterCount(SimpleMeterRegistry meterRegistry) {
        return meterRegistry.getMeters().stream()
                .filter(meter -> MetricMeter.ACTIVE_QUEUES.getId().equals(meter.getId().getName()))
                .count();
    }

    private static void await(Future<Void> future) throws Exception {
        future.toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }
}
