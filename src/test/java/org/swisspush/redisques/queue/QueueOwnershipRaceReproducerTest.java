package org.swisspush.redisques.queue;

import io.vertx.core.AsyncResult;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.eventbus.EventBus;
import io.vertx.core.eventbus.Message;
import io.vertx.core.eventbus.MessageConsumer;
import io.vertx.core.json.JsonObject;
import io.vertx.redis.client.Command;
import io.vertx.redis.client.RedisAPI;
import io.vertx.redis.client.RedisConnection;
import io.vertx.redis.client.Request;
import io.vertx.redis.client.Response;
import org.junit.Before;
import org.junit.Test;
import org.swisspush.redisques.QueueState;
import org.swisspush.redisques.QueueStatsService;
import org.swisspush.redisques.exception.RedisQuesExceptionFactory;
import org.swisspush.redisques.util.MessageConsumerManager;
import org.swisspush.redisques.util.QueueConfigurationProvider;
import org.swisspush.redisques.util.QueueStatisticsCollector;
import org.swisspush.redisques.util.RedisProvider;
import org.swisspush.redisques.util.RedisquesConfiguration;
import org.swisspush.redisques.util.RedisquesConfigurationProvider;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Offline regression tests for the queue ownership race described in swisspost/vertx-redisques#442
 * (a duplicated message and the removal of its unprocessed successor during scale-out).
 *
 * <p>The registry, Redis service and consumer runners are real production objects. Redis commands,
 * Vert.x scheduling, event-bus delivery and supporting collaborators are mocked. Pending read futures
 * and captured processor callbacks let the tests choose a reachable asynchronous ordering without
 * sleeps, a Redis server or a cluster. The mocks model command effects, not the consumption algorithm.
 *
 * <p>The delivery contract scenario starts with [HEAD, NEXT] and dispatches HEAD twice before either
 * request completes, then completes both successfully. The acknowledgement must only remove the items which
 * were actually processed, so the second acknowledgement of HEAD must leave the undelivered NEXT queued.
 *
 * <p>The other tests cover the conditions which made the overlap likely: a cold local consumer cache evicting
 * a healthy owner, and a re-registration resetting the state of an operation which is still in flight.
 */
public class QueueOwnershipRaceReproducerTest {

    private static final String QUEUE = "push_message_publish_token_1";
    private static final String PEER = "live-peer";
    private static final String NEWCOMER = "newcomer";
    private static final String HEAD = "first-message";
    private static final String NEXT = "next-message";

    private final Vertx vertx = mock(Vertx.class);
    private final EventBus eventBus = mock(EventBus.class);
    private final RedisAPI redis = mock(RedisAPI.class);
    private final RedisConnection connection = mock(RedisConnection.class);
    private final RedisProvider provider = mock(RedisProvider.class);
    private final QueueMetrics metrics = mock(QueueMetrics.class);
    private final QueueStatsService stats = mock(QueueStatsService.class);
    private final QueueStatisticsCollector collector = mock(QueueStatisticsCollector.class);
    private final QueueConfigurationProvider queues = mock(QueueConfigurationProvider.class);
    private final MessageConsumerManager consumers = mock(MessageConsumerManager.class);
    private final RedisquesConfigurationProvider configuration = mock(RedisquesConfigurationProvider.class);
    private final RedisQuesExceptionFactory exceptions = RedisQuesExceptionFactory.newThriftyExceptionFactory();
    private final AtomicReference<String> owner = new AtomicReference<>(PEER);
    private final Deque<String> items = new ArrayDeque<>(List.of(HEAD, NEXT));
    // Hold reads and processor replies independently so both runners can observe HEAD before any removal.
    private final List<Promise<Response>> peeks = new ArrayList<>();
    private final List<JsonObject> dispatched = new ArrayList<>();
    private final List<Handler<AsyncResult<Message<JsonObject>>>> replies = new ArrayList<>();
    private final List<String> popped = new ArrayList<>();
    private final List<Long> acknowledgements = new ArrayList<>();
    private final List<Promise<Response>> releaseReplies = new ArrayList<>();
    private final List<Promise<Response>> refreshReplies = new ArrayList<>();
    private final List<Promise<Response>> renewReplies = new ArrayList<>();
    private boolean holdReleaseReplies;
    private boolean holdRefreshReplies;
    private boolean holdRenewReplies;
    private RedisService redisService;
    private KeyspaceHelper newcomerKeys;
    private QueueRegistryService registry;

    @Before
    public void setUp() {
        RedisquesConfiguration config = RedisquesConfiguration.with()
                .address("offline-race").processorAddress("offline-processor").redisPrefix("offline:")
                .processorDelayMax(0).build();
        when(configuration.configuration()).thenReturn(config);
        newcomerKeys = new KeyspaceHelper(config, NEWCOMER);
        when(vertx.eventBus()).thenReturn(eventBus);
        // No real timers, threads, network or background maintenance are started.
        doAnswer(call -> {
            Handler<Void> handler = call.getArgument(0);
            handler.handle(null);
            return null;
        }).when(vertx).runOnContext(any());
        when(consumers.consumer(anyString(), any())).thenAnswer(call -> mock(MessageConsumer.class));
        when(provider.redis()).thenReturn(Future.succeededFuture(redis));
        when(provider.redisConnection()).thenReturn(Future.succeededFuture(connection));
        // Initial heartbeat writes succeed; mocked periodic timers never perform later peer discovery.
        when(connection.batch(anyList())).thenAnswer(call ->
                Future.succeededFuture(List.of(response("1"), response("0"))));
        when(redis.get(newcomerKeys.getConsumersPrefix() + QUEUE))
                .thenAnswer(call -> Future.succeededFuture(response(owner.get())));
        // Model Redis semantics only; production RedisService supplies the Lua scripts.
        // The head removal script is first tried by its SHA, a cold script cache falls back to EVAL.
        when(redis.evalsha(anyList())).thenReturn(Future.failedFuture("NOSCRIPT No matching script. Please use EVAL."));
        when(redis.eval(anyList())).thenAnswer(call -> {
            List<String> args = call.getArgument(0);
            String script = args.get(0);
            String current = owner.get();
            if (script.contains("'LTRIM'")) {
                // Head removal: [script, "1", queueKey, count, digest...]; it must only touch the queue key.
                assertEquals("1", args.get(1));
                assertEquals(newcomerKeys.getQueuesPrefix() + QUEUE, args.get(2));
                int count = Integer.parseInt(args.get(3));
                List<String> head = items.stream().limit(count).collect(Collectors.toList());
                boolean unchanged = count > 0 && head.size() == count;
                for (int i = 0; unchanged && i < count; i++) {
                    unchanged = RedisService.sha1Hex(head.get(i).getBytes(StandardCharsets.UTF_8))
                            .equals(args.get(4 + i));
                }
                long removed = unchanged ? count : 0;
                for (long i = 0; i < removed; i++) {
                    popped.add(items.removeFirst());
                }
                acknowledgements.add(removed);
                return Future.succeededFuture(response(Long.toString(removed)));
            }
            if (script.contains("'DEL'")) {
                // Compare-and-delete is atomic, but the caller supplies the live peer's matching ID.
                boolean matches = args.get(3).equals(current);
                if (matches) {
                    owner.set(null);
                }
                if (holdReleaseReplies) {
                    // Redis has executed the release, its reply is still on the way.
                    Promise<Response> held = Promise.promise();
                    releaseReplies.add(held);
                    return held.future();
                }
                return Future.succeededFuture(response(matches ? "1" : "0"));
            }
            if (script.contains("'PEXPIRE'") && !script.contains("return owner")) {
                // Lease renewal: [script, "1", key, expectedOwner, lease]; the answer is decided when Redis executes it.
                String renewed = args.get(3).equals(current) ? "1" : "0";
                if (holdRenewReplies) {
                    Promise<Response> held = Promise.promise();
                    renewReplies.add(held);
                    return held.future();
                }
                return Future.succeededFuture(response(renewed));
            }
            assertTrue(script.contains("'GET'"));
            assertTrue(script.contains("'PEXPIRE'"));
            assertTrue(script.contains("return owner"));
            if (holdRefreshReplies) {
                // Redis has executed the check, the answer is still on the way.
                Promise<Response> held = Promise.promise();
                refreshReplies.add(held);
                return held.future();
            }
            // Model ownership refresh without advancing time: no lease expires in this reproduction.
            return Future.succeededFuture(response(current));
        });
        when(redis.send(eq(Command.SET), any(String[].class))).thenAnswer(call -> {
            String[] args = (String[]) call.getRawArguments()[1];
            assertTrue(List.of(args).containsAll(List.of("NX", "PX")));
            return Future.succeededFuture(owner.compareAndSet(null, args[1]) ? response("OK") : null);
        });
        when(redis.hexists(anyString(), eq(QUEUE))).thenAnswer(call -> Future.succeededFuture(response("0")));
        when(redis.lindex(newcomerKeys.getQueuesPrefix() + QUEUE, "0")).thenAnswer(call -> {
            // The test releases each read explicitly; merely peeking must not remove the item.
            Promise<Response> peek = Promise.promise();
            peeks.add(peek);
            return peek.future();
        });
        when(redis.llen(anyString())).thenAnswer(call ->
                Future.succeededFuture(response(Integer.toString(items.size()))));
        when(redis.zadd(anyList())).thenAnswer(call -> Future.succeededFuture(response("1")));
        // Follow-up notifications do not dispatch more work before the explicitly released replies.
        when(eventBus.request(anyString(), any())).thenReturn(Future.succeededFuture());
        doAnswer(call -> {
            // Capture delivery and its completion callback, leaving the processing request in flight.
            dispatched.add(call.getArgument(1));
            replies.add(call.getArgument(3));
            return eventBus;
        }).when(eventBus).request(eq("offline-processor"), any(JsonObject.class), any(DeliveryOptions.class), any());
        redisService = new RedisService(vertx, provider, configuration);
        registry = new QueueRegistryService(vertx, redisService, configuration, exceptions, newcomerKeys,
                metrics, stats, collector, new Semaphore(1), new Semaphore(1), queues, consumers);
        // Construction writes the newcomer heartbeat once. Isolate subsequent notification-path calls.
        verify(connection).batch(anyList());
        clearInvocations(connection);
    }

    /** A healthy owner which the cold local peer cache does not know yet must keep its queue. */
    @Test(timeout = 10000)
    public void testColdAliveConsumersDoesNotEvictPeerWithFreshHeartbeat() {
        Response freshScore = textResponse(Long.toString(System.currentTimeMillis()));
        when(redis.zscore(newcomerKeys.getAliveConsumersKey(), PEER)).thenReturn(Future.succeededFuture(freshScore));
        assertEquals(PEER, owner.get());

        assertTrue(registry.notifyConsumer(QUEUE).succeeded());

        assertEquals("a peer with a fresh heartbeat must keep its ownership", PEER, owner.get());
        verify(eventBus).send(PEER, QUEUE);
        verify(eventBus, never()).send(newcomerKeys.getConsumersAddress(), QUEUE);
        verify(redis, never()).eval(anyList());
        assertTrue(peeks.isEmpty());

        // The verified peer is remembered, so the next notification does not ask Redis again.
        assertTrue(registry.notifyConsumer(QUEUE).succeeded());
        verify(redis, times(1)).zscore(newcomerKeys.getAliveConsumersKey(), PEER);
        verify(eventBus, times(2)).send(PEER, QUEUE);
    }

    @Test(timeout = 10000)
    public void testOwnerWithoutHeartbeatIsEvicted() {
        when(redis.zscore(newcomerKeys.getAliveConsumersKey(), PEER)).thenReturn(Future.succeededFuture(null));

        assertTrue(registry.notifyConsumer(QUEUE).succeeded());

        assertNull("an owner which never sent a heartbeat is dead", owner.get());
        verify(eventBus).send(newcomerKeys.getConsumersAddress(), QUEUE);
        verify(eventBus, never()).send(PEER, QUEUE);
    }

    @Test(timeout = 10000)
    public void testOwnerWithStaleHeartbeatIsEvicted() {
        Response staleScore = textResponse(Long.toString(System.currentTimeMillis() - 3_600_000L));
        when(redis.zscore(newcomerKeys.getAliveConsumersKey(), PEER)).thenReturn(Future.succeededFuture(staleScore));

        assertTrue(registry.notifyConsumer(QUEUE).succeeded());

        assertNull("an owner whose heartbeat expired is dead", owner.get());
        verify(eventBus).send(newcomerKeys.getConsumersAddress(), QUEUE);
        verify(eventBus, never()).send(PEER, QUEUE);
    }

    @Test(timeout = 10000)
    public void testUnverifiableHeartbeatKeepsOwnership() {
        when(redis.zscore(newcomerKeys.getAliveConsumersKey(), PEER))
                .thenReturn(Future.failedFuture("redis unavailable"));

        assertTrue(registry.notifyConsumer(QUEUE).succeeded());

        assertEquals("ownership must not be revoked without evidence that the owner is dead", PEER, owner.get());
        verify(eventBus).send(PEER, QUEUE);
        verify(redis, never()).eval(anyList());
    }

    /** A re-registration must not reset the state of an operation which is still in flight. */
    @Test(timeout = 10000)
    public void testRegisterQueueKeepsExistingConsumingState() {
        // Simulate ownership becoming available while this runner retains an outstanding operation.
        owner.set(null);
        QueueConsumerRunner runner = registry.getQueueConsumerRunner();
        QueueProcessingState inFlight = new QueueProcessingState(QueueState.CONSUMING, 0);
        runner.getMyQueues().put(QUEUE, inFlight);

        registry.registerQueue(QUEUE);

        assertEquals(NEWCOMER, owner.get());
        assertSame("the in-flight operation keeps its state object", inFlight, runner.getMyQueues().get(QUEUE));
        assertEquals(QueueState.CONSUMING, runner.getMyQueues().get(QUEUE).getState());
        assertTrue("no second read may start while the operation is in flight", peeks.isEmpty());
    }

    /**
     * An idle queue is released while an enqueue makes this node its owner again: Redis has already deleted the
     * ownership key when the registration succeeds, but the reply of the release arrives afterwards and drops the
     * local state. The node then owns a queue it does not track, and every notification would be ignored while
     * each of them extends the lease.
     */
    @Test(timeout = 10000)
    public void testQueueReacquiredDuringIdleReleaseKeepsItsStateAndIsStillConsumed() {
        owner.set(NEWCOMER);
        QueueConsumerRunner runner = registry.getQueueConsumerRunner();
        QueueProcessingState idle = new QueueProcessingState(QueueState.READY, 0);
        runner.getMyQueues().put(QUEUE, idle);
        holdReleaseReplies = true;

        Future<Void> unregister = registry.unregisterQueue(QUEUE, idle, true);
        assertEquals(1, releaseReplies.size());
        assertNull("Redis has released the queue", owner.get());

        registry.registerQueue(QUEUE);
        assertEquals("the enqueue made this node the owner again", NEWCOMER, owner.get());
        assertTrue("dispatching is blocked while the release is in progress", peeks.isEmpty());

        releaseReplies.get(0).complete(response("1"));
        assertTrue("unregister must not complete over a queue which was acquired again", unregister.failed());
        assertEquals(NEWCOMER, owner.get());
        assertSame("the state of the reacquired queue is kept", idle, runner.getMyQueues().get(QUEUE));

        runner.consume(QUEUE);

        assertEquals("a queue owned by this node must be consumed", 1, peeks.size());
    }

    /**
     * The periodic ownership check reads the owner asynchronously. If this node re-acquires the queue and starts a
     * new operation while that read is in flight, the stale "owned by someone else" answer must not drop the newer
     * state: it is the only one whose lease the periodic refresh renews, so dropping it lets another node take over
     * the queue while an item is still being processed.
     */
    @Test(timeout = 10000)
    public void testPeriodicOwnershipCheckDoesNotDropStateOfReacquiredQueue() throws Exception {
        when(collector.resetQueueFailureStatistics(QUEUE)).thenReturn(Future.succeededFuture());
        List<Promise<Response>> ownerReads = new ArrayList<>();
        when(connection.send(any(Request.class))).thenAnswer(call -> {
            Promise<Response> read = Promise.promise();
            ownerReads.add(read);
            return read.future();
        });
        QueueConsumerRunner runner = registry.getQueueConsumerRunner();
        QueueProcessingState checked = new QueueProcessingState(QueueState.CONSUMING, 0);
        runner.getMyQueues().put(QUEUE, checked);

        // 1. The periodic check asks Redis who owns the queue and waits for the answer.
        triggerPeriodicOwnershipCheck();
        assertEquals(1, ownerReads.size());

        // 2. Meanwhile the queue is acquired again and a new operation is started: a new state replaces the old one.
        QueueProcessingState newer = new QueueProcessingState(QueueState.CONSUMING, 0);
        runner.getMyQueues().put(QUEUE, newer);

        // 3. The (stale) answer says that another consumer owns the queue.
        Response ownerPeer = textResponse(PEER);
        Response mget = mock(Response.class);
        when(mget.get(0)).thenReturn(ownerPeer);
        ownerReads.get(0).complete(mget);

        assertSame("the state of the newer operation must survive the stale answer", newer, runner.getMyQueues().get(QUEUE));
        verify(stats, never()).dequeueStatisticRemoveFromLocal(QUEUE);
        verify(collector, never()).resetQueueFailureStatistics(QUEUE);

        // 4. If the state is still the checked one, the queue of the other consumer is dropped as before.
        triggerPeriodicOwnershipCheck();
        assertEquals(2, ownerReads.size());
        ownerReads.get(1).complete(mget);

        assertNull("a queue owned by another consumer is dropped", runner.getMyQueues().get(QUEUE));
        verify(stats).dequeueStatisticRemoveFromLocal(QUEUE);
        verify(collector).resetQueueFailureStatistics(QUEUE);
    }

    /**
     * Same ordering, but the queue is acquired again through registerQueue(): it deliberately keeps the state object of
     * the operation which is still in flight, so the stale answer of the ownership check refers to the very same
     * object. Dropping it would leave an owned queue without state, and the next notification would dispatch the head
     * item again while the first request is still pending.
     */
    @Test(timeout = 10000)
    public void testPeriodicOwnershipCheckDoesNotDropStateOfQueueReacquiredByRegisterQueue() throws Exception {
        when(collector.resetQueueFailureStatistics(QUEUE)).thenReturn(Future.succeededFuture());
        List<Promise<Response>> ownerReads = new ArrayList<>();
        when(connection.send(any(Request.class))).thenAnswer(call -> {
            Promise<Response> read = Promise.promise();
            ownerReads.add(read);
            return read.future();
        });
        QueueConsumerRunner runner = registry.getQueueConsumerRunner();
        QueueProcessingState inFlight = new QueueProcessingState(QueueState.CONSUMING, 0);
        runner.getMyQueues().put(QUEUE, inFlight);

        // 1. The periodic check reads the owner: another node still owns the queue at that moment.
        triggerPeriodicOwnershipCheck();
        assertEquals(1, ownerReads.size());

        // 2. The lease of the other node is gone and an enqueue makes this node the owner again.
        owner.set(null);
        registry.registerQueue(QUEUE);
        assertEquals(NEWCOMER, owner.get());
        assertSame("the operation in flight keeps its state", inFlight, runner.getMyQueues().get(QUEUE));

        // 3. The stale answer arrives.
        Response ownerPeer = textResponse(PEER);
        Response mget = mock(Response.class);
        when(mget.get(0)).thenReturn(ownerPeer);
        ownerReads.get(0).complete(mget);

        assertSame("the stale answer must not drop the state of the reacquired queue",
                inFlight, runner.getMyQueues().get(QUEUE));
        verify(stats, never()).dequeueStatisticRemoveFromLocal(QUEUE);

        // 4. The next notification must not dispatch the head item a second time.
        runner.consume(QUEUE);
        assertTrue("the item is still being processed, it must not be read again", peeks.isEmpty());
    }

    /**
     * consume() asks Redis who owns the queue. If the answer is "someone else" but this node acquires the queue again
     * through registerQueue() before the answer arrives, the preserved state of the operation in flight must not be
     * dropped: the next notification would adopt a READY state and dispatch the head item a second time.
     */
    @Test(timeout = 10000)
    public void testDelayedNegativeOwnerAnswerOfConsumeDoesNotDropStateOfReacquiredQueue() {
        QueueConsumerRunner runner = registry.getQueueConsumerRunner();
        QueueProcessingState inFlight = new QueueProcessingState(QueueState.CONSUMING, 0);
        runner.getMyQueues().put(QUEUE, inFlight);

        // 1. Another node owns the queue when Redis executes the check, the answer is delayed.
        holdRefreshReplies = true;
        runner.consume(QUEUE);
        assertEquals(1, refreshReplies.size());
        holdRefreshReplies = false;

        // 2. The lease of the other node is gone and an enqueue makes this node the owner again.
        owner.set(null);
        registry.registerQueue(QUEUE);
        assertEquals(NEWCOMER, owner.get());
        assertSame("the operation in flight keeps its state", inFlight, runner.getMyQueues().get(QUEUE));

        // 3. The stale answer arrives.
        refreshReplies.get(0).complete(response(PEER));
        assertSame("the stale answer must not drop the state of the reacquired queue",
                inFlight, runner.getMyQueues().get(QUEUE));

        // 4. The next notification must not dispatch the head item a second time.
        runner.consume(QUEUE);
        assertTrue("the item is still being processed, it must not be read again", peeks.isEmpty());
    }

    /**
     * Same ordering for the batch renewal of the periodic refresh: a renewal which Redis answered with "not the owner"
     * must not drop the state of a queue which was acquired again before the answer arrived.
     */
    @Test(timeout = 10000)
    public void testDelayedFailedRenewalDoesNotDropStateOfReacquiredQueue() {
        QueueConsumerRunner runner = registry.getQueueConsumerRunner();
        QueueProcessingState inFlight = new QueueProcessingState(QueueState.CONSUMING, 0);
        runner.getMyQueues().put(QUEUE, inFlight);

        // 1. Another node owns the queue when Redis executes the renewal, the answer is delayed.
        holdRenewReplies = true;
        Future<List<Boolean>> renewal = registry.batchRefreshRegistration(List.of(QUEUE));
        assertEquals(1, renewReplies.size());
        holdRenewReplies = false;

        // 2. The lease of the other node is gone and an enqueue makes this node the owner again.
        owner.set(null);
        registry.registerQueue(QUEUE);
        assertEquals(NEWCOMER, owner.get());
        assertSame("the operation in flight keeps its state", inFlight, runner.getMyQueues().get(QUEUE));

        // 3. The stale "not the owner" answer arrives.
        renewReplies.get(0).complete(response("0"));
        assertTrue(renewal.succeeded());
        assertSame("the stale answer must not drop the state of the reacquired queue",
                inFlight, runner.getMyQueues().get(QUEUE));
        verify(stats, never()).dequeueStatisticRemoveFromLocal(QUEUE);

        // 4. The next notification must not dispatch the head item a second time.
        runner.consume(QUEUE);
        assertTrue("the item is still being processed, it must not be read again", peeks.isEmpty());
    }

    private void triggerPeriodicOwnershipCheck() throws Exception {
        Field timerField = QueueRegistryService.class.getDeclaredField("activeRegistrationRefreshTimer");
        timerField.setAccessible(true);
        Object timer = timerField.get(registry);
        Method trigger = timer.getClass().getDeclaredMethod("onTrigger_", Long.class);
        trigger.setAccessible(true);
        trigger.invoke(timer, 0L);
    }

    /**
     * Reproduces the complete sequence through two real runners and their success handlers: both deliver
     * HEAD and both acknowledge it. The second acknowledgement must not remove the undelivered NEXT item.
     */
    @Test(timeout = 10000)
    public void testUndeliveredNextItemMustNotBeRemoved() {
        reproduceOverlappingDelivery();

        assertEquals(List.of(HEAD, HEAD), dispatchedPayloads());
        assertEquals("Delivery contract: an item never sent to the processor must not be removed; popped=" + popped,
                List.of(HEAD), popped);
        assertEquals("The undelivered next item must remain queued", List.of(NEXT), new ArrayList<>(items));
        assertEquals("the second acknowledgement of HEAD must be a no-op", List.of(1L, 0L), acknowledgements);
        assertEquals(QueueState.READY, registry.getQueueConsumerRunner().getMyQueues().get(QUEUE).getState());
        verify(redis, times(2)).lindex(newcomerKeys.getQueuesPrefix() + QUEUE, "0");
        verify(redis, never()).lpop(anyList());
    }

    /** Drives an ownership transfer between the first head read and its acknowledgement. */
    private void reproduceOverlappingDelivery() {
        // 1. The existing peer owns the queue and dispatches HEAD, but its processor has not replied.
        KeyspaceHelper peerKeys = new KeyspaceHelper(configuration.configuration(), PEER);
        QueueConsumerRunner peer = new QueueConsumerRunner(vertx, redisService, metrics, stats, peerKeys,
                configuration, exceptions, collector, queues, consumers);
        peer.getMyQueues().put(QUEUE, new QueueProcessingState(QueueState.READY, 0));
        Future<Void> first = peer.consume(QUEUE);
        assertEquals(1, peeks.size());
        peeks.get(0).complete(response(items.getFirst()));
        assertEquals(1, dispatched.size());

        // 2. The peer stalls (e.g. a long pause) and its lease expires while HEAD is still being processed.
        owner.set(null);
        // 3. The newcomer takes over and starts another read while the original request is still in flight.
        registry.registerQueue(QUEUE);
        assertEquals(NEWCOMER, owner.get());
        assertEquals(2, peeks.size());
        peeks.get(1).complete(response(items.getFirst()));

        // Both reads returned HEAD. NEXT is still queued and has never been sent to the processor.
        assertEquals(List.of(HEAD, HEAD), dispatchedPayloads());
        assertEquals(List.of(HEAD, NEXT), new ArrayList<>(items));
        assertFalse(first.isComplete());
        assertTrue(popped.isEmpty());

        // 4. The old owner's late success acknowledges HEAD.
        completeSuccessfully(replies.get(0));
        assertTrue(first.succeeded());
        assertEquals(List.of(NEXT), new ArrayList<>(items));
        // 5. The new owner's success acknowledges HEAD again, which is no longer at the head of the queue.
        completeSuccessfully(replies.get(1));
    }

    private List<String> dispatchedPayloads() {
        return dispatched.stream().map(message -> message.getString("payload")).collect(Collectors.toList());
    }

    private static void completeSuccessfully(Handler<AsyncResult<Message<JsonObject>>> reply) {
        // Use the ordinary processor success envelope; no timeout, failure or retry is involved.
        @SuppressWarnings("unchecked")
        Message<JsonObject> message = mock(Message.class);
        when(message.body()).thenReturn(new JsonObject().put("status", "ok"));
        reply.handle(Future.succeededFuture(message));
    }

    private static Response textResponse(String value) {
        Response response = mock(Response.class);
        when(response.toString()).thenReturn(value);
        return response;
    }

    private static Response response(String value) {
        if (value == null) {
            return null;
        }
        Response response = mock(Response.class);
        when(response.toString()).thenReturn(value);
        when(response.toLong()).thenReturn(Long.parseLong(value.matches("\\d+") ? value : "0"));
        when(response.toInteger()).thenReturn(Integer.parseInt(value.matches("\\d+") ? value : "0"));
        return response;
    }
}
