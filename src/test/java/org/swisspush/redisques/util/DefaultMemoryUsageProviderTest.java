package org.swisspush.redisques.util;

import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.ext.unit.TestContext;
import io.vertx.ext.unit.junit.VertxUnitRunner;
import io.vertx.redis.client.RedisAPI;
import io.vertx.redis.client.Response;
import io.vertx.redis.client.impl.types.BulkType;
import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.swisspush.redisques.queue.RedisService;

import java.time.Duration;
import java.util.Collections;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.CoreMatchers.equalTo;
import static org.junit.Assert.assertSame;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;


/**
 * Tests for {@link DefaultMemoryUsageProvider} class.
 *
 * @author <a href="https://github.com/mcweba">Marc-André Weber</a>
 */
@RunWith(VertxUnitRunner.class)
public class DefaultMemoryUsageProviderTest {

    private DefaultMemoryUsageProvider memoryUsageProvider;
    private RedisAPI redisAPI;
    private RedisProvider redisProvider;
    private RedisService redisService;

    private Vertx vertx;

    private static final String REDIS_INFO_50_NOVALUES = "# Memory\n" +
            "used_memory_rss:688272\n" +
            "used_memory_rss_human:672.14K\n" +
            "used_memory_peak:3765568\n" +
            "used_memory_peak_human:3.59M\n" +
            "total_system_memory:3953926144\n" +
            "total_system_memory_human:3.68G\n" +
            "used_memory_lua:34816\n" +
            "used_memory_lua_human:34.00K\n" +
            "maxmemory:0\n" +
            "maxmemory_human:0B\n" +
            "maxmemory_policy:noeviction\n" +
            "mem_fragmentation_ratio:0.95\n" +
            "mem_allocator:jemalloc-3.6.0\n";
    private static final String REDIS_INFO_50_PCT = "# Memory\n" +
            "used_memory:1997802672\n" +
            "used_memory_human:1.86G\n" +
            "used_memory_rss:688272\n" +
            "used_memory_rss_human:672.14K\n" +
            "used_memory_peak:3765568\n" +
            "used_memory_peak_human:3.59M\n" +
            "total_system_memory:3953926144\n" +
            "total_system_memory_human:3.68G\n" +
            "used_memory_lua:34816\n" +
            "used_memory_lua_human:34.00K\n" +
            "maxmemory:0\n" +
            "maxmemory_human:0B\n" +
            "maxmemory_policy:noeviction\n" +
            "mem_fragmentation_ratio:0.95\n" +
            "mem_allocator:jemalloc-3.6.0\n";

    private static final String REDIS_INFO_0_PCT = "# Memory\n" +
            "used_memory:0\n" +
            "used_memory_human:0G\n" +
            "used_memory_rss:688272\n" +
            "used_memory_rss_human:672.14K\n" +
            "used_memory_peak:3765568\n" +
            "used_memory_peak_human:3.59M\n" +
            "total_system_memory:3953926144\n" +
            "total_system_memory_human:3.68G\n" +
            "used_memory_lua:34816\n" +
            "used_memory_lua_human:34.00K\n" +
            "maxmemory:0\n" +
            "maxmemory_human:0B\n" +
            "maxmemory_policy:noeviction\n" +
            "mem_fragmentation_ratio:0.95\n" +
            "mem_allocator:jemalloc-3.6.0\n";

    private static final String REDIS_INFO_100_PCT = "# Memory\n" +
            "used_memory:3953916142\n" +
            "used_memory_human:3.68G\n" +
            "used_memory_rss:688272\n" +
            "used_memory_rss_human:672.14K\n" +
            "used_memory_peak:3765568\n" +
            "used_memory_peak_human:3.59M\n" +
            "total_system_memory:3953926144\n" +
            "total_system_memory_human:3.68G\n" +
            "used_memory_lua:34816\n" +
            "used_memory_lua_human:34.00K\n" +
            "maxmemory:0\n" +
            "maxmemory_human:0B\n" +
            "maxmemory_policy:noeviction\n" +
            "mem_fragmentation_ratio:0.95\n" +
            "mem_allocator:jemalloc-3.6.0\n";

    private static final String REDIS_INFO_MAXMEMORY_50_PCT = "# Memory\n" +
            "used_memory:1997802672\n" +
            "used_memory_human:1.86G\n" +
            "used_memory_rss:688272\n" +
            "used_memory_rss_human:672.14K\n" +
            "used_memory_peak:3765568\n" +
            "used_memory_peak_human:3.59M\n" +
            "used_memory_lua:34816\n" +
            "used_memory_lua_human:34.00K\n" +
            "maxmemory:3953926144\n" +
            "maxmemory_human:3.68G\n" +
            "maxmemory_policy:noeviction\n" +
            "mem_fragmentation_ratio:0.95\n" +
            "mem_allocator:jemalloc-3.6.0\n";


    @Before
    public void setup(TestContext context) {
        redisAPI = Mockito.mock(RedisAPI.class);
        redisProvider = Mockito.mock(RedisProvider.class);
        when(redisProvider.redis()).thenReturn(Future.succeededFuture(redisAPI));
        redisService = new RedisService(vertx, redisProvider, Mockito.mock(RedisquesConfigurationProvider.class));
        vertx = Vertx.vertx();
    }

    @After
    public void tearDown() throws Exception {
        vertx.close().toCompletionStage().toCompletableFuture().get(10, java.util.concurrent.TimeUnit.SECONDS);
    }

    @Test
    public void testCurrentMemoryUsageError(TestContext context) {
        when(redisAPI.info(eq(Collections.singletonList("memory"))))
                .thenReturn(Future.failedFuture("Booooooooooooom"));
        memoryUsageProvider = new DefaultMemoryUsageProvider(redisService, vertx, 2);

        context.assertFalse(memoryUsageProvider.currentMemoryUsagePercentage().isPresent());
    }

    @Test
    public void testCurrentMemoryUsageNoValues(TestContext context){
        when(redisAPI.info(eq(Collections.singletonList("memory"))))
                .thenReturn(Future.succeededFuture(BulkType.create(Buffer.buffer(REDIS_INFO_50_NOVALUES), false)));
        memoryUsageProvider = new DefaultMemoryUsageProvider(redisService, vertx, 2);

        context.assertFalse(memoryUsageProvider.currentMemoryUsagePercentage().isPresent());
    }

    @Test
    public void testCurrentMemoryUsage50Pct(TestContext context){
        when(redisAPI.info(eq(Collections.singletonList("memory"))))
                .thenReturn(Future.succeededFuture(BulkType.create(Buffer.buffer(REDIS_INFO_50_PCT), false)));
        memoryUsageProvider = new DefaultMemoryUsageProvider(redisService, vertx, 2);

        Optional<Integer> currentMemoryUsagePercentage = memoryUsageProvider.currentMemoryUsagePercentage();
        context.assertTrue(currentMemoryUsagePercentage.isPresent());
        context.assertEquals(51, currentMemoryUsagePercentage.get());
    }

    @Test
    public void testCurrentMemoryUsage50PctWithMaxMemory(TestContext context){
        when(redisAPI.info(eq(Collections.singletonList("memory"))))
                .thenReturn(Future.succeededFuture(BulkType.create(Buffer.buffer(REDIS_INFO_MAXMEMORY_50_PCT), false)));
        memoryUsageProvider = new DefaultMemoryUsageProvider(redisService, vertx, 2);

        Optional<Integer> currentMemoryUsagePercentage = memoryUsageProvider.currentMemoryUsagePercentage();
        context.assertTrue(currentMemoryUsagePercentage.isPresent());
        context.assertEquals(51, currentMemoryUsagePercentage.get());
    }

    @Test
    public void testCurrentMemoryUsage0Pct(TestContext context){
        when(redisAPI.info(eq(Collections.singletonList("memory"))))
                .thenReturn(Future.succeededFuture(BulkType.create(Buffer.buffer(REDIS_INFO_0_PCT), false)));
        memoryUsageProvider = new DefaultMemoryUsageProvider(redisService, vertx, 2);

        Optional<Integer> currentMemoryUsagePercentage = memoryUsageProvider.currentMemoryUsagePercentage();
        context.assertTrue(currentMemoryUsagePercentage.isPresent());
        context.assertEquals(0, currentMemoryUsagePercentage.get());
    }

    @Test
    public void testCurrentMemoryUsage100Pct(TestContext context){
        when(redisAPI.info(eq(Collections.singletonList("memory"))))
                .thenReturn(Future.succeededFuture(BulkType.create(Buffer.buffer(REDIS_INFO_100_PCT), false)));
        memoryUsageProvider = new DefaultMemoryUsageProvider(redisService, vertx, 2);

        Optional<Integer> currentMemoryUsagePercentage = memoryUsageProvider.currentMemoryUsagePercentage();
        context.assertTrue(currentMemoryUsagePercentage.isPresent());
        context.assertEquals(100, currentMemoryUsagePercentage.get());
    }

    @Test
    public void testCurrentMemoryUsageUpdate(TestContext context){
        // simulate 100% memory usage
        when(redisAPI.info(eq(Collections.singletonList("memory"))))
                .thenReturn(Future.succeededFuture(BulkType.create(Buffer.buffer(REDIS_INFO_100_PCT), false)));
        memoryUsageProvider = new DefaultMemoryUsageProvider(redisService, vertx, 2);

        Optional<Integer> currentMemoryUsagePercentage = memoryUsageProvider.currentMemoryUsagePercentage();
        context.assertTrue(currentMemoryUsagePercentage.isPresent());
        context.assertEquals(100, currentMemoryUsagePercentage.get());

        // simulate 50% memory usage
        when(redisAPI.info(eq(Collections.singletonList("memory"))))
                .thenReturn(Future.succeededFuture(BulkType.create(Buffer.buffer(REDIS_INFO_50_PCT), false)));

        Awaitility.await().atMost(Duration.ofSeconds(3)).until(
                () -> memoryUsageProvider.currentMemoryUsagePercentage().get().equals(51), equalTo(true));
    }

    @Test
    public void stopWaitsForInitialPollAndIgnoresQueuedTimer(TestContext context) {
        Vertx mockedVertx = Mockito.mock(Vertx.class);
        RedisService mockedRedisService = Mockito.mock(RedisService.class);
        AtomicReference<Handler<Long>> timerCallback = new AtomicReference<>();
        doAnswer(invocation -> {
            timerCallback.set(invocation.getArgument(1));
            return 7L;
        }).when(mockedVertx).setPeriodic(anyLong(), any());
        Promise<Response> initialPoll = Promise.promise();
        when(mockedRedisService.info(eq(Collections.singletonList("memory"))))
                .thenReturn(initialPoll.future());

        DefaultMemoryUsageProvider provider = new DefaultMemoryUsageProvider(mockedRedisService, mockedVertx, 2);
        Future<Void> stopFuture = provider.stop();
        context.assertFalse(stopFuture.isComplete());
        assertSame(stopFuture, provider.stop());

        // A callback already queued by Vert.x must not start another Redis INFO request.
        timerCallback.get().handle(1L);
        context.assertFalse(stopFuture.isComplete());
        verify(mockedRedisService).info(eq(Collections.singletonList("memory")));

        initialPoll.complete(memoryInfoResponse());
        context.assertTrue(stopFuture.succeeded());
        verify(mockedVertx).cancelTimer(7L);
    }

    @Test
    public void stopWaitsForEveryOverlappingPollAndFailedPollSettles(TestContext context) {
        Vertx mockedVertx = Mockito.mock(Vertx.class);
        RedisService mockedRedisService = Mockito.mock(RedisService.class);
        AtomicReference<Handler<Long>> timerCallback = new AtomicReference<>();
        doAnswer(invocation -> {
            timerCallback.set(invocation.getArgument(1));
            return 8L;
        }).when(mockedVertx).setPeriodic(anyLong(), any());
        Promise<Response> firstPoll = Promise.promise();
        Promise<Response> secondPoll = Promise.promise();
        when(mockedRedisService.info(eq(Collections.singletonList("memory"))))
                .thenReturn(firstPoll.future(), secondPoll.future());

        DefaultMemoryUsageProvider provider = new DefaultMemoryUsageProvider(mockedRedisService, mockedVertx, 2);
        timerCallback.get().handle(1L);
        Future<Void> stopFuture = provider.stop();
        context.assertFalse(stopFuture.isComplete());

        firstPoll.complete(memoryInfoResponse());
        context.assertFalse(stopFuture.isComplete());
        secondPoll.fail("INFO failed");
        context.assertTrue(stopFuture.succeeded());
        verify(mockedRedisService, org.mockito.Mockito.times(2))
                .info(eq(Collections.singletonList("memory")));
    }

    @Test
    public void synchronousInfoInvocationFailureDoesNotStrandStop(TestContext context) {
        Vertx mockedVertx = Mockito.mock(Vertx.class);
        RedisService mockedRedisService = Mockito.mock(RedisService.class);
        AtomicReference<Handler<Long>> timerCallback = new AtomicReference<>();
        doAnswer(invocation -> {
            timerCallback.set(invocation.getArgument(1));
            return 9L;
        }).when(mockedVertx).setPeriodic(anyLong(), any());
        Response initialResponse = memoryInfoResponse();
        when(mockedRedisService.info(eq(Collections.singletonList("memory"))))
                .thenReturn(Future.succeededFuture(initialResponse))
                .thenThrow(new IllegalStateException("INFO invocation failed"));

        DefaultMemoryUsageProvider provider = new DefaultMemoryUsageProvider(mockedRedisService, mockedVertx, 2);
        boolean invocationFailed = false;
        try {
            timerCallback.get().handle(1L);
        } catch (IllegalStateException expected) {
            invocationFailed = true;
        }

        context.assertTrue(invocationFailed);
        context.assertTrue(provider.stop().succeeded());
    }

    @Test
    public void concurrentStopAndPollSettlementCompleteTheSameStopFuture(TestContext context) throws Exception {
        Vertx mockedVertx = Mockito.mock(Vertx.class);
        RedisService mockedRedisService = Mockito.mock(RedisService.class);
        AtomicReference<Handler<Long>> timerCallback = new AtomicReference<>();
        doAnswer(invocation -> {
            timerCallback.set(invocation.getArgument(1));
            return 10L;
        }).when(mockedVertx).setPeriodic(anyLong(), any());
        Promise<Response> heldPoll = Promise.promise();
        when(mockedRedisService.info(eq(Collections.singletonList("memory"))))
                .thenReturn(heldPoll.future());

        DefaultMemoryUsageProvider provider = new DefaultMemoryUsageProvider(mockedRedisService, mockedVertx, 2);
        CountDownLatch start = new CountDownLatch(1);
        AtomicReference<Future<Void>> stopResult = new AtomicReference<>();
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            java.util.concurrent.Future<?> stopCall = executor.submit(() -> {
                start.await();
                stopResult.set(provider.stop());
                return null;
            });
            java.util.concurrent.Future<?> pollCompletion = executor.submit(() -> {
                start.await();
                heldPoll.complete(memoryInfoResponse());
                return null;
            });
            start.countDown();
            stopCall.get(5, TimeUnit.SECONDS);
            pollCompletion.get(5, TimeUnit.SECONDS);

            assertSame(stopResult.get(), provider.stop());
            context.assertTrue(stopResult.get().succeeded());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void stopDoesNotWaitForInfoSupplierToReturn(TestContext context) throws Exception {
        Vertx mockedVertx = Mockito.mock(Vertx.class);
        RedisService mockedRedisService = Mockito.mock(RedisService.class);
        AtomicReference<Handler<Long>> timerCallback = new AtomicReference<>();
        doAnswer(invocation -> {
            timerCallback.set(invocation.getArgument(1));
            return 11L;
        }).when(mockedVertx).setPeriodic(anyLong(), any());
        CountDownLatch supplierEntered = new CountDownLatch(1);
        CountDownLatch releaseSupplier = new CountDownLatch(1);
        AtomicInteger callCount = new AtomicInteger();
        Promise<Response> heldPoll = Promise.promise();
        when(mockedRedisService.info(eq(Collections.singletonList("memory")))).thenAnswer(invocation -> {
            if (callCount.incrementAndGet() == 1) {
                return Future.succeededFuture(memoryInfoResponse());
            }
            supplierEntered.countDown();
            if (!releaseSupplier.await(5, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Timed out waiting to release INFO supplier");
            }
            return heldPoll.future();
        });

        DefaultMemoryUsageProvider provider = new DefaultMemoryUsageProvider(mockedRedisService, mockedVertx, 2);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        java.util.concurrent.Future<?> pollCall = executor.submit(() -> timerCallback.get().handle(1L));
        Future<Void> stopFuture = null;
        boolean stopReturnedWhileSupplierActive = false;
        boolean supplierWasEntered = false;
        try {
            supplierWasEntered = supplierEntered.await(5, TimeUnit.SECONDS);
            if (supplierWasEntered) {
                java.util.concurrent.Future<Future<Void>> stopCall = executor.submit(provider::stop);
                try {
                    stopFuture = stopCall.get(5, TimeUnit.SECONDS);
                    stopReturnedWhileSupplierActive = true;
                } catch (java.util.concurrent.TimeoutException ignored) {
                    // Release the supplier below before reporting a blocked stop call.
                }
            }
        } finally {
            releaseSupplier.countDown();
        }
        try {
            pollCall.get(5, TimeUnit.SECONDS);
            if (stopFuture == null) {
                stopFuture = provider.stop();
            }
            context.assertTrue(supplierWasEntered);
            context.assertTrue(stopReturnedWhileSupplierActive);
            context.assertFalse(stopFuture.isComplete());
            heldPoll.complete(memoryInfoResponse());
            context.assertTrue(stopFuture.succeeded());
        } finally {
            executor.shutdownNow();
        }
    }

    private Response memoryInfoResponse() {
        Response response = Mockito.mock(Response.class);
        when(response.toString()).thenReturn("used_memory:50\nmaxmemory:100\n");
        return response;
    }
}
