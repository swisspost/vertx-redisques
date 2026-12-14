package org.swisspush.redisques;

import io.vertx.core.AbstractVerticle;
import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.Message;
import io.vertx.core.http.HttpServer;
import io.vertx.core.json.JsonObject;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.swisspush.redisques.queue.QueueRegistryService;
import org.swisspush.redisques.queue.QueueMetrics;
import org.swisspush.redisques.util.MessageConsumerManager;
import org.swisspush.redisques.util.DefaultRedisquesConfigurationProvider;
import org.swisspush.redisques.util.DefaultMemoryUsageProvider;
import org.swisspush.redisques.util.RedisquesAPI;
import org.swisspush.redisques.util.ShutdownDeadline;

import java.lang.reflect.Field;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

public class RedisQuesShutdownTest {
    private Vertx vertx;
    private Context ownerContext;
    private RedisQues redisQues;
    private QueueRegistryService registry;
    private MessageConsumerManager consumerManager;

    @Before
    public void setUp() throws Exception {
        vertx = Vertx.vertx();
        redisQues = new RedisQues();
        registry = mock(QueueRegistryService.class);
        consumerManager = mock(MessageConsumerManager.class);
        setField(AbstractVerticle.class, redisQues, "vertx", vertx);
        ownerContext = vertx.getOrCreateContext();
        setField(AbstractVerticle.class, redisQues, "context", ownerContext);
        setField(RedisQues.class, redisQues, "queueRegistryService", registry);
        setField(RedisQues.class, redisQues, "consumerManager", consumerManager);
    }

    @After
    public void tearDown() throws Exception {
        if (vertx != null) {
            CountDownLatch closed = new CountDownLatch(1);
            vertx.close().onComplete(ignored -> closed.countDown());
            assertTrue("Vert.x did not close", closed.await(3, TimeUnit.SECONDS));
        }
    }

    @Test
    public void applicationAndNativeStopShareOneLifecycleAndOriginalCleanupFuture() throws Exception {
        Promise<Void> consumerUnregistration = Promise.promise();
        when(registry.stop(any(ShutdownDeadline.class))).thenReturn(Future.succeededFuture());
        when(consumerManager.unregisterAll()).thenReturn(consumerUnregistration.future());

        Future<Void> applicationStop = redisQues.shutdown(2_000);
        Promise<Void> nativeStop = Promise.promise();
        redisQues.stop(nativeStop);
        assertSame("subsequent application stop calls share the original future",
                applicationStop, redisQues.shutdown(5_000));
        assertFalse("shutdown waits for the original consumer cleanup", applicationStop.isComplete());
        verify(registry, timeout(3_000).times(1)).stop(any(ShutdownDeadline.class));
        verify(consumerManager, times(1)).unregisterAll();

        consumerUnregistration.complete();
        awaitFuture(applicationStop, "application shutdown completion");
        awaitFuture(nativeStop.future(), "native stop completion");
        assertTrue(applicationStop.succeeded());
        assertTrue(nativeStop.future().succeeded());
        verify(consumerManager, times(1)).unregisterAll();
    }

    @Test
    public void deadlineFailsSharedApplicationAndNativeStopWhileOriginalUnregisterIsHeld() throws Exception {
        Promise<Void> consumerUnregistration = Promise.promise();
        AtomicReference<Context> registryStopContext = new AtomicReference<>();
        AtomicReference<Context> registryExpiryContext = new AtomicReference<>();
        doAnswer(invocation -> {
            registryStopContext.set(Vertx.currentContext());
            return Future.succeededFuture();
        }).when(registry).stop(any(ShutdownDeadline.class));
        doAnswer(invocation -> {
            registryExpiryContext.set(Vertx.currentContext());
            return null;
        }).when(registry).expireStop(any(ShutdownDeadline.ShutdownTimeoutException.class));
        when(consumerManager.unregisterAll()).thenReturn(consumerUnregistration.future());

        Future<Void> applicationStop = redisQues.shutdown(100);
        Promise<Void> nativeStop = Promise.promise();
        redisQues.stop(nativeStop);
        assertSame("later timeout values cannot extend the first deadline",
                applicationStop, redisQues.shutdown(5_000));

        verify(registry, timeout(3_000).times(1)).stop(any(ShutdownDeadline.class));
        assertSame("native stop enters the registry on the Vert.x owner context", ownerContext, registryStopContext.get());
        awaitFuture(applicationStop, "bounded shutdown deadline");
        awaitFuture(nativeStop.future(), "native stop deadline result");
        assertTrue(applicationStop.failed());
        assertTrue(applicationStop.cause() instanceof ShutdownDeadline.ShutdownTimeoutException);
        assertTrue(nativeStop.future().failed());
        verify(registry, times(1)).stop(any(ShutdownDeadline.class));
        assertSame("native timeout cleanup stays on the Vert.x owner context", ownerContext, registryExpiryContext.get());
        verify(consumerManager, times(1)).unregisterAll();

        // A late unregister completion cannot turn the already-timed-out lifecycle into success.
        consumerUnregistration.complete();
        assertTrue(applicationStop.failed());
    }

    @Test
    public void invalidShutdownTimeoutDoesNotInitiateLifecycle() {
        Future<Void> stop = redisQues.shutdown(0);

        assertTrue(stop.failed());
        verifyNoInteractions(registry, consumerManager);
    }

    @Test
    public void eventBusStopRepliesOnlyAfterSuccessfulFullShutdown() throws Exception {
        Promise<Void> registryDrain = Promise.promise();
        when(registry.stop(any(ShutdownDeadline.class))).thenReturn(registryDrain.future());
        when(consumerManager.unregisterAll()).thenReturn(Future.succeededFuture());
        Message<JsonObject> request = mock(Message.class);
        when(request.body()).thenReturn(RedisquesAPI.buildStopOperation(2_000));
        when(request.replyAddress()).thenReturn("test-reply");
        CountDownLatch replied = new CountDownLatch(1);
        AtomicReference<JsonObject> replyBody = new AtomicReference<>();
        doAnswer(invocation -> {
            replyBody.set(invocation.getArgument(0));
            replied.countDown();
            return request;
        }).when(request).reply(any(JsonObject.class));

        operationsHandler().handle(request);
        verify(request, never()).reply(any(JsonObject.class));
        registryDrain.complete();

        assertTrue("stop reply should follow the full lifecycle", replied.await(3, TimeUnit.SECONDS));
        assertEquals(RedisquesAPI.OK, replyBody.get().getString(RedisquesAPI.STATUS));
    }

    @Test
    public void eventBusStopRepliesWithFailureWhenRegistryShutdownFails() throws Exception {
        Promise<Void> registryDrain = Promise.promise();
        when(registry.stop(any(ShutdownDeadline.class))).thenReturn(registryDrain.future());
        when(consumerManager.unregisterAll()).thenReturn(Future.succeededFuture());
        Message<JsonObject> request = mock(Message.class);
        when(request.body()).thenReturn(RedisquesAPI.buildStopOperation(2_000));
        when(request.replyAddress()).thenReturn("test-reply");
        CountDownLatch replied = new CountDownLatch(1);
        AtomicReference<JsonObject> replyBody = new AtomicReference<>();
        doAnswer(invocation -> {
            replyBody.set(invocation.getArgument(0));
            replied.countDown();
            return request;
        }).when(request).reply(any(JsonObject.class));

        operationsHandler().handle(request);
        registryDrain.fail("registry release failed");

        assertTrue("failed stop should still reply", replied.await(3, TimeUnit.SECONDS));
        assertEquals(RedisquesAPI.ERROR, replyBody.get().getString(RedisquesAPI.STATUS));
        assertTrue(replyBody.get().getString(RedisquesAPI.MESSAGE).contains("registry release failed"));
    }

    @Test
    public void eventBusStopRejectsMalformedTimeoutWithoutStartingShutdown() throws Exception {
        List<JsonObject> invalid = List.of(
                new JsonObject().put(RedisquesAPI.OPERATION, "stop").put(RedisquesAPI.PAYLOAD, "bad payload"),
                RedisquesAPI.buildOperation(RedisquesAPI.QueueOperation.stop,
                        new JsonObject().put(RedisquesAPI.SHUTDOWN_TIMEOUT_MS, "1000")),
                RedisquesAPI.buildOperation(RedisquesAPI.QueueOperation.stop,
                        new JsonObject().put(RedisquesAPI.SHUTDOWN_TIMEOUT_MS, true)),
                RedisquesAPI.buildOperation(RedisquesAPI.QueueOperation.stop,
                        new JsonObject().put(RedisquesAPI.SHUTDOWN_TIMEOUT_MS, 1.5)),
                RedisquesAPI.buildStopOperation(0),
                RedisquesAPI.buildStopOperation(-1),
                RedisquesAPI.buildStopOperation(Long.MAX_VALUE)
        );
        for (JsonObject operation : invalid) {
            JsonObject reply = sendStopOperation(operation);
            assertEquals(RedisquesAPI.ERROR, reply.getString(RedisquesAPI.STATUS));
        }
        verifyNoInteractions(registry, consumerManager);

        when(registry.stop(any(ShutdownDeadline.class))).thenReturn(Future.succeededFuture());
        when(consumerManager.unregisterAll()).thenReturn(Future.succeededFuture());
        JsonObject reply = sendStopOperation(RedisquesAPI.buildStopOperation(1_000));
        assertEquals(RedisquesAPI.OK, reply.getString(RedisquesAPI.STATUS));
        verify(registry, times(1)).stop(any(ShutdownDeadline.class));
        verify(consumerManager, times(1)).unregisterAll();
    }

    @Test
    public void timeoutDiagnosticsIdentifyHeldConsumerUnregistration() throws Exception {
        Promise<Void> consumerUnregistration = Promise.promise();
        when(registry.stop(any(ShutdownDeadline.class))).thenReturn(Future.succeededFuture());
        when(consumerManager.unregisterAll()).thenReturn(consumerUnregistration.future());

        Future<Void> stop = redisQues.shutdown(500);
        awaitFuture(stop, "shutdown deadline with consumer unregistration held");

        assertTrue(stop.failed());
        assertTrue(stop.cause() instanceof ShutdownDeadline.ShutdownTimeoutException);
        ShutdownDeadline.ShutdownTimeoutException timeout = (ShutdownDeadline.ShutdownTimeoutException) stop.cause();
        assertTrue(timeout.getDiagnostics().contains("consumer unregister future pending"));
        consumerUnregistration.complete();
    }

    @Test
    public void consumerUnregistrationFailureFailsTheSharedShutdown() throws Exception {
        when(registry.stop(any(ShutdownDeadline.class))).thenReturn(Future.succeededFuture());
        when(consumerManager.unregisterAll()).thenReturn(Future.failedFuture("consumer unregister failed"));

        Future<Void> stop = redisQues.shutdown(2_000);
        awaitFuture(stop, "failed consumer unregistration");

        assertTrue(stop.failed());
        assertTrue(stop.cause().getMessage().contains("consumer unregister failed"));
        assertSame(stop, redisQues.shutdown());
        verify(consumerManager, times(1)).unregisterAll();
    }

    @Test
    public void timeoutDiagnosticsIdentifyHeldConfigurationRelease() throws Exception {
        Promise<Void> configurationRelease = Promise.promise();
        DefaultRedisquesConfigurationProvider acquiredProvider = mock(DefaultRedisquesConfigurationProvider.class);
        when(registry.stop(any(ShutdownDeadline.class))).thenReturn(Future.succeededFuture());
        when(consumerManager.unregisterAll()).thenReturn(Future.succeededFuture());
        when(acquiredProvider.release()).thenReturn(configurationRelease.future());
        setField(RedisQues.class, redisQues, "configurationProvider", acquiredProvider);
        setField(RedisQues.class, redisQues, "configurationProviderAcquired", true);

        Future<Void> stop = redisQues.shutdown(500);
        awaitFuture(stop, "shutdown deadline with configuration release held");

        assertTrue(stop.failed());
        assertTrue(stop.cause() instanceof ShutdownDeadline.ShutdownTimeoutException);
        ShutdownDeadline.ShutdownTimeoutException timeout = (ShutdownDeadline.ShutdownTimeoutException) stop.cause();
        assertTrue(timeout.getDiagnostics().contains("configuration release future pending"));
        configurationRelease.complete();
        verify(acquiredProvider, times(1)).release();
    }

    @Test
    public void shutdownWaitsForPendingHttpStartupThenClosesListenerOnce() throws Exception {
        Promise<HttpServer> startup = Promise.promise();
        Promise<Void> listenerClose = Promise.promise();
        HttpServer server = mock(HttpServer.class);
        when(server.close()).thenReturn(listenerClose.future());
        when(registry.stop(any(ShutdownDeadline.class))).thenReturn(Future.succeededFuture());
        when(consumerManager.unregisterAll()).thenReturn(Future.succeededFuture());
        setField(RedisQues.class, redisQues, "httpServerStartFuture", startup.future());

        Future<Void> stop = redisQues.shutdown(2_000);
        verify(server, never()).close();
        startup.complete(server);
        verify(server, timeout(3_000).times(1)).close();
        assertFalse("shutdown waits for the actual listener close", stop.isComplete());
        assertSame(stop, redisQues.shutdown(5_000));

        listenerClose.complete();
        awaitFuture(stop, "HTTP listener close");
        assertTrue(stop.succeeded());
        verify(server, times(1)).close();
    }

    @Test
    public void timeoutInitiatesHeldHttpCloseAndReportsIt() throws Exception {
        Promise<Void> listenerClose = Promise.promise();
        HttpServer server = mock(HttpServer.class);
        when(server.close()).thenReturn(listenerClose.future());
        when(registry.stop(any(ShutdownDeadline.class))).thenReturn(Future.succeededFuture());
        when(consumerManager.unregisterAll()).thenReturn(Future.succeededFuture());
        setField(RedisQues.class, redisQues, "httpServerStartFuture", Future.succeededFuture(server));

        Future<Void> stop = redisQues.shutdown(150);
        awaitFuture(stop, "shutdown deadline while HTTP close is held");
        assertTrue(stop.failed());
        assertTrue(stop.cause() instanceof ShutdownDeadline.ShutdownTimeoutException);
        assertTrue(((ShutdownDeadline.ShutdownTimeoutException) stop.cause()).getDiagnostics()
                .contains("HTTP server close future pending"));
        verify(server, times(1)).close();
        listenerClose.complete();
    }

    @Test
    public void injectedDefaultMemoryProviderIsNotStoppedAsOwnedResource() throws Exception {
        DefaultMemoryUsageProvider injectedProvider = mock(DefaultMemoryUsageProvider.class);
        setField(RedisQues.class, redisQues, "memoryUsageProvider", injectedProvider);
        when(registry.stop(any(ShutdownDeadline.class))).thenReturn(Future.succeededFuture());
        when(consumerManager.unregisterAll()).thenReturn(Future.succeededFuture());

        Future<Void> stop = redisQues.shutdown(2_000);
        awaitFuture(stop, "shutdown with injected memory provider");

        assertTrue(stop.succeeded());
        verifyNoInteractions(injectedProvider);
    }

    @Test
    public void shutdownWaitsForOwnedBackgroundStops() throws Exception {
        Promise<Void> memoryStop = Promise.promise();
        Promise<Void> metricsStop = Promise.promise();
        DefaultMemoryUsageProvider ownedProvider = mock(DefaultMemoryUsageProvider.class);
        QueueMetrics metrics = mock(QueueMetrics.class);
        when(ownedProvider.stop()).thenReturn(memoryStop.future());
        when(metrics.stop()).thenReturn(metricsStop.future());
        when(registry.stop(any(ShutdownDeadline.class))).thenReturn(Future.succeededFuture());
        when(consumerManager.unregisterAll()).thenReturn(Future.succeededFuture());
        setField(RedisQues.class, redisQues, "ownedDefaultMemoryUsageProvider", ownedProvider);
        setField(RedisQues.class, redisQues, "queueMetrics", metrics);

        Future<Void> stop = redisQues.shutdown(2_000);
        verify(ownedProvider, timeout(3_000).times(1)).stop();
        verify(metrics, timeout(3_000).times(1)).stop();
        assertFalse("shutdown waits for owned in-flight polling", stop.isComplete());
        memoryStop.complete();
        assertFalse("shutdown waits for the owned metrics stop", stop.isComplete());
        metricsStop.complete();
        awaitFuture(stop, "owned background stop completion");
        assertTrue(stop.succeeded());
        verify(ownedProvider, times(1)).stop();
        verify(metrics, times(1)).stop();
    }

    @Test
    public void httpListenerCloseFailureFailsShutdownAfterCleanupAttempt() throws Exception {
        HttpServer server = mock(HttpServer.class);
        when(server.close()).thenReturn(Future.failedFuture("HTTP close failed"));
        when(registry.stop(any(ShutdownDeadline.class))).thenReturn(Future.succeededFuture());
        when(consumerManager.unregisterAll()).thenReturn(Future.succeededFuture());
        setField(RedisQues.class, redisQues, "httpServerStartFuture", Future.succeededFuture(server));

        Future<Void> stop = redisQues.shutdown(2_000);
        awaitFuture(stop, "HTTP close failure");

        assertTrue(stop.failed());
        assertTrue(stop.cause().getMessage().contains("HTTP close failed"));
        verify(consumerManager, times(1)).unregisterAll();
        verify(server, times(1)).close();
    }

    @Test
    public void invalidShutdownTimeoutDoesNotStartLifecycle() {
        Future<Void> stop = redisQues.shutdown(0);

        assertTrue(stop.failed());
        verifyNoInteractions(registry, consumerManager);
    }

    private static void setField(Class<?> declaringClass, Object instance, String name, Object value) throws Exception {
        Field field = declaringClass.getDeclaredField(name);
        field.setAccessible(true);
        field.set(instance, value);
    }

    @SuppressWarnings("unchecked")
    private Handler<Message<JsonObject>> operationsHandler() throws Exception {
        java.lang.reflect.Method method = RedisQues.class.getDeclaredMethod("operationsHandler");
        method.setAccessible(true);
        return (Handler<Message<JsonObject>>) method.invoke(redisQues);
    }

    private JsonObject sendStopOperation(JsonObject operation) throws Exception {
        Message<JsonObject> request = mock(Message.class);
        when(request.body()).thenReturn(operation);
        when(request.replyAddress()).thenReturn("test-reply");
        CountDownLatch replied = new CountDownLatch(1);
        AtomicReference<JsonObject> replyBody = new AtomicReference<>();
        doAnswer(invocation -> {
            replyBody.set(invocation.getArgument(0));
            replied.countDown();
            return request;
        }).when(request).reply(any(JsonObject.class));
        operationsHandler().handle(request);
        assertTrue("stop request did not receive a status reply", replied.await(3, TimeUnit.SECONDS));
        return replyBody.get();
    }

    private static void awaitFuture(Future<?> future, String description) throws InterruptedException {
        CountDownLatch completed = new CountDownLatch(1);
        future.onComplete(ignored -> completed.countDown());
        assertTrue("Timed out waiting for " + description, completed.await(3, TimeUnit.SECONDS));
    }
}
