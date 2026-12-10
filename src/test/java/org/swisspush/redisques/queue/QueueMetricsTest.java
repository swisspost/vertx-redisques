package org.swisspush.redisques.queue;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Vertx;
import io.vertx.redis.client.Response;
import org.junit.Test;
import org.swisspush.redisques.lock.Lock;
import org.swisspush.redisques.util.MetricMeter;
import org.swisspush.redisques.util.MetricTags;
import org.swisspush.redisques.util.RedisquesConfiguration;
import org.swisspush.redisques.util.RedisquesConfigurationProvider;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.swisspush.redisques.exception.RedisQuesExceptionFactory.newThriftyExceptionFactory;

public class QueueMetricsTest {

    @Test
    public void stopSucceedsWhenMetricsAreDisabled() {
        RedisquesConfigurationProvider configurationProvider = mock(RedisquesConfigurationProvider.class);
        when(configurationProvider.configuration()).thenReturn(
                RedisquesConfiguration.with().micrometerMetricsEnabled(false).build());

        RedisService redisService = mock(RedisService.class);
        Response scriptExists = mock(Response.class);
        Response exists = mock(Response.class);
        when(scriptExists.get(0)).thenReturn(exists);
        when(exists.toLong()).thenReturn(1L);
        when(redisService.script(anyString(), anyString())).thenReturn(Future.succeededFuture(scriptExists));
        QueueMetrics queueMetrics = new QueueMetrics(mock(Vertx.class), mock(KeyspaceHelper.class), redisService,
                null, configurationProvider, newThriftyExceptionFactory());
        queueMetrics.initMicrometerMetrics();

        assertTrue(queueMetrics.stop().succeeded());
    }

    @Test
    public void dequeueCounterConflictDoesNotJoinOwnerOrLeakOnRetry() {
        MeterRegistry registry = new SimpleMeterRegistry();
        Vertx vertx = immediateTimerVertx();
        String identifier = "dequeue-conflict";
        QueueMetrics queueMetrics = configuredMetrics(vertx, registry, identifier, 60);
        Gauge conflict = Gauge.builder(MetricMeter.DEQUEUE.getId(), new AtomicInteger(), AtomicInteger::get)
                .tag(MetricTags.IDENTIFIER.getId(), identifier).register(registry);

        try {
            try {
                queueMetrics.initMicrometerMetrics();
                fail("expected dequeue counter registration to conflict");
            } catch (IllegalArgumentException expected) {
                // The conflicting meter must be detected before joining the shared owner.
            }
            assertEquals("failed initialization leaves only the conflicting meter", 1, registry.getMeters().size());
            verify(vertx, never()).setPeriodic(anyLong(), any());

            registry.remove(conflict);
            queueMetrics.initMicrometerMetrics();
            assertEquals(5, registry.getMeters().stream().filter(meter -> meter instanceof Gauge).count());
            assertTrue(queueMetrics.stop().succeeded());
            assertTrue(registry.getMeters().stream().noneMatch(meter -> meter instanceof Gauge));
            verify(vertx, times(1)).setPeriodic(anyLong(), any());
            verify(vertx, times(1)).cancelTimer(anyLong());
        } finally {
            registry.remove(conflict);
            queueMetrics.stop();
        }
    }

    @Test
    public void unscheduledOwnerDoesNotRequireLocalHostnameResolution() throws Exception {
        Path hostsFile = Files.createTempFile("redisques-hosts-", ".txt");
        try {
            Files.write(hostsFile, Arrays.asList("127.0.0.1 localhost", "::1 localhost"), StandardCharsets.UTF_8);
            String java = Paths.get(System.getProperty("java.home"), "bin", "java").toString();
            String classPath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
            Process process = new ProcessBuilder(java, "-Djdk.net.hosts.file=" + hostsFile,
                    "-cp", classPath, QueueMetricsTest.class.getName(), "unscheduled-owner-probe")
                    .redirectErrorStream(true)
                    .start();
            if (!process.waitFor(10, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                fail("unscheduled owner probe did not exit");
            }
            String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            assertEquals("unscheduled owner should not construct a hostname-dependent collector: " + output,
                    0, process.exitValue());
        } finally {
            Files.deleteIfExists(hostsFile);
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 1 || !"unscheduled-owner-probe".equals(args[0])) return;

        MeterRegistry registry = new SimpleMeterRegistry();
        Vertx vertx = mock(Vertx.class);
        when(vertx.getOrCreateContext()).thenReturn(mock(Context.class));
        QueueMetrics queueMetrics = configuredMetrics(vertx, registry, "unscheduled-host", 0);
        try {
            queueMetrics.initMicrometerMetrics();
            queueMetrics.setConsumerCounter(3);
            Gauge consumers = registry.get(MetricMeter.QUEUE_CONSUMER_COUNT.getId())
                    .tag(MetricTags.IDENTIFIER.getId(), "unscheduled-host").gauge();
            if (consumers.value() != 3.0) throw new AssertionError("unscheduled consumer count was not recorded");
            queueMetrics.stop().toCompletionStage().toCompletableFuture().get(3, TimeUnit.SECONDS);
            if (registry.getMeters().stream().anyMatch(meter -> meter instanceof Gauge)) {
                throw new AssertionError("unscheduled owner gauges were not removed");
            }
            verify(vertx, never()).setPeriodic(anyLong(), any());
            try {
                java.net.InetAddress.getLocalHost();
                throw new AssertionError("controlled hosts file still resolved the system hostname");
            } catch (java.net.UnknownHostException expected) {
                // Confirms the child JVM really is running with an unresolved local hostname.
            }
        } finally {
            queueMetrics.stop();
        }
    }

    private static Vertx immediateTimerVertx() {
        Vertx vertx = mock(Vertx.class);
        Context context = mock(Context.class);
        when(vertx.getOrCreateContext()).thenReturn(context);
        doAnswer(invocation -> {
            ((Handler<Void>) invocation.getArgument(0)).handle(null);
            return null;
        }).when(context).runOnContext(any());
        when(vertx.setPeriodic(anyLong(), any())).thenReturn(1L);
        when(vertx.cancelTimer(anyLong())).thenReturn(true);
        return vertx;
    }

    private static QueueMetrics configuredMetrics(Vertx vertx, MeterRegistry registry, String identifier, int interval) {
        RedisquesConfiguration configuration = mock(RedisquesConfiguration.class);
        when(configuration.getMicrometerMetricsEnabled()).thenReturn(true);
        when(configuration.getMicrometerMetricsIdentifier()).thenReturn(identifier);
        when(configuration.getMetricRefreshPeriod()).thenReturn(interval);
        RedisquesConfigurationProvider provider = mock(RedisquesConfigurationProvider.class);
        when(provider.configuration()).thenReturn(configuration);
        KeyspaceHelper helper = mock(KeyspaceHelper.class);
        when(helper.getAddress()).thenReturn("ops");
        when(helper.getQueuesKey()).thenReturn("queues");
        when(helper.getQueuesPrefix()).thenReturn("queues:");
        when(helper.getVerticleUid()).thenReturn("queue-metrics-test");
        when(helper.getMetricsCollectorAddress()).thenReturn("metrics-state");
        return new QueueMetrics(vertx, helper, mock(RedisService.class), registry, provider, mock(Lock.class));
    }
}
