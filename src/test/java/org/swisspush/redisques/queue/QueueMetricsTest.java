package org.swisspush.redisques.queue;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.redis.client.Response;
import org.junit.Test;
import org.swisspush.redisques.util.RedisquesConfiguration;
import org.swisspush.redisques.util.RedisquesConfigurationProvider;

import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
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
}
