package org.swisspush.redisques.action;

import io.vertx.core.eventbus.Message;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.unit.junit.VertxUnitRunner;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.slf4j.Logger;
import org.swisspush.redisques.util.QueueConfigurationProvider;
import org.swisspush.redisques.util.RedisquesAPI;

/**
 * Tests for {@link SetPerQueueConfigurationAction} class.
 *
 * @author <a href="https://github.com/mcweba">Marc-André Weber</a>
 */
@RunWith(VertxUnitRunner.class)
public class SetPerQueueConfigurationActionTest {
    private QueueConfigurationProvider queueConfigurationProvider = Mockito.mock(QueueConfigurationProvider.class);
    private SetPerQueueConfigurationAction action = new SetPerQueueConfigurationAction(queueConfigurationProvider, Mockito.mock(Logger.class));

    @Test
    public void testQueueConfigurationAction() {
        Message<JsonObject> message = Mockito.mock(Message.class);
        JsonObject payload = new JsonObject();
        JsonArray jsonArray = new JsonArray();
        jsonArray.add(10);
        jsonArray.add(20);
        payload.put("retryIntervals", jsonArray);

        payload.put("maxQueueEntries", 11);
        payload.put("enqueueDelayFactorMillis", 22);
        payload.put("enqueueMaxDelayMillis", 33);
        JsonObject config = RedisquesAPI.buildSetPerQueueConfiguration("test-rule", "my-queue", payload);
        Mockito.when(message.body()).thenReturn(config);
        action.execute(message);

        Mockito.verify(queueConfigurationProvider).updateQueueConfiguration("test-rule", payload);
    }

    @Test
    public void testInvalidQueueConfigurationRepliesError() {
        Message<JsonObject> message = Mockito.mock(Message.class);
        JsonObject payload = new JsonObject().put(RedisquesAPI.PER_QUEUE_CONFIG_PRIORITY, 101);
        Mockito.when(message.body()).thenReturn(RedisquesAPI.buildSetPerQueueConfiguration("test-rule", "my-queue", payload));
        Mockito.doThrow(new IllegalArgumentException("priority must be between 0 and 100 but is 101"))
                .when(queueConfigurationProvider).updateQueueConfiguration(Mockito.eq("test-rule"), Mockito.any());

        action.execute(message);

        ArgumentCaptor<JsonObject> reply = ArgumentCaptor.forClass(JsonObject.class);
        Mockito.verify(message).reply(reply.capture());
        Assert.assertEquals(RedisquesAPI.ERROR, reply.getValue().getString(RedisquesAPI.STATUS));
        Assert.assertTrue(reply.getValue().getString(RedisquesAPI.MESSAGE).contains("priority"));
    }
}
