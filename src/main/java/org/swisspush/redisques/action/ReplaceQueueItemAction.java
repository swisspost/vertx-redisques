package org.swisspush.redisques.action;

import io.vertx.core.Vertx;
import io.vertx.core.eventbus.Message;
import io.vertx.core.json.JsonObject;
import org.slf4j.Logger;
import org.swisspush.redisques.exception.RedisQuesExceptionFactory;
import org.swisspush.redisques.handler.ReplaceQueueItemHandler;
import org.swisspush.redisques.queue.KeyspaceHelper;
import org.swisspush.redisques.queue.RedisService;

import org.swisspush.redisques.util.QueueConfigurationProvider;
import org.swisspush.redisques.util.QueueStatisticsCollector;
import org.swisspush.redisques.util.RedisquesConfigurationProvider;

import static org.swisspush.redisques.util.RedisquesAPI.*;

/**
 * Replaces the item at {@code payload.index} in {@code payload.queuename}
 * with the payload in {@code payload.buffer}. Index zero selects the head.
 * <p>
 * The event bus action does not check for a lock. Pause consumption before
 * editing a live queue to avoid replacing a different item if the head moves.
 * An out-of-range index returns {@code status} set to {@code error}.
 *
 * @see org.swisspush.redisques.util.RedisquesAPI#buildReplaceQueueItemOperation(String, int, String)
 * @see PutLockAction
 */
public class ReplaceQueueItemAction extends AbstractQueueAction {

    public ReplaceQueueItemAction(
            Vertx vertx, RedisService redisService, KeyspaceHelper keyspaceHelper,
            QueueConfigurationProvider queueConfigurationProvider,
            RedisquesConfigurationProvider redisquesConfigurationProvider,
            RedisQuesExceptionFactory exceptionFactory,
            QueueStatisticsCollector queueStatisticsCollector, Logger log
    ) {
        super(vertx, redisService, keyspaceHelper, queueConfigurationProvider,
                redisquesConfigurationProvider, exceptionFactory, queueStatisticsCollector, log);
    }

    @Override
    public void execute(Message<JsonObject> event) {
        String keyReplaceItem = keyspaceHelper.getQueuesPrefix() + event.body().getJsonObject(PAYLOAD).getString(QUEUENAME);
        int indexReplaceItem = event.body().getJsonObject(PAYLOAD).getInteger(INDEX);
        String bufferReplaceItem = event.body().getJsonObject(PAYLOAD).getString(BUFFER);
        redisService.lset(keyReplaceItem, String.valueOf(indexReplaceItem),
                bufferReplaceItem).onComplete(response -> new ReplaceQueueItemHandler(event, exceptionFactory).handle(response));
    }

}
