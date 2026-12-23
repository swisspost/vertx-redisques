package org.swisspush.redisques.action;

import io.vertx.core.Vertx;
import io.vertx.core.eventbus.Message;
import io.vertx.core.json.JsonObject;
import org.slf4j.Logger;
import org.swisspush.redisques.exception.RedisQuesExceptionFactory;
import org.swisspush.redisques.handler.GetQueueItemHandler;
import org.swisspush.redisques.queue.KeyspaceHelper;
import org.swisspush.redisques.queue.RedisService;
import org.swisspush.redisques.util.QueueConfigurationProvider;
import org.swisspush.redisques.util.QueueStatisticsCollector;
import org.swisspush.redisques.util.RedisquesConfigurationProvider;

import static org.swisspush.redisques.util.RedisquesAPI.*;

/**
 * Reads one item from {@code payload.queuename} without removing it.
 * <p>
 * Set {@code payload.index} to zero for the head of the queue. The reply
 * contains the stored payload in {@code value}. A missing queue or index
 * returns {@code status} set to {@code error}.
 *
 * @see org.swisspush.redisques.util.RedisquesAPI#buildGetQueueItemOperation(String, int)
 * @see GetQueueItemsAction
 */
public class GetQueueItemAction extends AbstractQueueAction {


    public GetQueueItemAction(
            Vertx vertx, RedisService redisService, KeyspaceHelper keyspaceHelper,
            QueueConfigurationProvider queueConfigurationProvider,
            RedisquesConfigurationProvider redisquesConfigurationProvider,
            RedisQuesExceptionFactory exceptionFactory,
            QueueStatisticsCollector queueStatisticsCollector, Logger log
    ) {
        super(vertx, redisService, keyspaceHelper,
                queueConfigurationProvider, redisquesConfigurationProvider, exceptionFactory, queueStatisticsCollector, log);
    }

    @Override
    public void execute(Message<JsonObject> event) {
        String key = keyspaceHelper.getQueuesPrefix() + event.body().getJsonObject(PAYLOAD).getString(QUEUENAME);
        int index = event.body().getJsonObject(PAYLOAD).getInteger(INDEX);

        redisService.lindex(key, String.valueOf(index)).onComplete(response -> new GetQueueItemHandler(event, exceptionFactory).handle(response));
    }
}
