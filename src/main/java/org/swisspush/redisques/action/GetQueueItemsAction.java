package org.swisspush.redisques.action;

import io.vertx.core.Vertx;
import io.vertx.core.eventbus.Message;
import io.vertx.core.json.JsonObject;
import org.slf4j.Logger;
import org.swisspush.redisques.exception.RedisQuesExceptionFactory;
import org.swisspush.redisques.handler.GetQueueItemsHandler;
import org.swisspush.redisques.queue.KeyspaceHelper;
import org.swisspush.redisques.queue.RedisService;
import org.swisspush.redisques.util.QueueConfigurationProvider;
import org.swisspush.redisques.util.QueueStatisticsCollector;
import org.swisspush.redisques.util.RedisquesConfigurationProvider;


import static org.swisspush.redisques.util.RedisquesAPI.*;

/**
 * Reads a range of stored payloads starting at the head of {@code payload.queuename}.
 * <p>
 * Supply {@code payload.limit} as a positive decimal string. The default is
 * 50 items. The reply contains the payloads in {@code value} and two counts
 * in {@code info}, first the number returned and then the total list length.
 * The length and range are read separately, so the queue can change between reads.
 *
 * @see org.swisspush.redisques.util.RedisquesAPI#buildGetQueueItemsOperation(String, String)
 * @see GetQueueItemsCountAction
 */
public class GetQueueItemsAction extends AbstractQueueAction {

    private static final int DEFAULT_MAX_QUEUEITEM_COUNT = 49;

    public GetQueueItemsAction(Vertx vertx, RedisService redisService, KeyspaceHelper keyspaceHelper, QueueConfigurationProvider queueConfigurationProvider,
                               RedisquesConfigurationProvider redisquesConfigurationProvider, RedisQuesExceptionFactory exceptionFactory, QueueStatisticsCollector queueStatisticsCollector, Logger log) {
        super(vertx, redisService, keyspaceHelper, queueConfigurationProvider, redisquesConfigurationProvider,
                exceptionFactory, queueStatisticsCollector, log);
    }

    @Override
    public void execute(Message<JsonObject> event) {
        String queueName = event.body().getJsonObject(PAYLOAD).getString(QUEUENAME);
        String keyListRange = keyspaceHelper.getQueuesPrefix() + queueName;
        int maxQueueItemCountIndex = getMaxQueueItemCountIndex(event.body().getJsonObject(PAYLOAD).getString(LIMIT));

        redisService.llen(keyListRange).onSuccess(countReply -> {
            Long queueItemCount = countReply.toLong();
            if (queueItemCount != null) {
                redisService.lrange(keyListRange, "0", String.valueOf(maxQueueItemCountIndex)).onComplete(response ->
                        new GetQueueItemsHandler(event, queueItemCount).handle(response));
            } else {
                event.reply(exceptionFactory.newReplyException(
                        "Operation getQueueItems failed to extract queueItemCount", null));
            }
        }).onFailure(throwable -> handleFail(event, "Operation getQueueItems failed", throwable));
    }

    private int getMaxQueueItemCountIndex(String limit) {
        int defaultMaxIndex = DEFAULT_MAX_QUEUEITEM_COUNT;
        if (limit != null) {
            try {
                int maxIndex = Integer.parseInt(limit) - 1;
                if (maxIndex >= 0) {
                    defaultMaxIndex = maxIndex;
                }
                log.info("use limit parameter {}", maxIndex);
            } catch (NumberFormatException ex) {
                log.warn("Invalid limit parameter '{}' configured for max queue item count. Using default {}",
                        limit, DEFAULT_MAX_QUEUEITEM_COUNT);
            }
        }
        return defaultMaxIndex;
    }

}
