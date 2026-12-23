package org.swisspush.redisques.action;

import io.vertx.core.Vertx;
import io.vertx.core.eventbus.Message;
import io.vertx.core.json.JsonObject;
import org.slf4j.Logger;
import org.swisspush.redisques.exception.RedisQuesExceptionFactory;
import org.swisspush.redisques.handler.GetQueuesCountHandler;
import org.swisspush.redisques.queue.KeyspaceHelper;
import org.swisspush.redisques.queue.RedisService;
import org.swisspush.redisques.util.*;

import java.util.Optional;
import java.util.regex.Pattern;

import static org.swisspush.redisques.util.RedisquesAPI.*;

/**
 * Counts active queue names and returns the count in {@code value}.
 * <p>
 * Without a filter the action counts recent registry entries in Redis.
 * With {@code payload.filter} it counts the names matching the same regular
 * expression as {@link GetQueuesAction}. For the number of items in one
 * queue, use {@link GetQueueItemsCountAction}.
 *
 * @see org.swisspush.redisques.util.RedisquesAPI#buildGetQueuesCountOperation(String)
 */
public class GetQueuesCountAction extends GetQueuesAction {

    public GetQueuesCountAction(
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
        Result<Optional<Pattern>, String> result = MessageUtil.extractFilterPattern(event);
        if (result.isErr()) {
            event.reply(createErrorReply().put(ERROR_TYPE, BAD_INPUT).put(MESSAGE, result.getErr()));
            return;
        }

        /*
         * to filter values we have to use "getQueues" operation
         */
        if (result.getOk().isPresent()) {
            getQueues(event, true, result);
        } else {
            redisService.zcount(keyspaceHelper.getQueuesKey(), String.valueOf(getMaxAgeTimestamp()),
                    String.valueOf(Double.MAX_VALUE)).onComplete(response -> new GetQueuesCountHandler(event).handle(response));
        }
    }

}
