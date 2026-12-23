package org.swisspush.redisques.action;

import io.vertx.core.Vertx;
import io.vertx.core.eventbus.Message;
import io.vertx.core.json.JsonObject;
import org.slf4j.Logger;
import org.swisspush.redisques.exception.RedisQuesExceptionFactory;
import org.swisspush.redisques.handler.GetQueuesStatisticsHandler;
import org.swisspush.redisques.queue.KeyspaceHelper;
import org.swisspush.redisques.queue.RedisService;
import org.swisspush.redisques.util.*;

import java.util.Optional;
import java.util.regex.Pattern;

import static org.swisspush.redisques.util.RedisquesAPI.*;

/**
 * Returns per-queue statistics for active queues matching the optional
 * {@code payload.filter} regular expression.
 * <p>
 * The top-level {@code queues} array includes each queue's name, size,
 * failure count, backpressure time, slowdown time and speed. Use
 * {@link GetQueuesSpeedAction} for a single combined speed value.
 *
 * @see org.swisspush.redisques.util.RedisquesAPI#buildGetQueuesStatisticsOperation(String)
 */
public class GetQueuesStatisticsAction extends AbstractQueueAction {

    public GetQueuesStatisticsAction(
            Vertx vertx, RedisService redisService, KeyspaceHelper keyspaceHelper,
            QueueConfigurationProvider queueConfigurationProvider,
            RedisquesConfigurationProvider redisquesConfigurationProvider, RedisQuesExceptionFactory exceptionFactory,
            QueueStatisticsCollector queueStatisticsCollector, Logger log
    ) {
        super(vertx, redisService, keyspaceHelper,
                queueConfigurationProvider, redisquesConfigurationProvider, exceptionFactory, queueStatisticsCollector, log);
    }

    @Override
    public void execute(Message<JsonObject> event) {
        Result<Optional<Pattern>, String> filterPattern = MessageUtil.extractFilterPattern(event);
        getQueuesStatistics(event, filterPattern);
    }

    /**
     * Retrieve the queue statistics info of the requested queues filtered by the
     * given filter pattern.
     */
    private void getQueuesStatistics(Message<JsonObject> event,
                                     Result<Optional<Pattern>, String> filterPattern) {
        if (filterPattern.isErr()) {
            event.reply(createErrorReply().put(ERROR_TYPE, BAD_INPUT)
                    .put(MESSAGE, filterPattern.getErr()));
        } else {
            redisService.zrangebyscore(keyspaceHelper.getQueuesKey(), String.valueOf(getMaxAgeTimestamp()), "+inf").onComplete(response ->
                    new GetQueuesStatisticsHandler(event, filterPattern.getOk(),
                            queueStatisticsCollector).handle(response));
        }
    }

}
