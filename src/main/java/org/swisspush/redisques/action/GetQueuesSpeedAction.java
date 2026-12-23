package org.swisspush.redisques.action;

import io.vertx.core.Vertx;
import io.vertx.core.eventbus.Message;
import io.vertx.core.json.JsonObject;
import org.slf4j.Logger;
import org.swisspush.redisques.exception.RedisQuesExceptionFactory;
import org.swisspush.redisques.handler.GetQueuesSpeedHandler;
import org.swisspush.redisques.queue.KeyspaceHelper;
import org.swisspush.redisques.queue.RedisService;
import org.swisspush.redisques.util.*;

import java.util.Optional;
import java.util.regex.Pattern;

import static org.swisspush.redisques.util.RedisquesAPI.*;

/**
 * Sums successful processing counts for active queues matching the optional
 * {@code payload.filter} regular expression.
 * <p>
 * The top-level {@code speed} is a local count for the previous
 * {@code queueSpeedIntervalSec} interval. Divide by the interval in seconds
 * to calculate an average rate per second.
 *
 * @see org.swisspush.redisques.util.RedisquesAPI#buildGetQueuesSpeedOperation(String)
 * @see GetQueuesStatisticsAction
 */
public class GetQueuesSpeedAction extends AbstractQueueAction {

    public GetQueuesSpeedAction(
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
        Result<Optional<Pattern>, String> filterPattern = MessageUtil.extractFilterPattern(event);
        getQueuesSpeed(event, filterPattern);
    }

    /**
     * Retrieve the summarized queue speed of the requested queues filtered by the
     * given filter pattern.
     */
    private void getQueuesSpeed(Message<JsonObject> event,
                                Result<Optional<Pattern>, String> filterPattern) {
        if (filterPattern.isErr()) {
            event.reply(createErrorReply().put(ERROR_TYPE, BAD_INPUT)
                    .put(MESSAGE, filterPattern.getErr()));
        } else {
            redisService.zrangebyscore(keyspaceHelper.getQueuesKey(), String.valueOf(getMaxAgeTimestamp()), "+inf").onComplete(response ->
                    new GetQueuesSpeedHandler(event, filterPattern.getOk(),
                            queueStatisticsCollector).handle(response));
        }
    }
}
