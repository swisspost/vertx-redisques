package org.swisspush.redisques.action;

import io.vertx.core.Vertx;
import io.vertx.core.eventbus.Message;
import io.vertx.core.json.JsonObject;
import org.slf4j.Logger;
import org.swisspush.redisques.exception.RedisQuesExceptionFactory;
import org.swisspush.redisques.handler.GetQueuesItemsCountHandler;
import org.swisspush.redisques.queue.KeyspaceHelper;
import org.swisspush.redisques.queue.RedisService;
import org.swisspush.redisques.util.*;

import java.util.Optional;
import java.util.concurrent.Semaphore;
import java.util.regex.Pattern;

import static org.swisspush.redisques.util.RedisquesAPI.*;

/**
 * Returns a top-level {@code queues} array of {@code name} and {@code size}
 * pairs for active queues matching the optional {@code payload.filter} regex.
 * <p>
 * Recent owner reports supply sizes when available. The handler reads missing
 * lengths from Redis. To read every matching length from Redis, set
 * {@code forceReload} to {@code true} at the top level of the request.
 * The two-argument builder places this flag inside {@code payload}, where
 * this action does not read it.
 *
 * @see org.swisspush.redisques.util.RedisquesAPI#buildGetQueuesItemsCountOperation(String, boolean)
 * @see GetQueueItemsCountAction
 * @see GetQueuesSizeStatisticsAction
 */
public class GetQueuesItemsCountAction extends AbstractQueueAction {

    private final RedisQuesExceptionFactory exceptionFactory;
    private final Semaphore redisRequestQuota;

    public GetQueuesItemsCountAction(
            Vertx vertx,
            RedisService redisService,
            KeyspaceHelper keyspaceHelper,
            QueueConfigurationProvider queueConfigurationProvider,
            RedisquesConfigurationProvider redisquesConfigurationProvider,
            RedisQuesExceptionFactory exceptionFactory,
            Semaphore redisRequestQuota,
            QueueStatisticsCollector queueStatisticsCollector,
            Logger log
    ) {
        super(vertx, redisService, keyspaceHelper, queueConfigurationProvider, redisquesConfigurationProvider,
                exceptionFactory, queueStatisticsCollector, log);
        this.exceptionFactory = exceptionFactory;
        this.redisRequestQuota = redisRequestQuota;
    }

    @Override
    public void execute(Message<JsonObject> event) {
        Result<Optional<Pattern>, String> filterPattern = MessageUtil.extractFilterPattern(event);
        if (filterPattern.isErr()) {
            event.reply(createErrorReply().put(ERROR_TYPE, BAD_INPUT)
                    .put(MESSAGE, filterPattern.getErr()));
        } else {
            boolean reloadSize;
            if (Boolean.TRUE == event.body().getBoolean(FORCE_RELOAD)) {
                reloadSize = true;
            } else {
                reloadSize = false;
            }
            redisService.zrangebyscore(keyspaceHelper.getQueuesKey(),
                    String.valueOf(getMaxAgeTimestamp()), "+inf").onComplete(response ->
                    new GetQueuesItemsCountHandler(vertx, event, filterPattern.getOk(),
                            keyspaceHelper.getQueuesPrefix(), redisService, exceptionFactory, redisRequestQuota,
                            redisquesConfigurationProvider.configuration().getQueuesItemsCountRedisRequestQuotaAcquireRetryTimeMs(),
                            queueStatisticsCollector, keyspaceHelper, reloadSize).handle(response));
        }
    }

}
