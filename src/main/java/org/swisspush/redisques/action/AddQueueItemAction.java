package org.swisspush.redisques.action;

import io.vertx.core.Vertx;
import io.vertx.core.eventbus.Message;
import io.vertx.core.json.JsonObject;
import org.slf4j.Logger;
import org.swisspush.redisques.exception.RedisQuesExceptionFactory;
import org.swisspush.redisques.handler.AddQueueItemHandler;
import org.swisspush.redisques.queue.KeyspaceHelper;
import org.swisspush.redisques.queue.RedisService;
import org.swisspush.redisques.util.QueueConfigurationProvider;
import org.swisspush.redisques.util.QueueStatisticsCollector;
import org.swisspush.redisques.util.RedisquesConfigurationProvider;

import static org.swisspush.redisques.util.RedisquesAPI.*;

/**
 * Appends the payload in {@code payload.buffer} directly to the Redis list
 * named by {@code payload.queuename}.
 * <p>
 * This maintenance operation checks the intake limit and requests trimming
 * when configured. It leaves the queue's activity timestamp unchanged and
 * does not notify a consumer. Use {@link EnqueueAction} to schedule new work.
 *
 * @see org.swisspush.redisques.util.RedisquesAPI#buildAddQueueItemOperation(String, String)
 */
public class AddQueueItemAction extends AbstractQueueAction {

    public AddQueueItemAction(
            Vertx vertx, RedisService redisService, KeyspaceHelper keyspaceHelper, QueueConfigurationProvider queueConfigurationProvider,
            RedisquesConfigurationProvider redisquesConfigurationProvider,
            RedisQuesExceptionFactory exceptionFactory, QueueStatisticsCollector queueStatisticsCollector, Logger log
    ) {
        super(vertx, redisService, keyspaceHelper, queueConfigurationProvider, redisquesConfigurationProvider, exceptionFactory, queueStatisticsCollector, log);
    }

    @Override
    public void execute(Message<JsonObject> event) {
        String queueName = event.body().getJsonObject(PAYLOAD).getString(QUEUENAME);

        isQueuePatrolLimited(queueName).onComplete(asyncLimitResult -> {
            if (asyncLimitResult.failed() || Boolean.TRUE.equals(asyncLimitResult.result())) {
                event.reply(createErrorReply().put(MESSAGE, QUEUE_PATROL_LIMITED));
            }else {
                String key = keyspaceHelper.getQueuesPrefix() + queueName;
                String valueAddItem = event.body().getJsonObject(PAYLOAD).getString(BUFFER);
                redisService.rpush(key, valueAddItem).onComplete(rpushResult -> {
                    if (rpushResult.succeeded()) {
                        processTrimRequestByState(queueName).onComplete(asyncResult -> {
                            if (asyncResult.failed()) {
                                log.warn("Failed to do the trim for  {}", queueName);
                            }
                            new AddQueueItemHandler(event, exceptionFactory).handle(rpushResult);
                        });
                    } else {
                        handleFail(event, "Operation AddQueueItemAction failed", rpushResult.cause());
                    }
                });
            }
        });
    }
}
