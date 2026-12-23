package org.swisspush.redisques.action;

import io.vertx.core.AsyncResult;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.Message;
import io.vertx.core.json.JsonObject;
import io.vertx.redis.client.Response;
import org.slf4j.Logger;
import org.swisspush.redisques.exception.RedisQuesExceptionFactory;
import org.swisspush.redisques.queue.KeyspaceHelper;
import org.swisspush.redisques.queue.RedisService;

import org.swisspush.redisques.util.QueueConfigurationProvider;
import org.swisspush.redisques.util.QueueStatisticsCollector;
import org.swisspush.redisques.util.RedisquesConfigurationProvider;

import java.util.Collections;

import static org.swisspush.redisques.util.RedisquesAPI.*;

/**
 * Deletes the Redis list for {@code payload.queuename} and resets its failure
 * statistics. The queue stays locked if it was locked, unless the caller sets
 * {@code payload.unlock} to {@code true}.
 * <p>
 * The reply's {@code value} counts deleted list keys. It is one if the list
 * existed and zero otherwise, regardless of how many items the list contained.
 *
 * @see org.swisspush.redisques.util.RedisquesAPI#buildDeleteAllQueueItemsOperation(String, boolean)
 * @see BulkDeleteQueuesAction
 */
public class DeleteAllQueueItemsAction extends AbstractQueueAction {

    public DeleteAllQueueItemsAction(
            Vertx vertx, RedisService redisService, KeyspaceHelper keyspaceHelper, QueueConfigurationProvider queueConfigurationProvider,
            RedisquesConfigurationProvider redisquesConfigurationProvider, RedisQuesExceptionFactory exceptionFactory, QueueStatisticsCollector queueStatisticsCollector, Logger log
    ) {
        super(vertx, redisService, keyspaceHelper,
                queueConfigurationProvider, redisquesConfigurationProvider, exceptionFactory, queueStatisticsCollector, log);
    }

    @Override
    public void execute(Message<JsonObject> event) {
        JsonObject payload = event.body().getJsonObject(PAYLOAD);
        boolean unlock = payload.getBoolean(UNLOCK, false);
        String queue = payload.getString(QUEUENAME);

        redisService.del(Collections.singletonList(buildQueueKey(queue))).onComplete(deleteReply -> {
            if (deleteReply.failed()) {
                handleFail(event, "Operation DeleteAllQueueItems failed", deleteReply.cause());
                return;
            }
            queueStatisticsCollector.resetQueueFailureStatistics(queue).onComplete(event1-> {
                if (event1.failed()) {
                    log.warn("failed to update QueueFailure statistics", event1.cause());
                }
                if (unlock) {
                    redisService.hdel(keyspaceHelper.getLocksKey(), queue).onComplete(unlockReply -> {
                        if (unlockReply.failed()) {
                            handleFail(event, "Failed to unlock queue " + queue, unlockReply.cause());
                        } else {
                            handleDeleteQueueReply(event, deleteReply);
                        }
                    });
                } else {
                    handleDeleteQueueReply(event, deleteReply);
                }
            });
        });
    }

    private void handleDeleteQueueReply(Message<JsonObject> event, AsyncResult<Response> reply) {
        if (reply.succeeded()) {
            event.reply(createOkReply().put(VALUE, reply.result().toLong()));
        } else {
            log.error("Failed to replyResultGreaterThanZero", exceptionFactory.newException(reply.cause()));
            event.reply(createErrorReply());
        }
    }
}
