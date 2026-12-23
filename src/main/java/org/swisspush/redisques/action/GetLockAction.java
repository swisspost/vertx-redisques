package org.swisspush.redisques.action;


import io.vertx.core.Vertx;
import io.vertx.core.eventbus.Message;
import io.vertx.core.json.JsonObject;
import org.slf4j.Logger;
import org.swisspush.redisques.exception.RedisQuesExceptionFactory;
import org.swisspush.redisques.handler.GetLockHandler;
import org.swisspush.redisques.queue.KeyspaceHelper;
import org.swisspush.redisques.queue.RedisService;
import org.swisspush.redisques.util.QueueConfigurationProvider;
import org.swisspush.redisques.util.QueueStatisticsCollector;
import org.swisspush.redisques.util.RedisquesConfigurationProvider;

import static org.swisspush.redisques.util.RedisquesAPI.PAYLOAD;
import static org.swisspush.redisques.util.RedisquesAPI.QUEUENAME;

/**
 * Reads the lock for {@code payload.queuename}.
 * <p>
 * The reply's {@code value} is a JSON string containing {@code requestedBy}
 * and a {@code timestamp} in milliseconds since the Unix epoch. Parse the
 * string with {@link JsonObject#JsonObject(String)}. When the lock is absent,
 * the reply's {@code status} is {@code No such lock}.
 *
 * @see org.swisspush.redisques.util.RedisquesAPI#buildGetLockOperation(String)
 * @see PutLockAction
 */
public class GetLockAction extends AbstractQueueAction {

    public GetLockAction(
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
        final JsonObject body = event.body();
        if (body == null) {
            replyErrorMessageHandler(event).handle(new NullPointerException("Got msg with no body from event bus. address=" +
                    event.address() + " replyAddress=" + event.replyAddress()));
            return;
        }
        redisService.hget(keyspaceHelper.getLocksKey(), body.getJsonObject(PAYLOAD).getString(QUEUENAME))
                .onComplete(response -> new GetLockHandler(event, exceptionFactory).handle(response));
    }
}
