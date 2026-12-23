package org.swisspush.redisques.action;

import io.vertx.core.eventbus.Message;
import io.vertx.core.json.JsonObject;

import static org.swisspush.redisques.util.RedisquesAPI.*;

/**
 * Handles one RedisQues operation on the Vert.x event bus.
 * <p>
 * {@link org.swisspush.redisques.queue.QueueActionsService} selects an action from
 * the request's {@code operation} field and calls {@link #execute(Message)}.
 * Most actions reply with a JSON object whose {@code status} is {@code ok} or
 * {@code error}. Check the individual action for its result fields and handle
 * event bus failures separately.
 *
 * @see org.swisspush.redisques.util.RedisquesAPI
 */
public interface QueueAction {
    void execute(Message<JsonObject> event);

    default JsonObject createOkReply() {
        return new JsonObject().put(STATUS, OK);
    }

    default JsonObject createErrorReply() {
        return new JsonObject().put(STATUS, ERROR);
    }
}
