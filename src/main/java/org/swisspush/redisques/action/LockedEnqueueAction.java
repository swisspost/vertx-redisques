package org.swisspush.redisques.action;

import io.micrometer.core.instrument.MeterRegistry;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.Message;
import io.vertx.core.json.JsonObject;
import org.slf4j.Logger;
import org.swisspush.redisques.exception.RedisQuesExceptionFactory;
import org.swisspush.redisques.queue.KeyspaceHelper;
import org.swisspush.redisques.queue.QueueRegistryService;
import org.swisspush.redisques.queue.RedisService;
import org.swisspush.redisques.util.MemoryUsageProvider;
import org.swisspush.redisques.util.QueueConfigurationProvider;
import org.swisspush.redisques.util.QueueStatisticsCollector;
import org.swisspush.redisques.util.RedisquesConfigurationProvider;

import java.util.Arrays;

import static org.swisspush.redisques.util.RedisquesAPI.*;

/**
 * Locks {@code payload.queuename} before passing the top-level {@code message}
 * to {@link EnqueueAction}. {@code payload.requestedBy} is required and
 * identifies who requested the lock; without it the reply is an error and
 * nothing is enqueued.
 * <p>
 * Locking and appending are separate writes. If enqueueing fails after the
 * lock was stored, inspect the queue and its lock before retrying. Use
 * {@link DeleteLockAction} to allow processing to resume.
 *
 * @see org.swisspush.redisques.util.RedisquesAPI#buildLockedEnqueueOperation(String, String, String)
 */
public class LockedEnqueueAction extends EnqueueAction {

    public LockedEnqueueAction(Vertx vertx, QueueRegistryService queueRegistryService, RedisService redisService,
                               KeyspaceHelper keyspaceHelper, QueueConfigurationProvider queueConfigurationProvider,
                               RedisquesConfigurationProvider redisquesConfigurationProvider,
                               RedisQuesExceptionFactory exceptionFactory,
                               QueueStatisticsCollector queueStatisticsCollector, Logger log,
                               MemoryUsageProvider memoryUsageProvider, MeterRegistry meterRegistry) {

        super(vertx, queueRegistryService, redisService, keyspaceHelper, queueConfigurationProvider,
                redisquesConfigurationProvider, exceptionFactory, queueStatisticsCollector, log, memoryUsageProvider,
                meterRegistry);
    }

    @Override
    public void execute(Message<JsonObject> event) {
        log.debug("RedisQues about to lockedEnqueue");
        String queueName = event.body().getJsonObject(PAYLOAD).getString(QUEUENAME);

        if (isMemoryUsageLimitReached()) {
            log.warn("Failed to lockedEnqueue into queue {} because the memory usage limit is reached", queueName);
            incrEnqueueFailCount();
            event.reply(createErrorReply().put(MESSAGE, MEMORY_FULL));
            return;
        }

        isQueuePatrolLimited(queueName).onComplete(asyncLimitResult -> {
            if (asyncLimitResult.failed() || Boolean.TRUE.equals(asyncLimitResult.result())) {
                incrEnqueueFailCount();
                event.reply(createErrorReply().put(MESSAGE, QUEUE_PATROL_LIMITED));
            } else {
                JsonObject lockInfo = extractLockInfo(event.body().getJsonObject(PAYLOAD).getString(REQUESTED_BY));
                if (lockInfo != null) {
                    redisService.hmset(Arrays.asList(keyspaceHelper.getLocksKey(), queueName, lockInfo.encode())).onComplete(putLockResult -> {
                        if (putLockResult.succeeded()) {
                            log.debug("RedisQues lockedEnqueue locking successful, now going to enqueue");
                            enqueueActionExecute(event);
                        } else {
                            log.warn("RedisQues lockedEnqueue locking failed. Skip enqueue",
                                    new Exception(putLockResult.cause()));
                            incrEnqueueFailCount();
                            event.reply(createErrorReply());
                        }
                    });
                } else {
                    log.warn("RedisQues lockedEnqueue failed because property '{}' was missing", REQUESTED_BY);
                    incrEnqueueFailCount();
                    event.reply(createErrorReply().put(MESSAGE, "Property '" + REQUESTED_BY + "' missing"));
                }
            }
        });
    }

    private void enqueueActionExecute(Message<JsonObject> event) {
        super.execute(event);
    }
}
