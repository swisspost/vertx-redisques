package org.swisspush.redisques.action;

import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.EventBus;
import io.vertx.core.eventbus.Message;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.redis.client.Response;
import org.slf4j.Logger;
import org.swisspush.redisques.exception.RedisQuesExceptionFactory;
import org.swisspush.redisques.queue.KeyspaceHelper;
import org.swisspush.redisques.queue.RedisService;

import org.swisspush.redisques.util.QueueConfigurationProvider;
import org.swisspush.redisques.util.QueueStatisticsCollector;
import org.swisspush.redisques.util.RedisquesConfigurationProvider;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import static org.swisspush.redisques.util.RedisquesAPI.*;

/**
 * Provides shared Redis operations for actions that manage queues and locks.
 * <p>
 * Subclasses use the configured key prefix to locate lists and lock records.
 * The base class also supplies the activity cutoff for queue listings, checks
 * the approximate intake limit and coordinates trimming with the queue owner.
 *
 * @see EnqueueAction
 * @see GetQueuesAction
 */
public abstract class AbstractQueueAction implements QueueAction {

    private static final int MAX_AGE_MILLISECONDS = 120000; // 120 seconds

    protected final RedisService redisService;
    protected final Vertx vertx;
    protected final Logger log;
    protected final KeyspaceHelper keyspaceHelper;
    protected final RedisquesConfigurationProvider redisquesConfigurationProvider;
    protected final QueueConfigurationProvider queueConfigurationProvider;
    protected final RedisQuesExceptionFactory exceptionFactory;
    protected final QueueStatisticsCollector queueStatisticsCollector;

    public AbstractQueueAction(Vertx vertx, RedisService redisService,
                               KeyspaceHelper keyspaceHelper,
                               QueueConfigurationProvider queueConfigurationProvider,
                               RedisquesConfigurationProvider redisquesConfigurationProvider,
                               RedisQuesExceptionFactory exceptionFactory,
                               QueueStatisticsCollector queueStatisticsCollector, Logger log) {
        this.vertx = vertx;
        this.redisService = redisService;
        this.keyspaceHelper = keyspaceHelper;
        this.redisquesConfigurationProvider = redisquesConfigurationProvider;
        this.queueConfigurationProvider = queueConfigurationProvider;
        this.exceptionFactory = exceptionFactory;
        this.queueStatisticsCollector = queueStatisticsCollector;
        this.log = log;
    }

    protected Handler<Throwable> replyErrorMessageHandler(Message<JsonObject> event) {
        return ex -> {
            log.warn("Concealed error", new Exception(ex));
            event.reply(new JsonObject().put(STATUS, ERROR));
        };
    }

    protected void handleFail(Message<JsonObject> event, String msg, Throwable cause) {
        event.reply(exceptionFactory.newReplyException(msg, cause));
    }

    protected long getMaxAgeTimestamp() {
        return System.currentTimeMillis() - MAX_AGE_MILLISECONDS;
    }

    protected String buildQueueKey(String queue) {
        return keyspaceHelper.getQueuesPrefix() + queue;
    }

    protected List<String> buildQueueKeys(JsonArray queues) {
        if (queues == null) {
            return null;
        }
        final int size = queues.size();
        List<String> queueKeys = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            String queue = queues.getString(i);
            queueKeys.add(buildQueueKey(queue));
        }
        return queueKeys;
    }

    protected boolean jsonArrayContainsStringsOnly(JsonArray array) {
        for (Object obj : array) {
            if (!(obj instanceof String)) {
                return false;
            }
        }
        return true;
    }

    protected JsonObject extractLockInfo(String requestedBy) {
        if (requestedBy == null) {
            return null;
        }
        JsonObject lockInfo = new JsonObject();
        lockInfo.put(REQUESTED_BY, requestedBy);
        lockInfo.put(TIMESTAMP, System.currentTimeMillis());
        return lockInfo;
    }

    protected List<String> buildLocksItems(String locksKey, JsonArray lockNames, JsonObject lockInfo) {
        List<String> list = new ArrayList<>();
        list.add(locksKey);
        String lockInfoStr = lockInfo.encode();
        for (int i = 0; i < lockNames.size(); i++) {
            String lock = lockNames.getString(i);
            list.add(lock);
            list.add(lockInfoStr);
        }
        return list;
    }


    protected void deleteLocks(Message<JsonObject> event, Response locks) {
        if (locks == null || locks.size() == 0) {
            event.reply(createOkReply().put(VALUE, 0));
            return;
        }

        List<String> args = new ArrayList<>();
        args.add(keyspaceHelper.getLocksKey());
        for (Response response : locks) {
            args.add(response.toString());
        }

        redisService.hdel(args).onComplete(delManyResult -> {
            if (delManyResult.succeeded()) {
                log.info("Successfully deleted {} locks", delManyResult.result());
                event.reply(createOkReply().put(VALUE, delManyResult.result().toLong()));
            } else {
                log.warn("failed to delete locks. Message: {}", delManyResult.cause().getMessage());
                event.reply(createErrorReply().put(MESSAGE, delManyResult.cause().getMessage()));
            }
        });
    }

    /**
     * Requests a trim when the queue has a positive entry limit.
     * The registered consumer handles the trim. If no consumer owns the queue,
     * this action trims the list directly, keeping the newest entries.
     *
     * @param queueName queue whose entry limit should be applied
     * @return a future that completes after the request is sent, attempted locally
     *         or skipped, even if the lookup or the local trim fails
     */
    protected Future<Void> processTrimRequestByState(String queueName) {
        final Promise<Void> promise = Promise.promise();
        final Integer maxQueueEntriesConfig = queueConfigurationProvider.findMaxQueueEntriesConfig(queueName);
        if (maxQueueEntriesConfig != null && maxQueueEntriesConfig > 0) {
            final EventBus eb = vertx.eventBus();
            // we have limit set for this queue
            log.debug("RedisQues Max queue entries {} found for queue {}", maxQueueEntriesConfig, queueName);

            String consumerKey = keyspaceHelper.getConsumersPrefix() + queueName;
            if (log.isTraceEnabled()) {
                log.trace("RedisQues notify consumer get: {}", consumerKey);
            }

            redisService.get(consumerKey).onComplete(event -> {
                if (event.failed()) {
                    log.warn("Failed to get consumer for queue '{}'", queueName, event.cause());
                    //Skip Trim
                    promise.complete();
                    return;
                }
                String consumer = Objects.toString(event.result(), null);
                if (consumer == null) {
                    // No consumer for this queue, trim now
                    final String key = keyspaceHelper.getQueuesPrefix() + queueName;
                    redisService.ltrim(key, "-" + maxQueueEntriesConfig, "-1").onComplete(event1 -> {
                        if (event1.failed()) {
                            log.warn("Failed to trim queue '{}'", queueName, event1.cause());
                        }
                        promise.complete();
                    });
                } else {
                    // Notify the registered consumer to do the Trim
                    log.debug("RedisQues Notifying consumer {} to trim queue {}", consumer, queueName);
                    eb.send(keyspaceHelper.getTrimRequestKey() + consumer, queueName); // just send, no need to wait
                    promise.complete();
                }
            });
        } else {
            promise.complete();
        }
        return promise.future();
    }

    /**
     * Checks whether the approximate queue size has reached the configured intake limit.
     *
     * @param queueName queue that would receive the new item
     * @return a future containing {@code true} when the limit has been reached,
     *         or {@code false} if the limit is disabled or the size lookup fails
     */
    protected Future<Boolean> isQueuePatrolLimited(String queueName) {
        Promise<Boolean> promise = Promise.promise();
        long maxQueueItemsAllowed = queueConfigurationProvider.findEnqueuePatrolConfig(queueName);

        if (maxQueueItemsAllowed > 0) {
            queueStatisticsCollector.getApproximateQueueSize(queueName).onComplete(event -> {
                if (event.failed()) {
                    log.warn("Failed to get queue size for queue '{}'", queueName, event.cause());
                    promise.complete(false);
                } else {
                    if (event.result() >= maxQueueItemsAllowed) {
                        log.warn("Failed to enqueue into queue {} because the queue patrol limit is reached, max {} items allowed, and have {} now",
                                queueName, maxQueueItemsAllowed, event.result());
                        promise.complete(true);
                    } else {
                        promise.complete(false);
                    }
                }
            });
            return promise.future();
        }
        return Future.succeededFuture(false);
    }
}
