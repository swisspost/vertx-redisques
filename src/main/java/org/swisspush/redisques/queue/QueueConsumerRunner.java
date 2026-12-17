package org.swisspush.redisques.queue;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Strings;
import io.vertx.core.AsyncResult;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.eventbus.EventBus;
import io.vertx.core.eventbus.Message;
import io.vertx.core.eventbus.MessageConsumer;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.redis.client.Response;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.swisspush.redisques.QueueState;
import org.swisspush.redisques.QueueStatsService;
import org.swisspush.redisques.exception.RedisQuesExceptionFactory;
import org.swisspush.redisques.util.MessageConsumerManager;
import org.swisspush.redisques.util.QueueConfigurationProvider;
import org.swisspush.redisques.util.QueueStatisticsCollector;
import org.swisspush.redisques.util.RedisQuesTimer;
import org.swisspush.redisques.util.RedisquesAPI;
import org.swisspush.redisques.util.RedisquesConfigurationProvider;
import org.swisspush.redisques.util.ShutdownDeadline;

import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Date;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.stream.Collectors;

import static java.lang.System.currentTimeMillis;
import static org.swisspush.redisques.util.RedisquesAPI.BATCH_QUEUE;
import static org.swisspush.redisques.util.RedisquesAPI.MESSAGE;
import static org.swisspush.redisques.util.RedisquesAPI.OK;
import static org.swisspush.redisques.util.RedisquesAPI.PAYLOAD;
import static org.swisspush.redisques.util.RedisquesAPI.STATUS;

public class QueueConsumerRunner {
    private static final Logger log = LoggerFactory.getLogger(QueueConsumerRunner.class);
    private final Vertx vertx;
    private RedisService redisService;
    private final RedisQuesExceptionFactory exceptionFactory;
    private final QueueMetrics metrics;
    private final QueueStatsService queueStatsService;
    private final KeyspaceHelper keyspaceHelper;
    private final RedisquesConfigurationProvider configurationProvider;
    private final QueueStatisticsCollector queueStatisticsCollector;
    private final RedisQuesTimer timer;
    private final int consumerLockTime;
    private final QueueConfigurationProvider queueConfigurationProvider;
    private final MessageConsumerManager consumerManager;
    private MessageConsumer<String> trimRequestConsumer;
    private MessageConsumer<JsonObject> runningQueueStateConsumer;
    private MessageConsumer<Void> metricsCollectorConsumer;
    private Handler<Void> noQueueMoreItemHandler = null;
    private final Object lifecycleLock = new Object();
    private boolean stopping;
    private int activeConsumes;
    private Promise<Void> drainPromise;
    private Throwable drainFailure;
    private final Set<String> uncertainDequeues = ConcurrentHashMap.newKeySet();
    private final Set<String> submittedDequeues = ConcurrentHashMap.newKeySet();
    private final Set<Long> retryTimerIds = ConcurrentHashMap.newKeySet();
    private volatile ShutdownDeadline shutdownDeadline;
    private volatile boolean deadlineExpired;
    private volatile BooleanSupplier renewalAdmission = () -> true;
    private final Set<String> blockedQueues = new HashSet<>();
    private final Map<String, Integer> activeConsumesByQueue = new HashMap<>();
    private final Map<String, Promise<Void>> blockedQueueDrains = new HashMap<>();

    // The queues this verticle instance is registered as a consumer
    private final Map<String, QueueProcessingState> myQueues = new HashMap<>();

    public QueueConsumerRunner(Vertx vertx, RedisService redisService, QueueMetrics metrics, QueueStatsService queueStatsService,
                               KeyspaceHelper keyspaceHelper,
                               RedisquesConfigurationProvider configurationProvider, RedisQuesExceptionFactory exceptionFactory,
                               QueueStatisticsCollector queueStatisticsCollector, QueueConfigurationProvider queueConfigurationProvider,
                               MessageConsumerManager consumerManager) {
        this.vertx = vertx;
        this.redisService = redisService;
        this.exceptionFactory = exceptionFactory;
        this.metrics = metrics;
        this.queueStatsService = queueStatsService;
        this.keyspaceHelper = keyspaceHelper;
        this.configurationProvider = configurationProvider;
        this.queueStatisticsCollector = queueStatisticsCollector;
        consumerLockTime = configurationProvider.configuration().getConsumerLockMultiplier() * configurationProvider.configuration().getRefreshPeriod(); // lock is kept twice as long as its refresh interval -> never expires as long as the consumer ('we') are alive
        this.queueConfigurationProvider = queueConfigurationProvider;
        this.consumerManager = consumerManager;

        // handles trim request
        trimRequestConsumer = consumerManager.consumer(keyspaceHelper.getTrimRequestKey() + keyspaceHelper.getVerticleUid(), event -> {
            if (isStopping()) {
                return;
            }
            final String queueName = event.body();
            if (queueName == null) {
                log.warn("Got event bus trim request msg with empty body! uid={}  address={}  replyAddress={}", keyspaceHelper.getVerticleUid(), event.address(), event.replyAddress());
                return;
            }
            log.debug("RedisQues got notification for trim queue '{}'", queueName);
            QueueProcessingState queueProcessingState = myQueues.get(queueName);
            if (queueProcessingState == null) {
                log.trace("RedisQues Queue {} is handed by other consumer", queueName);
                return;
            }
            QueueState state = queueProcessingState.getState();
            log.trace("RedisQues consumer: {} queue: {} state: {}", keyspaceHelper.getVerticleUid(), queueName, state);
            if (state != QueueState.CONSUMING) {
                //not in state consuming, trim now
                if (beginConsume(queueName)) {
                    trimQueueItemIfNeeded(queueName).onComplete(result -> finishConsume(queueName, null));
                }
            } else {
                log.debug("RedisQues Queue {} is state of consuming, trim will process while consuming", queueName);
            }
        });
        int metricRefreshPeriod = configurationProvider.configuration().getMetricRefreshPeriod();
        if (metricRefreshPeriod > 0) {
            metricsCollectorConsumer = consumerManager.consumer(keyspaceHelper.getMetricsCollectorAddress(), (Handler<Message<Void>>) event -> {
                Map<QueueState, Long> stateCount = getQueueStateCount();
                JsonObject jsonObject = new JsonObject();
                stateCount.forEach((queueState, aLong) -> jsonObject.put(queueState.name(), aLong));
                event.reply(jsonObject);
            });
        }
        timer = new RedisQuesTimer(vertx);
        registerRunningQueueStateConsumer();
    }


    public Map<String, QueueProcessingState> getMyQueues() {
        return myQueues;
    }

    void setRenewalAdmission(BooleanSupplier renewalAdmission) {
        this.renewalAdmission = Objects.requireNonNull(renewalAdmission);
    }

    @VisibleForTesting
    void setRedisService(RedisService redisService) {
        this.redisService = redisService;
    }

    @VisibleForTesting
    RedisService getRedisService() {
        return redisService;
    }



    public Future<Void> unregisterConsumers() {
        List<Future<?>> unregisterFutures = new ArrayList<>();
        if (trimRequestConsumer != null) {
            unregisterFutures.add(consumerManager.unregister(trimRequestConsumer));
        }
        if (runningQueueStateConsumer != null) {
            unregisterFutures.add(consumerManager.unregister(runningQueueStateConsumer));
        }
        if (metricsCollectorConsumer != null) {
            unregisterFutures.add(consumerManager.unregister(metricsCollectorConsumer));
        }
        if (unregisterFutures.isEmpty()) {
            return Future.succeededFuture();
        }
        return Future.join(unregisterFutures).mapEmpty();
    }

    public void unregisterConsumers(Handler<AsyncResult<Void>> handler) {
        unregisterConsumers().onComplete(handler);
    }

    public Future<Void> consume(final String queueName) {
        if (!beginConsume(queueName)) {
            return Future.succeededFuture();
        }
        final Promise<Void> promise = Promise.promise();
        promise.future().onComplete(result -> finishConsume(queueName, result.failed() ? result.cause() : null));
        final ObservedQueueState initialQueueState = new ObservedQueueState(myQueues.get(queueName));
        log.debug("RedisQues Requested to consume queue {}", queueName);
        // Make sure that I am still the registered consumer
        refreshRegistrationAndGet(queueName).onComplete(event1 -> {
                if (shouldStopDispatching(queueName)) {
                    promise.complete();
                    return;
                }
                if (event1.failed()) {
                    log.error("Unable to get consumer for queue {}", queueName, event1.cause());
                    promise.complete();
                    return;
                }
                metrics.perQueueMetricsRefresh(queueName);
                String consumer = Objects.toString(event1.result(), "");
                log.trace("RedisQues refresh registration consumer: {}", consumer);
                if (keyspaceHelper.getVerticleUid().equals(consumer)) {
                    QueueProcessingState queueProcessingState = myQueues.get(queueName);
                    if (queueProcessingState == null) {
                        // The ownership is mine, so nobody else consumes this queue. A missing local state only means that it
                        // was dropped while the ownership was released and acquired again; ignoring the request would leave the
                        // queue unconsumed for as long as notifications keep extending the lease.
                        log.warn("Received request to consume from a queue I did not know about: {}", queueName);
                        setMyQueuesStateReadyUnlessConsuming(queueName);
                        queueProcessingState = myQueues.get(queueName);
                    }
                    QueueState state = queueProcessingState.getState();
                    log.trace("RedisQues consumer: {} queue: {} state: {}", consumer, queueName, state);
                    // Get the next message only once the previous has
                    // been completely processed
                    if (state != QueueState.CONSUMING) {
                        setMyQueuesState(queueName, QueueState.CONSUMING);
                        if (state == null) {
                            // No previous state was stored. Maybe the
                            // consumer was restarted
                            log.warn("Received request to consume from a queue I did not know about: {}", queueName);
                        }
                        // We have item, start to consuming
                        setMyQueuesState(queueName, QueueState.CONSUMING);
                        // identifies this read, a retry must only act while this exact state is still current
                        final QueueProcessingState consumingState = myQueues.get(queueName);
                        trimQueueItemIfNeeded(queueName).onComplete(event22 -> {
                            log.trace("RedisQues Starting to consume queue {}", queueName);
                            readQueue(queueName, consumingState).onComplete(readQueueEvent -> {
                                if (readQueueEvent.failed()) {
                                    log.warn("RedisQues failed to read queue {}, will retry later", queueName, exceptionFactory.newException(
                                            "readQueue(" + queueName + ") failed", readQueueEvent.cause()));
                                    // reschedule; the state is reset to READY after the retry delay, otherwise the queue would stay CONSUMING forever
                                    if (isStopping()) {
                                        resetQueueStateToReadyIfCurrent(queueName, consumingState);
                                        promise.fail(readQueueEvent.cause());
                                        return;
                                    } else if (isCurrentConsumingState(queueName, consumingState)) {
                                        rescheduleSendMessageAfterFailure(queueName, consumingState,
                                                updateQueueFailureCountAndGetRetryInterval(queueName, false),
                                                "readQueue failed: " + readQueueEvent.cause().getMessage());
                                    }
                                }
                                promise.complete();
                            });
                        });

                    } else {
                        log.trace("RedisQues Queue {} is already being consumed", queueName);
                        promise.complete();
                    }
                } else {
                    // Somehow registration changed. Let's renotify.
                    log.trace("Registration for queue {} has changed to {}", queueName, consumer);
                    removeMyQueuesStateIfUnchanged(queueName, initialQueueState);
                    // This queue is not owned by this instance; removing it from the local dequeue statistics cache.
                    queueStatsService.dequeueStatisticRemoveFromLocal(queueName);
                    notifyConsumer(queueName).onComplete(notifyConsumerEvent -> {
                        if (notifyConsumerEvent.failed()) {
                            log.warn("TODO error handling", exceptionFactory.newException(
                                    "notifyConsumer(" + queueName + ") failed", notifyConsumerEvent.cause()));
                        }
                        promise.complete();
                    });
                }
            });
        return promise.future();
    }

    /** Stop accepting dispatch requests and complete when accepted consume operations settle. */
    public Future<Void> stopAcceptingAndDrain() {
        return stopAcceptingAndDrain(null);
    }

    public Future<Void> stopAcceptingAndDrain(ShutdownDeadline deadline) {
        Promise<Void> toComplete = null;
        Throwable failure = null;
        synchronized (lifecycleLock) {
            if (drainPromise != null) {
                return drainPromise.future();
            }
            stopping = true;
            shutdownDeadline = deadline;
            drainPromise = Promise.promise();
            if (activeConsumes == 0) {
                toComplete = drainPromise;
                failure = getDrainFailure();
            }
        }
        cancelRetryTimers();
        if (deadline != null) {
            deadline.onExpire(this::expireStop);
        }
        completeDrain(toComplete, failure);
        return drainPromise.future();
    }

    public void expireStop(ShutdownDeadline.ShutdownTimeoutException failure) {
        Promise<Void> promise;
        synchronized (lifecycleLock) {
            stopping = true;
            deadlineExpired = true;
            if (drainFailure == null) {
                drainFailure = failure;
            }
            uncertainDequeues.addAll(submittedDequeues);
            promise = drainPromise;
        }
        cancelRetryTimers();
        completeDrain(promise, failure);
    }

    public Set<String> getUnresolvedQueueNames() {
        synchronized (lifecycleLock) {
            Set<String> unresolved = new HashSet<>(activeConsumesByQueue.keySet());
            unresolved.addAll(uncertainDequeues);
            return unresolved;
        }
    }

    private boolean isDeadlineExpired() {
        ShutdownDeadline deadline = shutdownDeadline;
        return deadlineExpired || (deadline != null && deadline.isExpired());
    }

    private void cancelRetryTimers() {
        for (Long timerId : new ArrayList<>(retryTimerIds)) {
            vertx.cancelTimer(timerId);
        }
        retryTimerIds.clear();
    }

    private boolean beginConsume(String queueName) {
        synchronized (lifecycleLock) {
            if (stopping || blockedQueues.contains(queueName)) {
                return false;
            }
            activeConsumes++;
            activeConsumesByQueue.merge(queueName, 1, Integer::sum);
            return true;
        }
    }

    private void finishConsume(String queueName, Throwable failure) {
        Promise<Void> toComplete = null;
        Promise<Void> queueDrain = null;
        Throwable drainFailureToReport = null;
        synchronized (lifecycleLock) {
            if (failure != null && stopping && drainFailure == null) {
                drainFailure = failure;
            }
            activeConsumes--;
            int queueActive = activeConsumesByQueue.get(queueName) - 1;
            if (queueActive == 0) {
                activeConsumesByQueue.remove(queueName);
                queueDrain = blockedQueueDrains.get(queueName);
            } else {
                activeConsumesByQueue.put(queueName, queueActive);
            }
            if (stopping && activeConsumes == 0) {
                toComplete = drainPromise;
                drainFailureToReport = getDrainFailure();
            }
        }
        if (queueDrain != null) {
            Throwable queueFailure = uncertainDequeues.contains(queueName)
                    ? new IllegalStateException("Dequeue outcome is uncertain for queue: " + queueName)
                    : null;
            completeDrain(queueDrain, queueFailure);
        }
        completeDrain(toComplete, drainFailureToReport);
    }

    /** Block new work for one queue and wait for its accepted work to settle. */
    public Future<Void> blockQueueAndDrain(String queueName) {
        synchronized (lifecycleLock) {
            blockedQueues.add(queueName);
            if (uncertainDequeues.contains(queueName)) {
                return Future.failedFuture("Dequeue outcome is uncertain for queue: " + queueName);
            }
            if (activeConsumesByQueue.getOrDefault(queueName, 0) == 0) {
                return Future.succeededFuture();
            }
            return blockedQueueDrains.computeIfAbsent(queueName, ignored -> Promise.promise()).future();
        }
    }

    public void allowQueueDispatch(String queueName) {
        synchronized (lifecycleLock) {
            blockedQueues.remove(queueName);
            blockedQueueDrains.remove(queueName);
        }
    }

    private Throwable getDrainFailure() {
        if (drainFailure != null) {
            return drainFailure;
        }
        if (!uncertainDequeues.isEmpty()) {
            return new IllegalStateException("Dequeue outcome is uncertain for queues: " + uncertainDequeues);
        }
        return null;
    }

    private void completeDrain(Promise<Void> promise, Throwable failure) {
        if (promise != null) {
            if (failure == null) {
                promise.tryComplete();
            } else {
                promise.tryFail(failure);
            }
        }
    }

    private boolean isStopping() {
        synchronized (lifecycleLock) {
            return stopping;
        }
    }

    private boolean shouldStopDispatching(String queueName) {
        synchronized (lifecycleLock) {
            return stopping || blockedQueues.contains(queueName);
        }
    }

    public void setNoMoreItemHandler(Handler<Void> handler){
        noQueueMoreItemHandler = handler;
    }

    private Future<Void> readQueue(final String queueName, final QueueProcessingState consumingState) {
        final Promise<Void> promise = Promise.promise();
        if (shouldStopDispatching(queueName)) {
            resetQueueStateToReadyIfCurrent(queueName, consumingState);
            promise.complete();
            return promise.future();
        }
        log.trace("RedisQues read queue: {}", queueName);
        isQueueLocked(queueName).onComplete(lockAnswer -> {
            if (shouldStopDispatching(queueName)) {
                resetQueueStateToReadyIfCurrent(queueName, consumingState);
                promise.complete();
                return;
            }
            if (lockAnswer.failed()) {
                promise.fail(exceptionFactory.newRuntimeException("failed to check lock for queue: " + queueName, lockAnswer.cause()));
                return;
            }
            boolean locked = lockAnswer.result();
            if (!locked) {
                QueueConfigurationProvider.BatchQueueItemsConfig batchQueueItemsConfig = queueConfigurationProvider.findBatchQueueItemsConfig(queueName);
                if (batchQueueItemsConfig == null || batchQueueItemsConfig.maximumItemInBatchDispatch <= 1) {
                    processSingleItem(queueName, consumingState).onComplete(event -> {
                        if (event.failed()) {
                            log.error("RedisQues failed to process single item {}", queueName, event.cause());
                            promise.fail(event.cause());
                        } else {
                            promise.complete();
                        }
                    });
                } else {
                    final int maximumItemInBatchDispatch = batchQueueItemsConfig.maximumItemInBatchDispatch;
                    final int minimumItemInBatchDispatch = batchQueueItemsConfig.minimumItemInBatchDispatch;
                    final int maxBatchItemDispatchWaitTimeout = batchQueueItemsConfig.maxBatchItemDispatchWaitTimeout;

                    log.debug("RedisQues process multiple (Max: {}, Min: {}, Timeout(Sec): {}) items of: {}", maximumItemInBatchDispatch, minimumItemInBatchDispatch, maxBatchItemDispatchWaitTimeout, queueName);
                    processMultipleItems(queueName, maximumItemInBatchDispatch, minimumItemInBatchDispatch, maxBatchItemDispatchWaitTimeout, consumingState).onComplete(event -> {
                        if (event.failed()) {
                            log.error("RedisQues failed to process multiple item {}", queueName, event.cause());
                            promise.fail(event.cause());
                        } else {
                            promise.complete();
                        }
                    });
                }
            } else {
                log.debug("Got a request to consume from locked queue {}", queueName);
                // Refresh the item count from Redis, items are still added to or removed from a locked queue.
                redisService.llen(keyspaceHelper.getQueuesPrefix() + queueName).onComplete(llenAnswer -> {
                    // the reply may arrive after the state was removed or replaced, only touch the state that started this read
                    if (myQueues.get(queueName) == consumingState) {
                        if (llenAnswer.succeeded() && llenAnswer.result() != null) {
                            consumingState.setQueueItemSize(llenAnswer.result().toInteger());
                        }
                        resetQueueStateToReadyIfCurrent(queueName, consumingState);
                    }
                    if (llenAnswer.failed()) {
                        log.warn("Failed to get size of locked queue {}", queueName, llenAnswer.cause());
                    }
                    promise.complete();
                });
            }
        });
        return promise.future();
    }

    private Future<Void> processMessage(String queueName, String message, List<String> itemDigests, final boolean batchQueue,
                                        final QueueProcessingState consumingState) {
        Promise<Void> promise = Promise.promise();
        String queueKey = keyspaceHelper.getQueuesPrefix() + queueName;
        queueStatsService.createDequeueStatisticIfMissing(queueName);
        queueStatsService.dequeueStatisticSetLastDequeueAttemptTimestamp(queueName, System.currentTimeMillis());
        processMessageWithTimeout(queueName, message, batchQueue, processResult -> {

            // update the queue failure count and get a retry interval
            int retryInterval = updateQueueFailureCountAndGetRetryInterval(queueName, processResult.getKey());

            if (processResult.getKey()) {
                // Remove the processed message from the queue, but only while it still is the head of the queue.
                // A plain LPOP would remove the next, never delivered item whenever the same head was acknowledged twice.
                log.trace("RedisQues remove processed items from queue: {}", queueKey);
                AtomicBoolean removalSubmitted = new AtomicBoolean();
                redisService.removeHeadIfUnchanged(queueKey, itemDigests, () -> {
                    if (isDeadlineExpired()) {
                        return false;
                    }
                    removalSubmitted.set(true);
                    submittedDequeues.add(queueName);
                    return true;
                }).onComplete(removeAnswer -> {
                    submittedDequeues.remove(queueName);
                    if (removeAnswer.failed()) {
                        log.error("Failed to remove processed items from queue '{}'", queueName, removeAnswer.cause());
                        if (removalSubmitted.get()) {
                            uncertainDequeues.add(queueName);
                        }
                        promise.fail(removeAnswer.cause());
                        return;
                    }
                    if (!deadlineExpired) {
                        uncertainDequeues.remove(queueName);
                    }

                    if (removeAnswer.result() > 0) {
                        metrics.dequeueCounterIncrement();
                        log.debug("RedisQues Message removed, queue {} is ready again", queueName);
                    } else {
                        // the same head was delivered more than once (e.g. after an ownership change); the other delivery already removed it
                        log.warn("RedisQues processed items are no longer at the head of queue {}, nothing removed", queueName);
                    }
                    setMyQueuesStateIfCurrent(queueName, consumingState, QueueState.READY);
                    if (shouldStopDispatching(queueName)) {
                        promise.complete();
                        return;
                    }

                    Handler<Void> nextMsgHandler = event -> {
                        // Issue notification to consume next message if any
                        log.trace("RedisQues read queue: {}", queueKey);
                        redisService.llen(queueKey).onComplete(answer1 -> {
                            if (answer1.succeeded() && answer1.result() != null) {
                                if (answer1.result().toLong() > 0L) {
                                    if (shouldStopDispatching(queueName)) {
                                        promise.complete();
                                    } else {
                                        notifyConsumer(queueName).onComplete(event1 -> {
                                            if (event1.failed())
                                                log.warn("TODO error handling", exceptionFactory.newException(
                                                        "notifyConsumer(" + queueName + ") failed", event1.cause()));
                                            promise.complete();
                                        });
                                    }
                                } else {
                                    // Notify that we are stopped in case it was the last active consumer
                                    if (!shouldStopDispatching(queueName) && noQueueMoreItemHandler != null) {
                                        noQueueMoreItemHandler.handle(null);
                                    }
                                    promise.complete();
                                }
                                myQueues.computeIfPresent(queueName, (s, queueProcessingState) -> {
                                    queueProcessingState.setQueueItemSize(answer1.result().toInteger());
                                    return queueProcessingState;
                                });
                            } else {
                                if (answer1.failed() && log.isWarnEnabled()) {
                                    log.warn("Failed to get queue item size of {}", queueName, exceptionFactory.newException(
                                            "redisAPI.llen(" + queueKey + ") failed", answer1.cause()));
                                }
                                promise.complete();
                            }
                        });
                    };
                    nextMsgHandler.handle(null);
                });
            } else {
                // Failed. Message will be kept in queue and retried later
                log.debug("RedisQues Processing failed for queue {}", queueName);

                if (shouldStopDispatching(queueName)) {
                    resetQueueStateToReadyIfCurrent(queueName, consumingState);
                    promise.complete();
                    return;
                }

                redisService.llen(queueKey).onComplete(answer1 -> {
                    if (answer1.succeeded() && answer1.result() != null) {
                        myQueues.computeIfPresent(queueName, (s, queueProcessingState) -> {
                            queueProcessingState.setQueueItemSize(answer1.result().toInteger());
                            return queueProcessingState;
                        });
                    } else {
                        if (answer1.failed() && log.isWarnEnabled()) {
                            log.warn("Failed to get queue item size of {}", queueName, exceptionFactory.newException(
                                    "redisAPI.llen(" + queueKey + ") failed", answer1.cause()));
                        }
                    }
                    // reschedule
                    log.trace("RedisQues will re-send the message to queue '{}' in {} seconds", queueName, retryInterval);
                    if (shouldStopDispatching(queueName)) {
                        resetQueueStateToReadyIfCurrent(queueName, consumingState);
                    } else {
                        rescheduleSendMessageAfterFailure(queueName, consumingState, retryInterval, processResult.getValue());
                    }
                    promise.complete();
                });
            }
        });
        return promise.future();
    }

    /**
     * dispatch mutilple queue items of a queue at once,
     * @param queueName     queue name
     * @param maximumItemInBatchDispatch    max items allowed in a batch, if condition reached, will dispatch immediately
     * @param minimumItemInBatchDispatch    min items needed in a batch, if not enough will wait until have enough item
     * @param maxBatchItemDispatchWaitTimeout wait timeout for the queue item, if timeout occurred will dispatch what we have now, ignore the minimumItemInBatchDispatch
     * @return
     */
    Future<Void> processMultipleItems(final String queueName,
                                      final int maximumItemInBatchDispatch,
                                      final int minimumItemInBatchDispatch,
                                      final int maxBatchItemDispatchWaitTimeout) {
        return processMultipleItems(queueName, maximumItemInBatchDispatch, minimumItemInBatchDispatch,
                maxBatchItemDispatchWaitTimeout, myQueues.get(queueName));
    }

    private Future<Void> processMultipleItems(final String queueName,
                                              final int maximumItemInBatchDispatch,
                                              final int minimumItemInBatchDispatch,
                                              final int maxBatchItemDispatchWaitTimeout,
                                              final QueueProcessingState consumingState) {
        Promise<Void> promise = Promise.promise();
        final String queueKey = keyspaceHelper.getQueuesPrefix() + queueName;

        Handler<Void> nextMsgsHandler = event -> {
            if (shouldStopDispatching(queueName)) {
                resetQueueStateToReadyIfCurrent(queueName, consumingState);
                promise.complete();
                return;
            }
            redisService.lrange(queueKey, "0", String.valueOf(maximumItemInBatchDispatch - 1)).onComplete(answer -> {
                if (shouldStopDispatching(queueName)) {
                    resetQueueStateToReadyIfCurrent(queueName, consumingState);
                    promise.complete();
                    return;
                }
                if (answer.failed()) {
                    log.error("Failed to peek items of queue '{}'", queueName, answer.cause());
                    promise.fail(answer.cause());
                    return;
                }
                Response response = answer.result();
                log.trace("RedisQues read queue lrange item size: {}", response.size());
                JsonArray itemsJsonArray = new JsonArray();
                List<String> itemDigests = new ArrayList<>();
                String batchMethod = null;
                String batchUri = null;
                int batchSize = 0;
                for (Response res : response) {
                    String item = res.toString();
                    String itemMethod = null;
                    String itemUri = null;
                    boolean itemParsed = false;
                    try {
                        JsonObject itemJson = new JsonObject(item);
                        itemMethod = itemJson.getString("method");
                        itemUri = itemJson.getString("uri");
                        itemParsed = true;
                    } catch (Exception e) {
                        // item is not a JSON object (e.g. plain payload) - skip method/url consistency check for it
                        log.trace("RedisQues could not parse queue item of queue '{}' as json to check method/uri consistency", queueName);
                    }
                    if (batchSize == 0) {
                        // first item of the batch defines the method/url all following items must match
                        batchMethod = itemMethod;
                        batchUri = itemUri;
                    } else if (itemParsed
                            && (!Objects.equals(itemMethod, batchMethod) || !Objects.equals(itemUri, batchUri))) {
                        // item has a different method/url than the current batch, stop growing the batch here so that
                        // only items with the same method and url are dispatched together
                        log.debug("RedisQues stops batch dispatch for queue '{}' at item {} because method/uri differs from the batch ({} {} vs {} {})",
                                queueName, batchSize, itemMethod, itemUri, batchMethod, batchUri);
                        break;
                    }
                    itemsJsonArray.add(item);
                    itemDigests.add(RedisService.itemDigest(res));
                    batchSize++;
                }
                processMessage(queueName, itemsJsonArray.toString(), itemDigests, true, consumingState).onComplete(processMessageAnswer -> {
                    if (processMessageAnswer.failed()) {
                        log.error("Failed to process queue '{}'", queueName, processMessageAnswer.cause());
                        promise.fail(processMessageAnswer.cause());
                    } else {
                        promise.complete();
                    }
                });
            });
        };

        if (minimumItemInBatchDispatch > 0) {
            // have minimum item limit
            long lastConsumedTimestamp = System.currentTimeMillis();
            if (myQueues.containsKey(queueName)) {
                // we have lastConsumedTimestamp in list
                lastConsumedTimestamp = myQueues.get(queueName).getLastConsumedTimestampMillis() != 0 ?
                        myQueues.get(queueName).getLastConsumedTimestampMillis() : lastConsumedTimestamp;
            }

            final long timeFromLastConsumed = currentTimeMillis() - lastConsumedTimestamp;

            if (maxBatchItemDispatchWaitTimeout > 0 && timeFromLastConsumed >= maxBatchItemDispatchWaitTimeout * 1000L) {
                // timeout, just send what we have with itemsInBatch
                nextMsgsHandler.handle(null);
            } else {
                // check do we have enough items in the queue for minimum batch request
                redisService.llen(queueKey).onComplete(answer1 -> {
                    if (shouldStopDispatching(queueName)) {
                        resetQueueStateToReadyIfCurrent(queueName, consumingState);
                        promise.complete();
                        return;
                    }
                    if (answer1.succeeded() && answer1.result() != null) {
                        final long itemSize = answer1.result().toLong();
                        myQueues.computeIfPresent(queueName, (s, queueProcessingState) -> {
                            queueProcessingState.setQueueItemSize(itemSize);
                            return queueProcessingState;
                        });
                        if (itemSize >= minimumItemInBatchDispatch) {
                            //we reached the minimum limit, dispatch
                            nextMsgsHandler.handle(null);
                        } else {
                            // not time out, not reach the limit, just continue with default process delay
                            long processorDelayMax = configurationProvider.configuration().getProcessorDelayMax();
                            timer.executeDelayedMax(processorDelayMax).onComplete(delayed -> {
                                if (delayed.failed()) {
                                    log.error("Delayed execution has failed.", exceptionFactory.newException(delayed.cause()));
                                }
                                resetQueueStateToReadyIfCurrent(queueName, consumingState);
                                promise.complete();
                            });
                        }
                    } else {
                        if (answer1.failed() && log.isWarnEnabled()) {
                            log.warn("Failed to get queue item size of {}", queueName, exceptionFactory.newException(
                                    "redisAPI.llen(" + queueKey + ") failed", answer1.cause()));
                        }
                        promise.fail(answer1.cause());
                    }
                });
            }
        } else {
            // no minimum limit, just dispatch in batch, also ignore timeout
            nextMsgsHandler.handle(null);
        }

        return promise.future();
    }

    Future<Void> processSingleItem(String queueName) {
        return processSingleItem(queueName, myQueues.get(queueName));
    }

    private Future<Void> processSingleItem(String queueName, QueueProcessingState consumingState) {
        Promise<Void> promise = Promise.promise();
        String queueKey = keyspaceHelper.getQueuesPrefix() + queueName;
        redisService.lindex(queueKey, "0").onComplete(answer -> {
            if (shouldStopDispatching(queueName)) {
                resetQueueStateToReadyIfCurrent(queueName, consumingState);
                promise.complete();
                return;
            }
            if (answer.failed()) {
                log.error("Failed to peek queue '{}'", queueName, answer.cause());
                promise.fail(answer.cause());
                return;
            }
            Response response = answer.result();
            log.trace("RedisQues read queue lindex result: {}", response);
            if (response != null) {
                if (shouldStopDispatching(queueName)) {
                    resetQueueStateToReadyIfCurrent(queueName, consumingState);
                    promise.complete();
                    return;
                }
                processMessage(queueName, response.toString(), List.of(RedisService.itemDigest(response)), false, consumingState).onComplete(processMessageAnswer -> {
                    if (processMessageAnswer.failed()) {
                        log.error("Failed to process queue '{}'", queueName, processMessageAnswer.cause());
                        promise.fail(processMessageAnswer.cause());
                    } else {
                        promise.complete();
                    }
                });
            } else {
                // This can happen when requests to consume happen at the same moment the queue is emptied.
                log.debug("Got a request to consume from empty queue {}", queueName);
                if (myQueues.get(queueName) == consumingState) {
                    // the READY state keeps the recorded count, so an empty queue must not carry a stale one over
                    consumingState.setQueueItemSize(0);
                }
                setMyQueuesStateIfCurrent(queueName, consumingState, QueueState.READY);
                queueStatsService.dequeueStatisticMarkedForRemoval(queueName);
                promise.complete();

            }
        });
        return promise.future();
    }

    private Future<Boolean> isQueueLocked(final String queue) {
        final Promise<Boolean> promise = Promise.promise();
        redisService.hexists(keyspaceHelper.getLocksKey(), queue).onComplete(event -> {
            if (event.failed()) {
                log.warn("Failed to check if queue '{}' is locked. Assume no.", queue, event.cause());
                // TODO:  Is it correct, to assume a queue is not locked in case our query failed?
                // Previous implementation assumed this. See "https://github.com/hiddenalpha/vertx-redisques/blob/v2.5.1/src/main/java/org/swisspush/redisques/RedisQues.java#L856".
                promise.complete(Boolean.FALSE);
            } else if (event.result() == null) {
                promise.complete(Boolean.FALSE);
            } else {
                promise.complete(event.result().toInteger() == 1);
            }
        });
        return promise.future();
    }

    /**
     * Re-notifies the consumer of a queue after a failure and resets its state to READY afterwards.
     * <p>
     * The retry is bound to the {@link QueueProcessingState} instance of the failed read. If the local state was
     * removed or replaced (e.g. ownership lost and re-acquired) in the meantime, the retry is stale: it still
     * re-notifies the consumer (harmless, {@link #consume(String)} guards against concurrent reads), but it must
     * neither recreate nor reset the current state, otherwise it could allow overlapping reads.
     */
    private void rescheduleSendMessageAfterFailure(final String queueName, final QueueProcessingState failedState,
                                                   int retryInSeconds, final String reason) {
        log.trace("RedsQues reschedule after failure for queue: {}", queueName);
        synchronized (lifecycleLock) {
            if (stopping || blockedQueues.contains(queueName)) {
                if (!stopping) {
                    // No retry is scheduled while the queue is blocked, so nothing would ever read it again.
                    resetQueueStateToReadyIfCurrent(queueName, failedState);
                }
                return;
            }
            long timerId = vertx.setTimer(retryInSeconds * 1000L, firedTimerId -> {
                retryTimerIds.remove(firedTimerId);
            if (shouldStopDispatching(queueName)) {
                resetQueueStateToReadyIfCurrent(queueName, failedState);
                return;
            }
            if (failedState != null && myQueues.get(queueName) == failedState) {
                queueStatsService.dequeueStatisticSetNextDequeueDueTimestamp(queueName, System.currentTimeMillis() + retryInSeconds * 1000L, reason);
            } else {
                log.debug("RedisQues retry of queue '{}' is stale, local state has changed; only re-notifying", queueName);
            }
            if (log.isDebugEnabled()) {
                log.debug("RedisQues re-notify the consumer of queue '{}' at {}", queueName, new Date(System.currentTimeMillis()));
            }
            notifyConsumer(queueName).onComplete(event -> {
                if (shouldStopDispatching(queueName)) {
                    resetQueueStateToReadyIfCurrent(queueName, failedState);
                    return;
                }
                if (event.failed()) {
                    log.warn("RedisQues failed to re-notify the consumer of queue '{}' after failure, queue will be picked up by the next periodic check",
                            queueName, exceptionFactory.newException("notifyConsumer(" + queueName + ") failed", event.cause()));
                }
                // reset the queue state to be consumed by {@link RedisQues#consume(String)}
                if (!resetQueueStateToReadyIfCurrent(queueName, failedState)) {
                    log.debug("RedisQues not resetting queue '{}' to READY, local state has changed during retry", queueName);
                }
            });
            });
            retryTimerIds.add(timerId);
        }
    }

    private boolean isCurrentConsumingState(String queueName, QueueProcessingState consumingState) {
        return consumingState != null && myQueues.get(queueName) == consumingState
                && consumingState.getState() == QueueState.CONSUMING;
    }

    private boolean resetQueueStateToReadyIfCurrent(String queueName, QueueProcessingState expectedState) {
        if (isDeadlineExpired()) {
            return false;
        }
        boolean[] reset = {false};
        myQueues.computeIfPresent(queueName, (s, queueProcessingState) -> {
            if (queueProcessingState != expectedState) {
                return queueProcessingState;
            }
            reset[0] = true;
            if (queueProcessingState.getState() == QueueState.CONSUMING) {
                return newReadyState(queueProcessingState);
            }
            queueProcessingState.setState(QueueState.READY);
            return queueProcessingState;
        });
        return reset[0];
    }

    /**
     * Creates a fresh READY state (new identity and timestamps) that keeps the last known item count,
     * so monitoring doesn't report 0 for a non-empty queue.
     */
    private QueueProcessingState newReadyState(QueueProcessingState previous) {
        QueueProcessingState readyState = new QueueProcessingState(QueueState.READY, currentTimeMillis());
        readyState.setQueueItemSize(previous.getQueueItemSizeCounter());
        return readyState;
    }

    private void setMyQueuesStateIfCurrent(String queueName, QueueProcessingState expectedState, QueueState state) {
        if (isDeadlineExpired()) {
            return;
        }
        myQueues.computeIfPresent(queueName, (s, queueProcessingState) -> {
            if (queueProcessingState != expectedState) {
                return queueProcessingState;
            }
            if (queueProcessingState.getState() == QueueState.CONSUMING && state == QueueState.READY) {
                return newReadyState(queueProcessingState);
            }
            queueProcessingState.setState(state);
            return queueProcessingState;
        });
    }

    private void processMessageWithTimeout(final String queue, final String payload, final boolean batchQueue, final Handler<Map.Entry<Boolean, String>> handler) {
        long processorDelayMax = configurationProvider.configuration().getProcessorDelayMax();
        if (processorDelayMax > 0) {
            log.info("About to process message for queue {} with a maximum delay of {}ms", queue, processorDelayMax);
        }
        timer.executeDelayedMax(processorDelayMax).onComplete(delayed -> {
            if (shouldStopDispatching(queue)) {
                handler.handle(new AbstractMap.SimpleEntry<>(false, "Queue runner is stopping"));
                return;
            }
            if (delayed.failed()) {
                log.error("Delayed execution has failed.", exceptionFactory.newException(delayed.cause()));
                handler.handle(new AbstractMap.SimpleEntry<>(false, "Delayed execution has failed."));
                return;
            }
            String processorAddress = configurationProvider.configuration().getProcessorAddress();
            final EventBus eb = vertx.eventBus();
            JsonObject message = new JsonObject();
            message.put("queue", queue);
            if (batchQueue) {
               message.put(BATCH_QUEUE, true);
            }
            message.put(PAYLOAD, payload);
            log.trace("RedisQues process message: {} for queue: {} send it to processor: {}", message, queue, processorAddress);

            // send the message to the consumer
            DeliveryOptions options = new DeliveryOptions().setSendTimeout(configurationProvider.configuration().getProcessorTimeout());
            eb.request(processorAddress, message, options, (Handler<AsyncResult<Message<JsonObject>>>) reply -> {
                boolean success;
                String requestMsg = "OK"; // default ok
                if (reply.succeeded()) {
                    JsonObject body = reply.result() == null ? null : reply.result().body();
                    Object rawStatus = body == null ? null : body.getValue(STATUS);
                    String status = rawStatus instanceof String ? (String) rawStatus : null;
                    success = OK.equals(status);
                    if (success) {
                        queueStatsService.dequeueStatisticSetLastDequeueSuccessTimestamp(queue,System.currentTimeMillis());
                    } else {
                        String msg = body == null ? "Processor returned an empty reply"
                                : Objects.toString(body.getValue(MESSAGE), null);
                        String safeStatus = Objects.toString(status, "null");
                        StringBuilder sb = new StringBuilder(64 + safeStatus.length() + (msg == null ? 0 : msg.length()));
                        sb.append("Queue processor failed with status: ");
                        sb.append(safeStatus);
                        sb.append(", Message: ");
                        sb.append(msg);
                        requestMsg = sb.toString();
                    }
                } else {
                    log.info("RedisQues QUEUE_ERROR: Consumer failed {} queue: {}",
                            keyspaceHelper.getVerticleUid(), queue, exceptionFactory.newException(reply.cause()));
                    success = Boolean.FALSE;
                    requestMsg = "Consumer " + keyspaceHelper.getVerticleUid() + " failed with reason: " + reply.cause().getMessage();
                }

                handler.handle(new AbstractMap.SimpleEntry<>(success, requestMsg));
            });
            updateLastQueueProcessTimeStamp(queue);
        });
    }

    private Future<String> refreshRegistrationAndGet(String queueName) {
        log.debug("RedisQues Refreshing registration of queue consumer {}, expire in {} s", queueName, consumerLockTime);
        final String consumerKey = keyspaceHelper.getConsumersPrefix() + queueName;
        return redisService.refreshOwnershipAndGet(consumerKey, keyspaceHelper.getVerticleUid(),
                        1000L * consumerLockTime,
                        () -> renewalAdmission.getAsBoolean() && !isDeadlineExpired())
                .map(response -> {
                    if (response != null) {
                        updateLastRefreshRegistrationTimeStamp(queueName);
                        return response.toString();
                    }
                    return null;
                });
    }

    private Future<Void> notifyConsumer(String queueName) {
        Promise<Void> promise = Promise.promise();
        vertx.eventBus().request(keyspaceHelper.getVerticleNotifyConsumerKey(), queueName).onComplete(event -> {
            if (event.succeeded()) {
                promise.complete();
                return;
            }
            promise.fail(event.cause());
            log.error("RedisQues notify consumer failed", event.cause());
        });
        return promise.future();
    }

    /**
     * trim the queue items, if limit set. this function will always return as a succeededFuture.
     *
     * @param queueName
     * @return Future
     */
    private Future<Void> trimQueueItemIfNeeded(final String queueName) {
        final Promise<Void> promise = Promise.promise();
        final String queueKey = keyspaceHelper.getQueuesPrefix() + queueName;
        final Integer maxQueueEntries = queueConfigurationProvider.findMaxQueueEntriesConfig(queueName);
        // trim items if limits set
        if (maxQueueEntries != null && maxQueueEntries > 0) {
            log.debug("RedisQues Max queue entries {} found for queue {}", maxQueueEntries, queueName);
            redisService.ltrim(queueKey, "-" + maxQueueEntries, "-1").onComplete(ltrimResponse -> {
                if (ltrimResponse.failed()) {
                    log.warn("Failed to trim the queue items ", exceptionFactory.newException(
                            "readQueue(" + queueName + ") failed", ltrimResponse.cause()));
                }
                promise.complete();
            });
        } else {
            promise.complete();
        }
        return promise.future();
    }

    /**
     * The local state of a queue as it was when an answer about its owner was requested. The state object alone
     * does not tell whether the answer is still current: acquiring the queue again keeps the object of an operation
     * which is still in flight, see {@link QueueProcessingState#getAcquisitionGeneration()}.
     */
    static final class ObservedQueueState {
        private final QueueProcessingState state;
        private final long acquisitionGeneration;

        ObservedQueueState(QueueProcessingState state) {
            this.state = state;
            this.acquisitionGeneration = state == null ? 0 : state.getAcquisitionGeneration();
        }

        private boolean isCurrent(QueueProcessingState actual) {
            return state != null && actual == state && actual.getAcquisitionGeneration() == acquisitionGeneration;
        }
    }

    /**
     * Removes the local state of a queue which another consumer was reported to own. Only the observed state is
     * removed. A different one, or the same one after this node acquired the queue again, belongs to a queue that
     * this node owns and may have a dispatch in flight: removing it would stop the renewal of the ownership while
     * the item is still being processed, and the next notification would dispatch the same item again.
     *
     * @return true if the state was removed
     */
    boolean removeMyQueuesStateIfUnchanged(String queueName, ObservedQueueState observed) {
        if (observed == null) {
            return false;
        }
        boolean[] removed = {false};
        myQueues.computeIfPresent(queueName, (name, actual) -> {
            if (observed.isCurrent(actual)) {
                removed[0] = true;
                return null;
            }
            return actual;
        });
        return removed[0];
    }

    /**
     * Marks a newly acquired queue as READY. An existing CONSUMING state is kept: it belongs to an operation
     * that is still in flight, and replacing it would let a second operation run against the same head item.
     */
    void setMyQueuesStateReadyUnlessConsuming(String queueName) {
        myQueues.compute(queueName, (s, queueProcessingState) -> {
            if (null == queueProcessingState) {
                return new QueueProcessingState(QueueState.READY, 0);
            }
            queueProcessingState.acquiredAgain();
            if (queueProcessingState.getState() == QueueState.CONSUMING) {
                return queueProcessingState;
            }
            queueProcessingState.setState(QueueState.READY);
            return queueProcessingState;
        });
    }

    /**
     * Update queue consuming state in myQueues
     *
     * @param queueName
     * @param state
     */
    void setMyQueuesState(String queueName, QueueState state) {
        myQueues.compute(queueName, (s, queueProcessingState) -> {
            if (null == queueProcessingState) {
                // not in our list yet
                return new QueueProcessingState(state, 0);
            } else if (queueProcessingState.getState() == QueueState.CONSUMING && state == QueueState.READY) {
                // update the state and the timestamp when we change from CONSUMING to READY
                return newReadyState(queueProcessingState);
            } else {
                // update the state but leave the timestamp unchanged
                queueProcessingState.setState(state);
                return queueProcessingState;
            }
        });
    }

    int updateQueueFailureCountAndGetRetryInterval(final String queueName, boolean sendSuccess) {
        if (sendSuccess) {
            queueStatisticsCollector.queueMessageSuccess(queueName, (ex, v) -> {
                if (ex != null) log.warn("TODO error handling", ex);
            });
            return 0;
        } else {
            // update the failure count
            long failureCount = queueStatisticsCollector.queueMessageFailed(queueName);
            // find a retry interval from the queue configurations
            List<Integer> retryIntervals = queueConfigurationProvider.findRetryIntervalConfig(queueName);
            if (retryIntervals != null && !retryIntervals.isEmpty()) {
                int retryIntervalIndex = (int) (failureCount <= retryIntervals.size() ? failureCount - 1 : retryIntervals.size() - 1);
                int retryTime = retryIntervals.get(retryIntervalIndex);
                queueStatisticsCollector.setQueueSlowDownTime(queueName, retryTime);
                return retryTime;
            }

        }
        return configurationProvider.configuration().getRefreshPeriod();
    }

    public Map<QueueState, Long> getQueueStateCount() {
        return myQueues.values().stream()
                .map(QueueProcessingState::getState)
                .collect(Collectors.groupingBy(
                        Function.identity(),
                        () -> new EnumMap<>(QueueState.class),
                        Collectors.counting()
                ));
    }

    /**
     * Stores the queue name in a sorted set with the current date as score.
     *
     * @param queueName name of the queue
     */
    private void updateLastQueueProcessTimeStamp(final String queueName) {
        long ts = System.currentTimeMillis();
        log.trace("RedisQues update timestamp for queue: {} to: {}", queueName, ts);
        redisService.zadd(keyspaceHelper.getQueuesKey(), queueName, String.valueOf(ts)).onFailure(throwable -> {
            log.warn("Redis: Error in updateTimestamp", throwable);
        });
    }

    /**
     * Update the last queue register refreshed time
     * @param queueName
     */
    public void updateLastRefreshRegistrationTimeStamp(String queueName) {
        getMyQueues().computeIfPresent(queueName, (s, queueProcessingState) -> {
            queueProcessingState.setLastRegisterRefreshedMillis(System.currentTimeMillis());
            return queueProcessingState;
        });
    }

    /**
     * A consumer send current queues states back to the given reply address
     */
    private void registerRunningQueueStateConsumer() {
        runningQueueStateConsumer = consumerManager.consumer(
                keyspaceHelper.getQueueRunningStateKey(),
                msg -> {
                    JsonObject request = (JsonObject) msg.body();
                    String replyAddress = request.getString("reply");
                    long refreshesWithinMs = request.getLong(RedisquesAPI.GET_QUEUE_RUNNING_STATES_LAST_UPDATE_WITHIN_MS);
                    if (Strings.isNullOrEmpty(replyAddress)) {
                        log.warn("Reply address is empty, this should not happened");
                        return;
                    }
                    JsonObject response = new JsonObject();
                    getMyQueues().forEach((queueName, processingState) -> {

                        if (refreshesWithinMs == 0 || processingState.getLastRegisterRefreshedMillis() + refreshesWithinMs >= System.currentTimeMillis()) {
                            response.put(
                                    queueName,
                                    JsonObject.mapFrom(processingState)
                            );
                        }

                    });
                    vertx.eventBus().send(replyAddress, response);
                }
        );
    }
}
