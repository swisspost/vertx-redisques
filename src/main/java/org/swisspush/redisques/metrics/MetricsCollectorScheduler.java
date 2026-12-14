package org.swisspush.redisques.metrics;

import io.vertx.core.Vertx;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.function.Supplier;

public class MetricsCollectorScheduler {

    private final MetricsCollector metricsCollector;
    private static final Logger log = LoggerFactory.getLogger(MetricsCollectorScheduler.class);
    private final Vertx vertx;
    private final long timerId;
    private final Object lifecycleLock = new Object();
    private int inFlightOperations;
    private boolean stopRequested;
    private boolean stopCompleted;
    private boolean timerCancellationComplete;
    private Promise<Void> stopPromise;
    private Future<Void> stopFuture;

    public MetricsCollectorScheduler(Vertx vertx, MetricsCollector metricsCollector, long collectIntervalSec) {
        this.vertx = vertx;
        this.metricsCollector = metricsCollector;

        long collectIntervalMs = collectIntervalSec * 1000;

        timerId = vertx.setPeriodic(collectIntervalMs, event -> collectMetrics());
    }

    private void collectMetrics() {
        synchronized (lifecycleLock) {
            if (stopRequested) {
                return;
            }
            inFlightOperations += 3;
        }

        startCollection(metricsCollector::updateActiveQueuesCount, "Failed to update active queues count");
        startCollection(metricsCollector::updateMaxQueueSize, "Failed to update max queue size");
        startCollection(metricsCollector::updateMyQueuesStateCount, "Failed to update queue state count");
    }

    private void startCollection(Supplier<Future<Void>> collection, String failureMessage) {
        Future<Void> future;
        try {
            future = collection.get();
        } catch (RuntimeException failure) {
            log.warn(failureMessage, failure);
            settleOperation();
            return;
        }
        future.onComplete(result -> {
            if (result.failed()) {
                log.warn(failureMessage, result.cause());
            }
            settleOperation();
        });
    }

    public Future<Void> stop() {
        Promise<Void> promiseToComplete = null;
        Future<Void> result;
        synchronized (lifecycleLock) {
            if (stopPromise != null) {
                return stopFuture;
            }

            stopPromise = Promise.promise();
            stopFuture = stopPromise.future();
            stopRequested = true;
            result = stopFuture;
        }

        vertx.cancelTimer(timerId);
        synchronized (lifecycleLock) {
            timerCancellationComplete = true;
            promiseToComplete = claimStopCompletionIfReady();
        }
        complete(promiseToComplete);
        return result;
    }

    private void settleOperation() {
        Promise<Void> promiseToComplete;
        synchronized (lifecycleLock) {
            inFlightOperations--;
            promiseToComplete = claimStopCompletionIfReady();
        }
        complete(promiseToComplete);
    }

    private Promise<Void> claimStopCompletionIfReady() {
        if (stopRequested && timerCancellationComplete && inFlightOperations == 0 && !stopCompleted) {
            stopCompleted = true;
            return stopPromise;
        }
        return null;
    }

    private void complete(Promise<Void> promise) {
        if (promise != null) {
            promise.complete();
        }
    }
}
