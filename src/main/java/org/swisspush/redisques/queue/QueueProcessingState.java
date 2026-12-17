package org.swisspush.redisques.queue;

import org.swisspush.redisques.QueueState;

import java.util.concurrent.atomic.AtomicLong;

public class QueueProcessingState {
    private QueueState state;
    private long lastConsumedTimestampMillis;
    private long lastRegisterRefreshedMillis;
    private volatile long queueItemSize;
    private final AtomicLong acquisitionGeneration = new AtomicLong();

    public QueueProcessingState(QueueState state, long timestampMillis) {
        this.setState(state);
        this.setLastConsumedTimestampMillis(timestampMillis);
        this.setLastRegisterRefreshedMillis(timestampMillis);
    }

    public QueueState getState() {
        return state;
    }

    public void setState(QueueState state) {
        this.state = state;
    }

    /**
     * Counts how often this node acquired the queue again while keeping this state object, which happens when
     * an operation is still in flight. An answer about the owner which was requested before is outdated then,
     * although it refers to the same object.
     */
    public long getAcquisitionGeneration() {
        return acquisitionGeneration.get();
    }

    public void acquiredAgain() {
        acquisitionGeneration.incrementAndGet();
    }

    public long getLastConsumedTimestampMillis() {
        return lastConsumedTimestampMillis;
    }

    public void setLastConsumedTimestampMillis(long lastConsumedTimestampMillis) {
        this.lastConsumedTimestampMillis = lastConsumedTimestampMillis;
    }

    public long getLastRegisterRefreshedMillis() {
        return lastRegisterRefreshedMillis;
    }

    public void setLastRegisterRefreshedMillis(long lastRegisterRefreshedMillis) {
        this.lastRegisterRefreshedMillis = lastRegisterRefreshedMillis;
    }

    public long getQueueItemSizeCounter() {
        return queueItemSize;
    }

    public void setQueueItemSize(long value) {
        queueItemSize = value;
    }
}