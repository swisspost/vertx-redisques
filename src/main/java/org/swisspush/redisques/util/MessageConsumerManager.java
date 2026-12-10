package org.swisspush.redisques.util;

import io.vertx.core.AsyncResult;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.Message;
import io.vertx.core.eventbus.MessageConsumer;

import java.util.List;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;

/**
 * Creates and tracks Vert.x event-bus consumers so their lifecycle can be managed from one place.
 */
public class MessageConsumerManager {

    private final Vertx vertx;
    private final List<MessageConsumer<?>> consumers = new CopyOnWriteArrayList<>();
    private final Map<MessageConsumer<?>, Future<Void>> unregisterFutures = new HashMap<>();
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private Future<Void> unregisterAllFuture;

    public MessageConsumerManager(Vertx vertx) {
        this.vertx = Objects.requireNonNull(vertx);
    }

    /**
     * Creates a consumer and adds it to the managed consumer set.
     */
    public synchronized <T> MessageConsumer<T> consumer(String address) {
        assertOpen();
        MessageConsumer<T> consumer = vertx.eventBus().consumer(address);
        consumers.add(consumer);
        return consumer;
    }

    /**
     * Creates a consumer with a handler and adds it to the managed consumer set.
     */
    public synchronized <T> MessageConsumer<T> consumer(String address, Handler<Message<T>> handler) {
        assertOpen();
        MessageConsumer<T> consumer = vertx.eventBus().consumer(address, handler);
        consumers.add(consumer);
        return consumer;
    }

    /**
     * Adds an already-created consumer to the managed consumer set.
     */
    public synchronized <T> MessageConsumer<T> manage(MessageConsumer<T> consumer) {
        assertOpen();
        consumers.add(Objects.requireNonNull(consumer));
        return consumer;
    }

    /**
     * Unregisters one managed consumer and removes it from the managed consumer set.
     */
    public synchronized Future<Void> unregister(MessageConsumer<?> consumer) {
        Objects.requireNonNull(consumer);
        Future<Void> existing = unregisterFutures.get(consumer);
        if (existing != null) {
            return existing;
        }
        Future<Void> unregisterFuture = consumer.isRegistered() ? consumer.unregister() : Future.succeededFuture();
        unregisterFutures.put(consumer, unregisterFuture);
        unregisterFuture.onSuccess(event -> {
            remove(consumer);
            synchronized (MessageConsumerManager.this) {
                unregisterFutures.remove(consumer, unregisterFuture);
            }
        });
        return unregisterFuture;
    }

    /**
     * Unregisters all currently registered managed consumers and clears the managed consumer set.
     */
    public synchronized Future<Void> unregisterAll() {
        if (unregisterAllFuture != null) {
            return unregisterAllFuture;
        }
        closed.set(true);
        List<MessageConsumer<?>> managedConsumers = new ArrayList<>(consumers);
        if (managedConsumers.isEmpty()) {
            removeAll(managedConsumers);
            unregisterAllFuture = Future.succeededFuture();
            return unregisterAllFuture;
        }
        List<Future<Void>> unregisterFutures = managedConsumers.stream()
                .map(this::unregister)
                .collect(Collectors.toList());
        unregisterAllFuture = Future.join(unregisterFutures).mapEmpty();
        unregisterAllFuture.onSuccess(event -> removeAll(managedConsumers));
        return unregisterAllFuture;
    }

    public void unregisterAll(Handler<AsyncResult<Void>> handler) {
        unregisterAll().onComplete(handler);
    }

    public synchronized int size() {
        return consumers.size();
    }

    public boolean isClosed() {
        return closed.get();
    }

    private void assertOpen() {
        if (closed.get()) {
            throw new IllegalStateException("MessageConsumerManager is already closed");
        }
    }

    private synchronized void remove(MessageConsumer<?> consumer) {
        consumers.remove(consumer);
    }

    private synchronized void removeAll(List<MessageConsumer<?>> consumersToRemove) {
        consumers.removeAll(consumersToRemove);
    }
}
