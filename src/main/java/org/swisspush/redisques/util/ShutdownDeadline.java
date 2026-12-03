package org.swisspush.redisques.util;

import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** Shared monotonic deadline for one RedisQues shutdown lifecycle. */
public final class ShutdownDeadline {
    public static final long MAX_TIMEOUT_MILLIS = Integer.MAX_VALUE;
    private enum State { ACTIVE, EXPIRING, EXPIRED, COMPLETED }

    private final Vertx vertx;
    private final long timeoutMillis;
    private final long deadlineNanos;
    private volatile long timerId = -1;
    private final Promise<Void> expiredPromise = Promise.promise();
    private final AtomicReference<State> state = new AtomicReference<>(State.ACTIVE);
    private final List<Consumer<ShutdownTimeoutException>> expiryHandlers = new ArrayList<>();
    private final List<Supplier<String>> diagnosticSuppliers = new ArrayList<>();
    private volatile String phase = "shutdown";
    private volatile ShutdownTimeoutException timeoutException;

    public ShutdownDeadline(Vertx vertx, long timeoutMillis) {
        this(vertx, timeoutMillis, System.nanoTime(), true);
    }

    /** Captures the budget at call time; the timer can start later on the owning Vert.x context. */
    public ShutdownDeadline(Vertx vertx, long timeoutMillis, long startedAtNanos, boolean startTimer) {
        if (!isSupportedTimeout(timeoutMillis)) {
            throw new IllegalArgumentException("shutdown timeout must be between 1 and " + MAX_TIMEOUT_MILLIS + " milliseconds");
        }
        this.vertx = vertx;
        this.timeoutMillis = timeoutMillis;
        long durationNanos = TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        long candidate = startedAtNanos + durationNanos;
        deadlineNanos = candidate < startedAtNanos ? Long.MAX_VALUE : candidate;
        if (startTimer) {
            startTimer();
        }
    }

    public long getTimeoutMillis() {
        return timeoutMillis;
    }

    public static boolean isSupportedTimeout(long timeoutMillis) {
        return timeoutMillis > 0 && timeoutMillis <= MAX_TIMEOUT_MILLIS;
    }

    public long remainingMillis() {
        long remaining = deadlineNanos - System.nanoTime();
        if (remaining <= 0) {
            return 0;
        }
        return Math.max(1, TimeUnit.NANOSECONDS.toMillis(remaining - 1) + 1);
    }

    public void setPhase(String phase) {
        if (!isExpired()) {
            this.phase = phase;
        }
    }

    public boolean isExpired() {
        State current = state.get();
        return current == State.EXPIRING || current == State.EXPIRED
                || (current == State.ACTIVE && remainingMillis() == 0);
    }

    public Future<Void> expiredFuture() {
        return expiredPromise.future();
    }

    public synchronized void startTimer() {
        if (timerId >= 0 || state.get() != State.ACTIVE) {
            return;
        }
        long remaining = remainingMillis();
        if (remaining == 0) {
            expire();
            return;
        }
        timerId = vertx.setTimer(remaining, ignored -> expire());
    }

    public synchronized void onExpire(Consumer<ShutdownTimeoutException> handler) {
        if (state.get() == State.EXPIRED) {
            handler.accept(timeoutException);
        } else if (state.get() == State.ACTIVE || state.get() == State.EXPIRING) {
            expiryHandlers.add(handler);
        }
    }

    public synchronized void addDiagnosticSupplier(Supplier<String> supplier) {
        if (state.get() == State.ACTIVE || state.get() == State.EXPIRING) {
            diagnosticSuppliers.add(supplier);
        }
    }

    public <T> Future<T> within(Future<T> operation, String operationPhase) {
        if ("shutdown".equals(phase)) {
            setPhase(operationPhase);
        }
        if (isExpired()) {
            expire();
        }
        Promise<T> result = Promise.promise();
        operation.onComplete(outcome -> {
            if (remainingMillis() == 0) {
                expire();
            }
            if (state.get() == State.ACTIVE) {
                if (outcome.succeeded()) {
                    result.tryComplete(outcome.result());
                } else {
                    result.tryFail(outcome.cause());
                }
            } else if (state.get() == State.EXPIRED) {
                result.tryFail(timeoutException);
            }
        });
        expiredPromise.future().onFailure(result::tryFail);
        return result.future();
    }

    public boolean complete() {
        if (remainingMillis() == 0) {
            expire();
            return false;
        }
        if (state.compareAndSet(State.ACTIVE, State.COMPLETED)) {
            if (timerId >= 0) {
                vertx.cancelTimer(timerId);
            }
            return true;
        }
        return false;
    }

    private void expire() {
        List<Consumer<ShutdownTimeoutException>> handlers;
        List<Supplier<String>> suppliers;
        String expiredPhase;
        synchronized (this) {
            if (!state.compareAndSet(State.ACTIVE, State.EXPIRING)) {
                return;
            }
            if (timerId >= 0) {
                vertx.cancelTimer(timerId);
            }
            expiredPhase = phase;
            suppliers = new ArrayList<>(diagnosticSuppliers);
            diagnosticSuppliers.clear();
            handlers = new ArrayList<>(expiryHandlers);
            expiryHandlers.clear();
        }

        List<String> diagnostics = new ArrayList<>();
        for (Supplier<String> supplier : suppliers) {
            try {
                String diagnostic = supplier.get();
                if (diagnostic != null && !diagnostic.isEmpty()) {
                    diagnostics.add(diagnostic);
                }
            } catch (RuntimeException error) {
                diagnostics.add("diagnostic unavailable: " + error.getClass().getSimpleName());
            }
        }
        ShutdownTimeoutException failure = new ShutdownTimeoutException(timeoutMillis, expiredPhase, diagnostics);
        synchronized (this) {
            timeoutException = failure;
            state.set(State.EXPIRED);
            handlers.addAll(expiryHandlers);
            expiryHandlers.clear();
            // Root/registry lifecycle futures are failed only after expiry hooks have begun cleanup.
        }
        for (Consumer<ShutdownTimeoutException> handler : handlers) {
            try {
                handler.accept(failure);
            } catch (RuntimeException ignored) {
                // Expiry must still be reported even if best-effort cleanup callbacks fail.
            }
        }
        expiredPromise.tryFail(failure);
    }

    public static final class ShutdownTimeoutException extends RuntimeException {
        private final long timeoutMillis;
        private final String phase;
        private final List<String> diagnostics;

        private ShutdownTimeoutException(long timeoutMillis, String phase, List<String> diagnostics) {
            super("Shutdown deadline of " + timeoutMillis + "ms expired during " + phase
                    + (diagnostics.isEmpty() ? "" : "; unresolved=" + diagnostics));
            this.timeoutMillis = timeoutMillis;
            this.phase = phase;
            this.diagnostics = Collections.unmodifiableList(new ArrayList<>(diagnostics));
        }

        public long getTimeoutMillis() {
            return timeoutMillis;
        }

        public String getPhase() {
            return phase;
        }

        public List<String> getDiagnostics() {
            return diagnostics;
        }
    }
}
