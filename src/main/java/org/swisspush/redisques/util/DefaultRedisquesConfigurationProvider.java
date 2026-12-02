package org.swisspush.redisques.util;

import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.Message;
import io.vertx.core.eventbus.MessageConsumer;
import io.vertx.core.internal.ContextInternal;
import io.vertx.core.internal.VertxInternal;
import io.vertx.core.json.JsonObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.swisspush.redisques.util.RedisquesAPI.PROCESSOR_DELAY_MAX;
import static org.swisspush.redisques.util.RedisquesAPI.PROCESSOR_TIMEOUT;
import static org.swisspush.redisques.util.RedisquesConfiguration.PROP_PROCESSOR_DELAY_MAX;
import static org.swisspush.redisques.util.RedisquesConfiguration.PROP_PROCESSOR_TIMEOUT;

public class DefaultRedisquesConfigurationProvider implements RedisquesConfigurationProvider {

    private final Logger log = LoggerFactory.getLogger(DefaultRedisquesConfigurationProvider.class);
    private final Vertx vertx;
    private final AtomicInteger owners = new AtomicInteger();
    private MessageConsumer<JsonObject> configurationUpdatedConsumer;
    private Future<Void> consumerRegistration;
    private volatile RedisquesConfiguration redisquesConfiguration;

    private static final Set<String> ALLOWED_CONFIGURATION_VALUES = Stream.of("processorDelayMax", "processorTimeout")
            .collect(Collectors.toSet());

    public DefaultRedisquesConfigurationProvider(Vertx vertx, JsonObject config) {
        this.vertx = vertx;
        this.redisquesConfiguration = RedisquesConfiguration.fromJsonObject(config);
    }

    /**
     * Acquires this provider for a RedisQues instance.
     */
    public synchronized Future<Void> acquire() {
        if (configurationUpdatedConsumer != null && configurationUpdatedConsumer.isRegistered()) {
            owners.incrementAndGet();
            return Future.succeededFuture();
        }
        if (consumerRegistration != null) {
            return consumerRegistration.onSuccess(ignored -> owners.incrementAndGet());
        }
        consumerRegistration = registerConfigurationUpdatedConsumer()
                .onSuccess(ignored -> owners.incrementAndGet());
        return consumerRegistration;
    }

    /**
     * Releases a RedisQues instance and unregisters the consumer when it was the last owner.
     */
    public synchronized Future<Void> release() {
        int remainingOwners = owners.decrementAndGet();
        if (remainingOwners < 0) {
            owners.incrementAndGet();
            return Future.failedFuture("Configuration provider released without being acquired");
        }
        if (remainingOwners == 0) {
            if (consumerRegistration != null) {
                return consumerRegistration.compose(ignored -> unregisterConfigurationUpdatedConsumer());
            }
            return unregisterConfigurationUpdatedConsumer();
        }
        return Future.succeededFuture();
    }

    private Future<Void> unregisterConfigurationUpdatedConsumer() {
        return configurationUpdatedConsumer != null && configurationUpdatedConsumer.isRegistered()
                ? configurationUpdatedConsumer.unregister()
                : Future.succeededFuture();
    }

    private Future<Void> registerConfigurationUpdatedConsumer() {
        Promise<Void> promise = Promise.promise();
        ContextInternal context = ((VertxInternal) vertx).createEventLoopContext();
        context.runOnContext(ignored -> {
            try {
                // Avoid binding a shared provider to any individual verticle deployment.
                MessageConsumer<JsonObject> consumer = vertx.eventBus().consumer(redisquesConfiguration.getConfigurationUpdatedAddress(),
                        (Handler<Message<JsonObject>>) event -> {
                            log.info("Received configurations update");
                            setConfigurationValues(event.body(), false);
                        });
                consumer.completion().onComplete(registration -> {
                    synchronized (DefaultRedisquesConfigurationProvider.this) {
                        if (registration.succeeded()) {
                            configurationUpdatedConsumer = consumer;
                            consumerRegistration = null;
                            promise.complete();
                        } else {
                            consumerRegistration = null;
                            promise.fail(registration.cause());
                        }
                    }
                });
            } catch (RuntimeException ex) {
                synchronized (this) {
                    consumerRegistration = null;
                }
                promise.fail(ex);
            }
        });
        return promise.future();
    }

    @Override
    public RedisquesConfiguration configuration() {
        return this.redisquesConfiguration;
    }

    @Override
    public Result<Void, String> updateConfiguration(JsonObject configuration, boolean validateOnly) {
        return setConfigurationValues(configuration, validateOnly);
    }

    private Result<Void, String> setConfigurationValues(JsonObject configurationValues, boolean validateOnly) {
        if (configurationValues != null && !configurationValues.isEmpty()) {
            List<String> notAllowedConfigurationValues = findNotAllowedConfigurationValues(configurationValues.fieldNames());
            if (notAllowedConfigurationValues.isEmpty()) {
                try {
                    Long processorDelayMaxValue = configurationValues.getLong(PROCESSOR_DELAY_MAX);
                    Long processorTimeoutValue = configurationValues.getLong(PROCESSOR_TIMEOUT);

                    if(validateOnly) {
                        // Apply locally as well so direct provider users do not depend on a
                        // lifecycle-managed event-bus consumer to observe their own update.
                        setConfigurationValues(configurationValues, false);
                        vertx.eventBus().publish(configuration().getConfigurationUpdatedAddress(), configurationValues);
                    } else {
                        changeProperty(processorDelayMaxValue, PROP_PROCESSOR_DELAY_MAX);
                        changeProperty(processorTimeoutValue, PROP_PROCESSOR_TIMEOUT);
                    }
                    return Result.ok(null);
                } catch (ClassCastException ex) {
                    return Result.err("Value for configuration property '" + PROCESSOR_DELAY_MAX + "' is not a number");
                }
            } else {
                String notAllowedConfigurationValuesString = notAllowedConfigurationValues.toString();
                return Result.err("Not supported configuration values received: " + notAllowedConfigurationValuesString);
            }
        } else {
            return Result.err("Configuration values missing");
        }
    }

    private List<String> findNotAllowedConfigurationValues(Set<String> configurationValues) {
        if (configurationValues == null) {
            return Collections.emptyList();
        }
        return configurationValues.stream()
                .filter(p -> !ALLOWED_CONFIGURATION_VALUES.contains(p))
                .collect(Collectors.toList());
    }

    private void changeProperty(Long propertyValue, String propertyName){
        if(propertyValue != null) {
            JsonObject configJsonObject = configuration().asJsonObject();
            configJsonObject.put(propertyName, propertyValue);
            this.redisquesConfiguration = RedisquesConfiguration.fromJsonObject(configJsonObject);
            log.info("Updated configuration value of property '{}' to {}", propertyName, propertyValue);
        }
    }
}
