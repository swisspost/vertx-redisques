package org.swisspush.redisques;

import io.vertx.core.DeploymentOptions;
import io.vertx.core.Handler;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.MessageConsumer;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.unit.Async;
import io.vertx.ext.unit.TestContext;
import io.vertx.ext.unit.junit.Timeout;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.swisspush.redisques.util.RedisquesConfiguration;
import redis.clients.jedis.Jedis;

import static org.swisspush.redisques.util.RedisquesAPI.*;

/**
 * Created by florian.kammermann on 31.05.2016.
 */
public class RedisQuesProcessorRedeployTest extends AbstractTestCase {

    @Rule
    public Timeout rule = Timeout.seconds(20);

    private static final String CUSTOM_REDIS_KEY_PREFIX = "mycustomredisprefix:";

    @Override
    protected String getRedisPrefix() {
        return CUSTOM_REDIS_KEY_PREFIX;
    }

    @BeforeClass
    public static void deployRedisques(TestContext context) {
        vertx = Vertx.vertx();
        jedis = new Jedis("localhost", 6379, 5000);
        deployRedisques(context, 2, null);
    }

    @After
    public void tearDown(TestContext context) {
        vertx.close().onComplete(context.asyncAssertSuccess());
    }

    protected static void deployRedisques(TestContext context, int refreshPeriod, Handler<Void> onDeployed) {
        JsonObject config = RedisquesConfiguration.with()
                .redisPrefix(CUSTOM_REDIS_KEY_PREFIX)
                .processorAddress("processor-address")
                .refreshPeriod(refreshPeriod)
                .build()
                .asJsonObject();

        RedisQues redisQues = new RedisQues();
        redisQues.disableMigrationTool();
        vertx.deployVerticle(redisQues, new DeploymentOptions().setConfig(config)).onComplete(context.asyncAssertSuccess(event -> {
            deploymentId = event;
            keyspaceHelper =  redisQues.getKeyspaceHelper();
            log.info("vert.x Deploy - {} was successful.", redisQues.getClass().getSimpleName());
            if (onDeployed != null) {
                onDeployed.handle(null);
            }
        }));
    }


    /**
     *  This test checks if an existing queue is processed after the redisques verticle is redeployed.
     *  The graceful undeploy removes the owner registration, so the queue must be recovered by check.
     */
    @Test
    public void notActiveQueueActivatedThroughCheckAfterRedeploy(TestContext context) {
        Async async = context.async();
        flushAll();

        final MessageConsumer<JsonObject> queueProcessor = vertx.eventBus().consumer("processor-address");

        queueProcessor.handler(message -> {

            // assert the values we sent too
            context.assertEquals("check-queue", message.body().getString("queue"));
            context.assertEquals("hello", message.body().getString("payload"));

            // assert that there is a consumer assigned
            String consumer = jedis.get(getConsumersRedisKeyPrefix() + "check-queue");
            context.assertNotNull(consumer);

            // assert that value is still in the queue
            String queueValueInRedis = jedis.lindex(getQueuesRedisKeyPrefix() + "check-queue", 0);
            context.assertEquals("hello", queueValueInRedis);

            // Unregister the old processor before replying so it cannot receive a retry.
            queueProcessor.unregister().onComplete(context.asyncAssertSuccess(unregistered -> {
                message.reply(new JsonObject().put(STATUS, ERROR));

                // Undeploy and redeploy on the same Vertx instance.
                vertx.undeploy(deploymentId).onComplete(context.asyncAssertSuccess(undeployed -> {
                    // Keep the periodic check out of the way; this test triggers check explicitly.
                    deployRedisques(context, 60, deployed -> {
                        // The failed head is still persisted, but graceful undeploy removed its owner.
                        context.assertNull(jedis.get(getConsumersRedisKeyPrefix() + "check-queue"));
                        context.assertEquals("hello", jedis.lindex(getQueuesRedisKeyPrefix() + "check-queue", 0));

                        final MessageConsumer<JsonObject> queueProcessorAfterRedeploy = vertx.eventBus().consumer("processor-address");
                        queueProcessorAfterRedeploy.handler(messageAfterRedeploy -> {
                            context.assertEquals("check-queue", messageAfterRedeploy.body().getString("queue"));
                            context.assertEquals("hello", messageAfterRedeploy.body().getString("payload"));
                            messageAfterRedeploy.reply(new JsonObject().put(STATUS, OK));
                            queueProcessorAfterRedeploy.unregister().onComplete(context.asyncAssertSuccess(unregisteredProcessor -> async.complete()));
                        });

                        queueProcessorAfterRedeploy.completion().onComplete(registered -> {
                            if (registered.failed()) {
                                context.fail(registered.cause());
                                return;
                            }
                            // Model an inactive queue without waiting three refresh periods.
                            jedis.zadd(keyspaceHelper.getQueuesKey(), 0, "check-queue");
                            context.assertEquals(0.0, jedis.zscore(keyspaceHelper.getQueuesKey(), "check-queue"));
                            // check is fire-and-forget; successful processor delivery proves it ran.
                            vertx.eventBus().send(getRedisquesAddress(), buildCheckOperation());
                        });
                    });
                }));
            }));
        });

        queueProcessor.completion().onComplete(registered -> {
            if (registered.failed()) {
                context.fail(registered.cause());
                return;
            }
            final JsonObject operation = buildEnqueueOperation("check-queue", "hello");
            eventBusSend(operation, reply -> {
                if (reply.failed()) {
                    context.fail(reply.cause());
                    return;
                }
                context.assertEquals(OK, reply.result().body().getString(STATUS));
            });
        });
    }
}
