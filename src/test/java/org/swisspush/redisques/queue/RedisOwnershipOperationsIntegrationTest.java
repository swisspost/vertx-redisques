package org.swisspush.redisques.queue;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.swisspush.redisques.util.DefaultRedisProvider;
import org.swisspush.redisques.util.RedisProvider;
import org.swisspush.redisques.util.RedisquesConfiguration;
import org.swisspush.redisques.util.RedisquesConfigurationProvider;
import redis.clients.jedis.Jedis;

import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.*;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class RedisOwnershipOperationsIntegrationTest {
    private final String prefix = "redisques:ownership-integration:" + UUID.randomUUID() + ":";
    private final String releaseKey = prefix + "release";
    private final String renewKey = prefix + "renew";
    private final String refreshKey = prefix + "refresh";
    private final String boundedRenewKey = prefix + "bounded-renew";

    private Vertx vertx;
    private Jedis jedis;
    private RedisService redisService;

    @Before
    public void setUp() throws Exception {
        vertx = Vertx.vertx();
        jedis = new Jedis("localhost", 6379, 5000);
        RedisquesConfigurationProvider configurationProvider = mock(RedisquesConfigurationProvider.class);
        when(configurationProvider.configuration()).thenReturn(RedisquesConfiguration.with()
                .redisHost("localhost")
                .redisPort(6379)
                .redisReconnectAttempts(0)
                .redisReadyCheckIntervalMs(0)
                .build());
        RedisProvider redisProvider = new DefaultRedisProvider(vertx, configurationProvider);
        redisService = new RedisService(vertx, redisProvider, configurationProvider);
        get(redisProvider.redis());
    }

    @After
    public void tearDown() throws Exception {
        try {
            if (jedis != null) {
                jedis.del(releaseKey, renewKey, refreshKey, boundedRenewKey);
                jedis.close();
            }
        } finally {
            if (vertx != null) {
                get(vertx.close());
            }
        }
    }

    @Test(timeout = 10000)
    public void releaseDeletesOnlyTheExpectedOwnerAndReportsAbsentKeys() throws Exception {
        jedis.set(releaseKey, "replacement-owner");
        assertFalse(get(redisService.releaseOwnership(releaseKey, "old-owner")));
        assertEquals("replacement-owner", jedis.get(releaseKey));

        assertFalse(get(redisService.releaseOwnership(prefix + "absent", "old-owner")));

        jedis.set(releaseKey, "old-owner");
        assertTrue(get(redisService.releaseOwnership(releaseKey, "old-owner")));
        assertNull(jedis.get(releaseKey));
    }

    @Test(timeout = 10000)
    public void delayedRenewDoesNotExtendAReplacementOwnersLease() throws Exception {
        jedis.psetex(renewKey, 30000, "replacement-owner");
        long ttlBefore = jedis.pttl(renewKey);

        assertFalse(get(redisService.renewOwnership(renewKey, "old-owner", 120000)));

        long ttlAfter = jedis.pttl(renewKey);
        assertEquals("replacement-owner", jedis.get(renewKey));
        assertTrue("replacement lease must still exist", ttlAfter > 0);
        assertTrue("mismatched renewal must not extend the replacement lease", ttlAfter <= ttlBefore);
    }

    @Test(timeout = 10000)
    public void refreshReturnsReplacementOwnerWithoutExtendingItsLease() throws Exception {
        jedis.psetex(refreshKey, 30000, "replacement-owner");
        long ttlBefore = jedis.pttl(refreshKey);

        assertEquals("replacement-owner", get(redisService.refreshOwnershipAndGet(refreshKey, "old-owner", 120000)).toString());

        long ttlAfter = jedis.pttl(refreshKey);
        assertEquals("replacement-owner", jedis.get(refreshKey));
        assertTrue("replacement lease must still exist", ttlAfter > 0);
        assertTrue("mismatched refresh must not extend the replacement lease", ttlAfter <= ttlBefore);
    }

    @Test(timeout = 10000)
    public void matchingOwnerRenewalSetsTheRequestedLeaseBound() throws Exception {
        jedis.set(boundedRenewKey, "current-owner");

        assertTrue(get(redisService.renewOwnership(boundedRenewKey, "current-owner", 10000)));

        long ttl = jedis.pttl(boundedRenewKey);
        assertTrue("renewal must set a live expiration", ttl > 0);
        assertTrue("renewed TTL must not exceed the requested lease", ttl <= 10000);
        assertEquals("current-owner", jedis.get(boundedRenewKey));
    }

    private static <T> T get(Future<T> future) throws Exception {
        return future.toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }
}
