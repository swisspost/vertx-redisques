package org.swisspush.redisques.queue;

import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.redis.client.Command;
import io.vertx.redis.client.RedisAPI;
import io.vertx.redis.client.RedisConnection;
import io.vertx.redis.client.Request;
import io.vertx.redis.client.Response;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.swisspush.redisques.util.RedisProvider;
import org.swisspush.redisques.util.RedisquesConfigurationProvider;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.Assert.*;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.*;

public class RedisOwnershipOperationsTest {
    private RedisProvider redisProvider;
    private RedisAPI redisAPI;
    private RedisService redisService;

    @Before
    public void setUp() {
        redisProvider = mock(RedisProvider.class);
        redisAPI = mock(RedisAPI.class);
        when(redisProvider.redis()).thenReturn(Future.succeededFuture(redisAPI));
        redisService = new RedisService(null, redisProvider, mock(RedisquesConfigurationProvider.class));
    }

    @Test
    public void releaseOwnershipUsesSingleKeyCompareAndDelete() {
        Response response = integerResponse("1");
        when(redisAPI.eval(anyList())).thenReturn(Future.succeededFuture(response));

        Future<Boolean> result = redisService.releaseOwnership("lease:key", "owner-a");

        assertTrue(result.succeeded());
        assertEquals(Boolean.TRUE, result.result());
        List<String> args = capturedEvalArgs();
        assertEquals("1", args.get(1));
        assertEquals(Arrays.asList("lease:key", "owner-a"), args.subList(2, args.size()));
        assertTrue(args.get(0).contains("redis.call('GET', KEYS[1])"));
        assertTrue(args.get(0).contains("redis.call('DEL', KEYS[1])"));
    }

    @Test
    public void renewOwnershipUsesSingleKeyAndReturnsFalseForUnchangedOwnerMismatch() {
        Response response = integerResponse("0");
        when(redisAPI.eval(anyList())).thenReturn(Future.succeededFuture(response));

        Future<Boolean> result = redisService.renewOwnership("lease:key", "owner-a", 4500);

        assertTrue(result.succeeded());
        assertEquals(Boolean.FALSE, result.result());
        List<String> args = capturedEvalArgs();
        assertEquals("1", args.get(1));
        assertEquals(Arrays.asList("lease:key", "owner-a", "4500"), args.subList(2, args.size()));
        assertTrue(args.get(0).contains("redis.call('PEXPIRE', KEYS[1], ARGV[2])"));
    }

    @Test
    public void refreshOwnershipReturnsOriginalOwnerResponse() {
        Response owner = mock(Response.class);
        when(redisAPI.eval(anyList())).thenReturn(Future.succeededFuture(owner));

        Future<Response> result = redisService.refreshOwnershipAndGet("lease:key", "owner-a", 4500);

        assertTrue(result.succeeded());
        assertSame(owner, result.result());
        List<String> args = capturedEvalArgs();
        assertEquals("1", args.get(1));
        assertEquals(Arrays.asList("lease:key", "owner-a", "4500"), args.subList(2, args.size()));
        assertTrue(args.get(0).contains("return owner"));
    }

    @Test
    public void ownershipCommandPropagatesRedisFailure() {
        RuntimeException failure = new RuntimeException("Redis unavailable");
        when(redisAPI.eval(anyList())).thenReturn(Future.failedFuture(failure));

        Future<Boolean> result = redisService.releaseOwnership("lease:key", "owner-a");

        assertTrue(result.failed());
        assertSame(failure, result.cause());
    }

    @Test
    public void ownershipCommandFailsForInvalidResponseInsteadOfTreatingItAsFalse() {
        Response response = integerResponse("2");
        when(redisAPI.eval(anyList())).thenReturn(Future.succeededFuture(response));

        Future<Boolean> result = redisService.releaseOwnership("lease:key", "owner-a");

        assertTrue(result.failed());
        assertTrue(result.cause() instanceof IllegalStateException);
    }

    @Test
    public void guardedLpopDoesNotSubmitWhenGuardTurnsFalseWhileRedisIsResolving() {
        Promise<RedisAPI> redisPromise = Promise.promise();
        when(redisProvider.redis()).thenReturn(redisPromise.future());
        AtomicBoolean maySubmit = new AtomicBoolean(true);

        Future<Response> result = redisService.lpop(Arrays.asList("list:key"), maySubmit::get);
        maySubmit.set(false);
        redisPromise.complete(redisAPI);

        assertTrue(result.failed());
        assertTrue(result.cause().getMessage().contains("LPOP submission denied"));
        verify(redisAPI, never()).lpop(anyList());
    }

    @Test
    public void guardedOwnershipRenewDoesNotSubmitWhenGuardTurnsFalseWhileRedisIsResolving() {
        Promise<RedisAPI> redisPromise = Promise.promise();
        when(redisProvider.redis()).thenReturn(redisPromise.future());
        AtomicBoolean maySubmit = new AtomicBoolean(true);

        Future<Boolean> result = redisService.renewOwnership("lease:key", "owner-a", 4500, maySubmit::get);
        maySubmit.set(false);
        redisPromise.complete(redisAPI);

        assertTrue(result.failed());
        assertTrue(result.cause().getMessage().contains("Ownership renewal submission denied"));
        verify(redisAPI, never()).eval(anyList());
    }

    @Test
    public void guardedOwnershipRefreshDoesNotSubmitWhenGuardTurnsFalseWhileRedisIsResolving() {
        Promise<RedisAPI> redisPromise = Promise.promise();
        when(redisProvider.redis()).thenReturn(redisPromise.future());
        AtomicBoolean maySubmit = new AtomicBoolean(true);

        Future<Response> result = redisService.refreshOwnershipAndGet("lease:key", "owner-a", 4500, maySubmit::get);
        maySubmit.set(false);
        redisPromise.complete(redisAPI);

        assertTrue(result.failed());
        assertTrue(result.cause().getMessage().contains("Ownership refresh submission denied"));
        verify(redisAPI, never()).eval(anyList());
    }

    @Test
    public void guardedBatchDoesNotSubmitWhenGuardTurnsFalseWhileConnectionIsResolving() {
        Promise<RedisConnection> connectionPromise = Promise.promise();
        RedisConnection connection = mock(RedisConnection.class);
        when(redisProvider.redisConnection()).thenReturn(connectionPromise.future());
        AtomicBoolean maySubmit = new AtomicBoolean(true);

        Future<List<Response>> result = redisService.batch(
                Collections.singletonList(Request.cmd(Command.GET).arg("key")), maySubmit::get);
        maySubmit.set(false);
        connectionPromise.complete(connection);

        assertTrue(result.failed());
        assertTrue(result.cause().getMessage().contains("Redis batch submission denied"));
        verify(connection, never()).batch(anyList());
    }

    @Test
    public void removeHeadIfUnchangedUsesSingleKeyAndPassesDigests() {
        Response removed = mock(Response.class);
        when(removed.toLong()).thenReturn(2L);
        when(redisAPI.evalsha(anyList())).thenReturn(Future.succeededFuture(removed));

        Future<Long> result = redisService.removeHeadIfUnchanged("queue:key", Arrays.asList("d1", "d2"), () -> true);

        assertTrue(result.succeeded());
        assertEquals(Long.valueOf(2L), result.result());
        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<String>> captor = ArgumentCaptor.forClass((Class) List.class);
        verify(redisAPI).evalsha(captor.capture());
        List<String> args = captor.getValue();
        assertEquals(Arrays.asList("1", "queue:key", "2", "d1", "d2"), args.subList(1, args.size()));
        assertEquals(40, args.get(0).length());
        verify(redisAPI, never()).eval(anyList());
    }

    @Test
    public void removeHeadIfUnchangedFallsBackToEvalWithTheSameShaWhenTheScriptIsNotCached() {
        Response removed = mock(Response.class);
        when(removed.toLong()).thenReturn(1L);
        when(redisAPI.evalsha(anyList())).thenReturn(Future.failedFuture("NOSCRIPT No matching script. Please use EVAL."));
        when(redisAPI.eval(anyList())).thenReturn(Future.succeededFuture(removed));

        Future<Long> result = redisService.removeHeadIfUnchanged("queue:key", Collections.singletonList("d1"), () -> true);

        assertEquals(Long.valueOf(1L), result.result());
        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<String>> shaCaptor = ArgumentCaptor.forClass((Class) List.class);
        verify(redisAPI).evalsha(shaCaptor.capture());
        List<String> args = capturedEvalArgs();
        assertEquals(Arrays.asList("1", "queue:key", "1", "d1"), args.subList(1, args.size()));
        assertTrue(args.get(0).contains("redis.sha1hex(items[i]) ~= ARGV[i + 1]"));
        assertTrue(args.get(0).contains("redis.call('LTRIM', KEYS[1], count, -1)"));
        assertEquals("EVALSHA must address the script that EVAL sends", RedisService.sha1Hex(args.get(0).getBytes(java.nio.charset.StandardCharsets.UTF_8)), shaCaptor.getValue().get(0));
    }

    @Test
    public void removeHeadIfUnchangedDoesNotFallBackOnOtherFailures() {
        when(redisAPI.evalsha(anyList())).thenReturn(Future.failedFuture("ERR something else"));

        Future<Long> result = redisService.removeHeadIfUnchanged("queue:key", Collections.singletonList("d1"), () -> true);

        assertTrue(result.failed());
        verify(redisAPI, never()).eval(anyList());
    }

    @Test
    public void removeHeadIfUnchangedDoesNotFallBackToEvalWhenTheGuardTurnsFalse() {
        when(redisAPI.evalsha(anyList())).thenReturn(Future.failedFuture("NOSCRIPT No matching script"));
        AtomicBoolean maySubmit = new AtomicBoolean(true);
        AtomicBoolean firstCall = new AtomicBoolean(true);

        Future<Long> result = redisService.removeHeadIfUnchanged("queue:key", Collections.singletonList("d1"),
                () -> firstCall.getAndSet(false) && maySubmit.get());

        assertTrue(result.failed());
        assertTrue(result.cause().getMessage().contains("Head removal submission denied"));
        verify(redisAPI, never()).eval(anyList());
    }

    @Test
    public void removeHeadIfUnchangedWithoutItemsDoesNotCallRedis() {
        Future<Long> result = redisService.removeHeadIfUnchanged("queue:key", Collections.emptyList(), () -> true);

        assertEquals(Long.valueOf(0L), result.result());
        verify(redisAPI, never()).evalsha(anyList());
        verify(redisAPI, never()).eval(anyList());
    }

    @Test
    public void guardedHeadRemovalDoesNotSubmitWhenGuardTurnsFalseWhileRedisIsResolving() {
        Promise<RedisAPI> redisPromise = Promise.promise();
        when(redisProvider.redis()).thenReturn(redisPromise.future());
        AtomicBoolean maySubmit = new AtomicBoolean(true);

        Future<Long> result = redisService.removeHeadIfUnchanged("queue:key", Collections.singletonList("d1"), maySubmit::get);
        maySubmit.set(false);
        redisPromise.complete(redisAPI);

        assertTrue(result.failed());
        assertTrue(result.cause().getMessage().contains("Head removal submission denied"));
        verify(redisAPI, never()).evalsha(anyList());
        verify(redisAPI, never()).eval(anyList());
    }

    @Test
    public void itemDigestIsTakenFromRawBytesSoItemsWhichAreNotUtf8StillMatch() {
        byte[] notUtf8 = new byte[]{(byte) 0xC3, (byte) 0x28, 'a'};
        Response item = mock(Response.class);
        when(item.toBytes()).thenReturn(notUtf8);
        when(item.toString()).thenReturn(new String(notUtf8, java.nio.charset.StandardCharsets.UTF_8));

        assertEquals(RedisService.sha1Hex(notUtf8), RedisService.itemDigest(item));
        assertEquals("a9993e364706816aba3e25717850c26c9cd0d89d", RedisService.sha1Hex("abc".getBytes(java.nio.charset.StandardCharsets.UTF_8)));
    }

    private List<String> capturedEvalArgs() {
        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<String>> captor = ArgumentCaptor.forClass((Class) List.class);
        verify(redisAPI).eval(captor.capture());
        return captor.getValue();
    }

    private Response integerResponse(String value) {
        Response response = mock(Response.class);
        when(response.toString()).thenReturn(value);
        return response;
    }
}
