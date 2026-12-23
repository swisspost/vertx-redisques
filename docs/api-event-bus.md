# RedisQues event bus API

[QueueDemo](../README.md#queuedemo) shows a complete producer and processor. The default addresses have different jobs.

| Address | Who receives the message |
| --- | --- |
| `redisques` | RedisQues receives producer and administration operations. Override with `address`. |
| `redisques-processor` | Your application receives work and replies after processing it. Override with `processor-address`. |
| `redisques-configuration-updated` | The default configuration provider publishes accepted runtime changes. Override with `configuration-updated-address`. |

Use [RedisquesAPI](../src/main/java/org/swisspush/redisques/util/RedisquesAPI.java) to build requests. The tables cover its `QueueOperation` values, including operations dispatched directly by [RedisQues](../src/main/java/org/swisspush/redisques/RedisQues.java). Most requests are JSON objects with `operation` and a nested `payload`. For enqueue operations the `message` payload belongs at the top level.

## Enqueue a message

With a deployed instance and an existing `Vertx vertx`, import `io.vertx.core.json.JsonObject` and `org.swisspush.redisques.util.RedisquesAPI`. Wait for the reply to learn whether RedisQues accepted the item.

```java
JsonObject operation = RedisquesAPI.buildEnqueueOperation("learn-books", "Dune");
vertx.eventBus().<JsonObject>request("redisques", operation)
    .onSuccess(reply -> {
        JsonObject body = reply.body();
        if ("ok".equals(body.getString("status"))) {
            System.out.println("Accepted");
        } else {
            System.err.println(body.encode());
        }
    })
    .onFailure(error -> System.err.println(error.getMessage()));
```

The request above sends this JSON.

```json
{"operation":"enqueue","payload":{"queuename":"learn-books"},"message":"Dune"}
```

Expect `{"status":"ok","message":"enqueued"}`. An operation can return `{"status":"error","message":"patrol limit reached"}` in a **successful event bus reply**. Also handle a failed request, such as a timeout or a missing consumer. A timeout alone cannot tell you whether the write reached Redis.

## Process a message

A single delivery has `queue` and the queued `payload`. Register your processor before submitting work.

```java
vertx.eventBus().<JsonObject>consumer("redisques-processor", job -> {
    JsonObject work = job.body();
    String payload = work.getString("payload");
    if (work.getBoolean("batchQueue", false)) {
        new io.vertx.core.json.JsonArray(payload).forEach(System.out::println);
    } else {
        System.out.println(payload);
    }
    job.reply(new JsonObject().put("status", "ok"));
});
```

This example prints the work. Replace printing with your application logic and acknowledge only after all work succeeds. The [runner](../src/main/java/org/swisspush/redisques/queue/QueueConsumerRunner.java) requires the exact string `ok` in `status`. A processor can reply `{"status":"error","message":"backend unavailable"}` to keep the work pending. A missing reply, a timeout or an unsuccessful status can lead to redelivery.

- Single delivery looks like `{"queue":"learn-books","payload":"Dune"}`.
- A batch has `batchQueue: true`. Parse `payload` as a JSON array of the queued **payloads**. If each payload contains JSON, parse each entry separately. The reply applies to the whole batch.
- Retries hold up later work in the same queue. The default delay is `refresh-period` seconds. [Configure backoff and batch grouping](configuration.md#per-queue-settings) per queue.
- Acknowledged work still needs a Redis dequeue. Make side effects idempotent, for example by recording a unique order ID in the same transaction as the update.

## Operation reference

Builder names below are methods on `RedisquesAPI`. In the tables, `q` is the queue name, `i` a zero-based integer index, `user` a requester string and `filter` a Java regular expression. Supply `JsonArray` for lists of names. Most replies contain `status`. The tables identify fields outside `value` and operations with a different reply format.

### Queues and items

| Operation | Java builder | Input and reply |
| --- | --- | --- |
| `enqueue` | `buildEnqueueOperation(q, message)` | `message` is the payload. Appends, notifies a consumer and replies with `message: "enqueued"`. |
| `lockedEnqueue` | `buildLockedEnqueueOperation(q, message, user)` | Set `payload.requestedBy`, lock the queue and enqueue the message. Use `deleteLock` to resume. |
| `getQueues` | `buildGetQueuesOperation(filter)` | Active queue names under `value.queues`. Omit the argument to include all. |
| `getQueuesCount` | `buildGetQueuesCountOperation(filter)` | Number of active names in `value`. Also accepts no argument. |
| `getQueueItemsCount` | `buildGetQueueItemsCountOperation(q)` | A single Redis list length in `value`. Missing lists return 0. |
| `getQueuesItemsCount` | `buildGetQueuesItemsCountOperation(filter)` | Across queues. Top-level `queues` contains objects with `name` and `size`. See the reload note below. |
| `getQueueItems` | `buildGetQueueItemsOperation(q, "10")` | Pass a **string** limit or null for the default 50. `value` is an array of payloads. `info` holds the returned and total counts, in that order. |
| `getQueueItem` | `buildGetQueueItemOperation(q, i)` | `value` contains the stored payload. An absent item gives `status: "error"`. |
| `addQueueItem` | `buildAddQueueItemOperation(q, buffer)` | Append the payload in `payload.buffer` directly for maintenance. Use `enqueue` to schedule normal consumption. |
| `replaceQueueItem` | `buildReplaceQueueItemOperation(q, i, buffer)` | Replace the indexed payload with `payload.buffer`. |
| `deleteQueueItem` | `buildDeleteQueueItemOperation(q, i)` | Remove the indexed item. |
| `deleteAllQueueItems` | `buildDeleteAllQueueItemsOperation(q, unlock)` | Delete the list. `value` counts deleted list keys. Omit the boolean to retain the lock. |
| `bulkDeleteQueues` | `buildBulkDeleteQueuesOperation(names)` | `payload.queues` lists the queues to clear. `value` is the deleted key count. Locks remain. |

[Active queue lookups](../src/main/java/org/swisspush/redisques/action/AbstractQueueAction.java) use a 120-second activity window. Name filters use regex substring matching. For an exact match use `^learn-books$`. The list and its activity record have separate lifetimes. Lock the queue before maintenance so an active consumer is less likely to shift indices. The [HTTP interface](api-http.md#queues-and-items) explicitly checks for locks on indexed PUT and DELETE.

**Forcing a size reload.** The two-argument helper writes `forceReload` under `payload`. [GetQueuesItemsCountAction](../src/main/java/org/swisspush/redisques/action/GetQueuesItemsCountAction.java) reads it from the top level in this revision. To request Redis lengths for all matching queues, send the following object or use `RedisquesAPI.buildGetQueuesItemsCountOperation("learn-.*").put("forceReload", true)`. For one queue, use `getQueueItemsCount`.

```json
{"operation":"getQueuesItemsCount","payload":{"filter":"learn-.*"},"forceReload":true}
```

### Locks

| Operation | Java builder | Input and reply |
| --- | --- | --- |
| `getAllLocks` | `buildGetAllLocksOperation(filter)` | `value.locks` lists matching names. Also accepts no argument. |
| `putLock` | `buildPutLockOperation(q, user)` | Record `requestedBy` and a timestamp in milliseconds. |
| `getLock` | `buildGetLockOperation(q)` | `value` is a JSON **string**. Parse it with `new JsonObject(body.getString("value"))`. A missing lock gives `{"status":"No such lock"}`. |
| `deleteLock` | `buildDeleteLockOperation(q)` | Release one lock without deleting pending items. |
| `bulkPutLocks` | `buildBulkPutLocksOperation(names, user)` | Lock names from `payload.locks` for `payload.requestedBy`. |
| `bulkDeleteLocks` | `buildBulkDeleteLocksOperation(names)` | Remove only the named locks. `value` counts deletions. |
| `deleteAllLocks` | `buildDeleteAllLocksOperation()` | **Release all locks** in the keyspace. `value` counts deletions. |

To inspect a queue without racing normal delivery, send `buildLockedEnqueueOperation("learn-books", "Dune", "reader")`, wait for success, then `buildGetQueueItemsOperation("learn-books", "1")`. With one stored item the result is `{"status":"ok","value":["Dune"],"info":[1,1]}`. Finish with `buildDeleteLockOperation("learn-books")`.

### Monitoring

| Operation | Java builder | Input and reply |
| --- | --- | --- |
| `monitor` | `buildMonitorOperation(true, 5)` | Requests the local [HTTP monitor](api-http.md#monitoring). `emptyQueues` includes empty queues, `limit` caps results. Returns `value.queues`. Requires the HTTP handler. |
| `getQueuesStatistics` | `buildGetQueuesStatisticsOperation(filter)` | Top-level `queues` with name, size, failures, backpressure, slowdown and speed. Also accepts no argument. |
| `getQueuesSpeed` | `buildGetQueuesSpeedOperation(filter)` | Top-level `speed` for the last local sampling interval. Also accepts no argument. |
| `getQueuesSizeStatistics` | `buildGetQueuesSizeStatisticsOperation()` | `payload` maps queue names to approximate lengths. |
| `getQueueRunningStates` | `buildGetQueueRunningStates(30000L, 0, 2000L)` | Returns `payload` as an array of maps, one per responding owner. Successful replies omit `status`. |

For running states, `lastUpdateWithInMs` filters on the last registration refresh. Use 0 for all. A positive `expectedReplies` ends collection as soon as that many verticles reply. With 0, collection waits for `timeoutMs`, default 2000 for nonpositive values. Set the caller's timeout longer and allow for partial results.

```json
{
  "operation": "getQueueRunningStates",
  "payload": {"lastUpdateWithInMs": 30000, "expectedReplies": 1, "timeoutMs": 2000}
}
```

One possible reply while a book is held follows.

```json
{
  "payload": [{
    "learn-books": {
      "state": "READY",
      "lastConsumedTimestampMillis": 1700000000000,
      "lastRegisterRefreshedMillis": 1700000000000,
      "queueItemSizeCounter": 1
    }
  }]
}
```

See [GetQueueRunningStatesAction](../src/main/java/org/swisspush/redisques/action/GetQueueRunningStatesAction.java), [QueueProcessingState](../src/main/java/org/swisspush/redisques/queue/QueueProcessingState.java) and the [4.1.54 migration notes](../CHANGELOG.md). During a mixed-version upgrade, running-state replies can be incomplete and size lookups can fall back to Redis.

### Configuration and lifecycle

| Operation | Java builder | Input and reply |
| --- | --- | --- |
| `getConfiguration` | `buildGetConfigurationOperation()` | `value` contains effective configuration, potentially including secrets. |
| `setConfiguration` | `buildSetConfigurationOperation(settings)` | With the default provider, a nonempty `JsonObject` of `processorTimeout` and/or `processorDelayMax` in milliseconds. |
| `setPerQueueConfiguration` | `buildSetPerQueueConfiguration(name, filter, settings)` | Set or refresh a [named queue rule](configuration.md#per-queue-settings). The builder adds `configName` and `filter` to the supplied object. |
| `getPerQueueConfiguration` | `buildGetPerQueueConfiguration(name)` | Direct object keyed by configuration name, **without** `status`. Use `"*"` for all. No match returns `{}`. |
| `deleteQueueConfiguration` | `buildDeletePerQueueConfiguration(name)` | Remove the named configuration. Queue items remain. |
| `check` | `buildCheckOperation()` | Ask the registry to check queues. Use `send` because there is no reply. |
| `reset` | `buildOperation(RedisquesAPI.QueueOperation.reset)` | Deletes consumer registration keys under this prefix. Can disrupt other owners. Use `send` because there is no reply. |
| `stop` | `buildStopOperation(30000L)` | Start shutdown of the receiving owner with a millisecond budget. Returns `status` and a failure `message` if applicable. |

For a configuration change, wait for the write reply before reading it back. This example sets retry delays of 2, 5 and then 15 seconds for queues starting with `learn-`. Clean up by requesting `RedisquesAPI.buildDeletePerQueueConfiguration("learn-retries")`.

```java
JsonObject settings = new JsonObject()
    .put("priority", 70)
    .put("retryIntervals", new io.vertx.core.json.JsonArray().add(2).add(5).add(15));
JsonObject change = RedisquesAPI.buildSetPerQueueConfiguration("learn-retries", "learn-.*", settings);
vertx.eventBus().<JsonObject>request("redisques", change)
    .compose(reply -> {
        if (!"ok".equals(reply.body().getString("status"))) {
            return io.vertx.core.Future.<io.vertx.core.eventbus.Message<JsonObject>>failedFuture(
                reply.body().encode());
        }
        return vertx.eventBus().<JsonObject>request("redisques",
            RedisquesAPI.buildGetPerQueueConfiguration("learn-retries"));
    })
    .onSuccess(reply -> System.out.println(reply.body().encodePrettily()))
    .onFailure(Throwable::printStackTrace);
```

### Awaitable queue-owner shutdown

Keep processors available until each owner finishes draining its in-flight work. With a deployed `RedisQues redisQues` instance use `redisQues.shutdown()` for the configured budget, or specify the total milliseconds.

```java
redisQues.shutdown(30_000L)
    .onSuccess(ignored -> System.out.println("Owner stopped"))
    .onFailure(error -> System.err.println(error.getMessage()));
```

The first valid call establishes the budget. Later calls and verticle stop join the same completion. Valid timeouts range from 1 to 2147483647 ms. With the event bus, `{"operation":"stop"}` uses the configured budget. A point-to-point request reaches one owner. Allow extra time for the reply in `DeliveryOptions`.

Shutdown stops new local acquisition, dispatch and retries. Accepted work must settle through dequeue, ownership release and cleanup. Other owners can continue with the backlog. A successful shutdown closes this owner's HTTP listener and internally created background services. The application retains its Vert.x instance, shared meter registry and any supplied memory provider.

On deadline expiry, inspect the failure phase and unresolved work. Cleanup continues on a best-effort basis. A pending Redis command or backend effect can still complete. Ownership expiration cannot fence off an already submitted dequeue. Stop application processors and close Vert.x only after coordinating all owners. See [shutdown tests](../src/test/java/org/swisspush/redisques/RedisQuesShutdownTest.java) and [owner lifecycle tests](../src/test/java/org/swisspush/redisques/queue/QueueOwnerShutdownTest.java).
