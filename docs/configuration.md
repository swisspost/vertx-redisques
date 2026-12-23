# RedisQues configuration and operations

[QueueDemo](../README.md#queuedemo) starts from the Java builder. For external JSON with queue rules, use the [conversion below](#load-json-from-a-file). Pass `config.asJsonObject()` to `DeploymentOptions.setConfig` before deploying. [RedisquesConfiguration](../src/main/java/org/swisspush/redisques/util/RedisquesConfiguration.java) defines the keys and defaults below.

## Configure a worker

A worker can listen for queue operations on one address while sending work to a processor on another. Give every collaborating owner the same Redis settings, prefix and addresses. Run unrelated demos with separate Redis data and unique addresses.

```json
{
  "address": "library-queues",
  "processor-address": "library-worker",
  "redis-prefix": "library:",
  "configuration-updated-address": "library-config-changes",
  "redisHost": "127.0.0.1",
  "redisPort": 6379,
  "processorTimeout": 30000,
  "shutdownTimeoutMs": 60000,
  "queueConfigurations": [
    {"pattern":"books-.*","retryIntervals":[2,5,30],"priority":60},
    {"pattern":"books-import","enqueuePatrolLimit":500,"priority":80}
  ]
}
```

Register a consumer at `library-worker` and send [enqueue requests](api-event-bus.md#enqueue-a-message) to `library-queues`. A failed `books-import` item waits 2 seconds, then 5, then 30 between later attempts. The second rule adds an approximate intake limit for that queue. It leaves the first rule's retry settings in effect.

Only `processorTimeout` and `processorDelayMax` can be changed through [POST /configuration](api-http.md#service-and-configuration) or `setConfiguration` with the default provider. Use the [per-queue operations](api-event-bus.md#configuration-and-lifecycle) for named rules. Store persistent deployment choices in application configuration. Avoid posting full configuration responses in logs or tickets because they can include passwords.

### Load JSON from a file

Read the example above into a string named `jsonText`. Use Vert.x `JsonObject` and `JsonArray` and import `org.swisspush.redisques.util.RedisquesConfiguration`. In this revision, parsing text can leave raw maps inside the array. The configuration loader casts each element to `JsonObject`, so wrap the elements before handing the configuration to the loader.

```java
JsonObject input = new JsonObject(jsonText);
JsonArray rules = input.getJsonArray("queueConfigurations");
if (rules != null) {
    JsonArray wrapped = new JsonArray();
    for (int i = 0; i < rules.size(); i++) {
        wrapped.add(rules.getJsonObject(i));
    }
    input.put("queueConfigurations", wrapped);
}
RedisquesConfiguration config = RedisquesConfiguration.fromJsonObject(input);
```

If you already build settings in Java, use `RedisquesConfiguration.with().queueConfigurations(rulesList).build()` with a `List<QueueConfiguration>`. This keeps the rules typed. See [QueueConfiguration](../src/main/java/org/swisspush/redisques/util/QueueConfiguration.java) and the [configuration tests](../src/test/java/org/swisspush/redisques/util/RedisquesConfigurationTest.java).

## Addresses and delivery

| JSON key | Default | Meaning |
| --- | --- | --- |
| `address` | `redisques` | Event bus address for client requests |
| `processor-address` | `redisques-processor` | Event bus address for the application processor |
| `configuration-updated-address` | `redisques-configuration-updated` | Publication address for runtime settings |
| `redis-prefix` | `redisques:` | Redis key prefix. Include the delimiter you want. |
| `refresh-period` | 10 | Consumer refresh interval and default retry delay, in seconds |
| `consumer-lock-multiplier` | 2 | Ownership lease in refresh intervals. The default lease is 20 seconds. |
| `checkInterval` | 60 | Seconds between eligible checks for stale queues. Use a positive value. |
| `emptyQueueLiveTimeMs` | -1 | A positive value allows a ready, idle empty queue to be deregistered after this many milliseconds. |
| `processorTimeout` | 240000 | Milliseconds to await the processor's reply. Values below 1 fall back to the default. |
| `processorDelayMax` | 0 | Upper bound on delay before dispatch in milliseconds. Zero disables the delay. |
| `shutdownTimeoutMs` | 240000 | Total budget for [draining, releasing ownership and cleanup](api-event-bus.md#awaitable-queue-owner-shutdown), in milliseconds |
| `queueConfigurations` | `[]` | Array of [per-queue settings](#per-queue-settings) |
| `queueConfigCleanupInterval` | 60000 | Milliseconds between checks for expired configurations. The scheduler uses at least 1000 ms. |

When several instances start together, the [node-local singleton provider](../src/main/java/org/swisspush/redisques/util/NodeLocalSingletonProvider.java) can wait up to 60 seconds for the initialization lock. This limit applies to acquiring the lock. Initialization itself can take longer.

## Redis connections

| JSON key | Default | Meaning |
| --- | --- | --- |
| `redisHost`, `redisPort` | `localhost`, 6379 | One Redis endpoint |
| `redisHosts`, `redisPorts` | `["localhost"]`, `[6379]` | Pair host and port arrays by index. The plural forms take precedence when both forms are supplied. |
| `redisClientType` | `STANDALONE` | Vert.x Redis client type. Use `CLUSTER` for a Redis Cluster deployment. |
| `redisReplicasType` | `NEVER` | Replica preference for cluster connections |
| `redisUser`, `redisPassword` | unset | Credentials for Redis ACL authentication. Provide the username with the password. |
| `redisAuth` | unset | Legacy password option |
| `redisEnableTls` | false | Use TLS for Redis connections |
| `redisConnectionKeepAlive` | false | TCP keepalive on Redis connections |
| `maxPoolSize` | 200 | Maximum pooled Redis connections |
| `maxPoolWaitingSize` | 2147483647 | Maximum requests waiting for a connection |
| `maxPipelineWaitingSize` | 2048 | Maximum queued waiting handlers |
| `redisReconnectAttempts` | 0 | Zero disables automatic reconnection. Use a positive attempt bound or -1 for unlimited retries. |
| `redisReconnectDelaySec` | 30 | Base backoff in seconds. The exponential multiplier is capped at 1024. |
| `redisPoolRecycleTimeoutMs` | 180000 | Pool recycling timeout in milliseconds. Set to -1 when using reconnection. |
| `redisReadyCheckIntervalMs` | -1 | A positive interval enables checks of `INFO Persistence` for `loading:0`. |

For a service that should reconnect after a Redis restart, merge the following settings into the deployment configuration.

```json
{
  "redisReconnectAttempts": -1,
  "redisReconnectDelaySec": 2,
  "redisPoolRecycleTimeoutMs": -1,
  "redisReadyCheckIntervalMs": 5000
}
```

[DefaultRedisProvider](../src/main/java/org/swisspush/redisques/util/DefaultRedisProvider.java) shares a reconnect attempt among callers. A later call can initiate another connection after automatic attempts run out. Obtain the current API from the provider for each operation. Commands already in flight can fail and are not replayed automatically. See [restart tests](../src/test/java/org/swisspush/redisques/util/DefaultRedisProviderRestartTest.java).

## HTTP listener

| JSON key | Default | Meaning |
| --- | --- | --- |
| `httpRequestHandlerEnabled` | false | Expose the [HTTP administration API](api-http.md) |
| `httpRequestHandlerPrefix` | `/queuing` | Base path without a trailing slash |
| `httpRequestHandlerPort` | 7070 | Listener port |
| `httpRequestHandlerAuthenticationEnabled` | false | Require HTTP Basic authentication |
| `httpRequestHandlerUsername`, `httpRequestHandlerPassword` | unset | Supply both nonempty values when authentication is enabled. Missing credentials can cause 500 responses. |
| `httpRequestHandlerUserHeader` | `x-rp-usr` | Records the lock requester. This header does not authenticate the caller. |
| `httpRequestHandlerMaxHeaderSize` | 8192 | Maximum HTTP header size in bytes |
| `httpRequestHandlerMaxInitialLineLength` | 4096 | Maximum initial request line size in bytes |
| `enableQueueNameDecoding` | true | Decode queue names from HTTP path segments. Disable when the stored names must stay encoded. |

Keep this interface on a restricted network. The listener exposes configuration, item modification and bulk deletion. Use a protected connection if credentials traverse a network. `redisEnableTls` applies to the Redis client only.

## Per-queue settings

Each object in `queueConfigurations` uses a Java regular expression that must match the **entire** queue name. For example, `books-.*` matches `books-import` and `books-sales`. The [provider](../src/main/java/org/swisspush/redisques/util/QueueConfigurationProvider.java) keys static configurations by pattern. Use distinct configuration names through the event bus to keep multiple settings for the same pattern. Updates and removals are applied locally and published to other running instances. Keep a copy of rules you need after a restart.

| Field | Default | Effect |
| --- | --- | --- |
| `pattern` | required | Full-match regex. In a runtime update `pattern` takes precedence over `filter`. |
| `priority` | 50 | Integer from 0 to 100. Higher wins. Ties use ascending configuration name. |
| `retryIntervals` | `[]` | Positive delays in seconds. Repeat the last value after exhausting the list. An empty list contributes no retry override. |
| `enqueueDelayFactorMillis` | 0 | Delay the success reply by the previous queue length times this factor, truncated to whole milliseconds. Use integers for runtime updates. |
| `enqueueMaxDelayMillis` | 0 | Positive values cap the reply delay. Zero leaves it uncapped. |
| `maxQueueEntries` | 0 | Positive values trim the list to the newest N entries. **Older pending messages can be lost.** |
| `enqueuePatrolLimit` | 0 | Positive threshold for rejecting incoming work based on the approximate size. |
| `maximumItemInBatchDispatch` | 0 | Values above 1 enable [batch delivery](#batch-delivery). |
| `minimumItemInBatchDispatch` | 0 | With batching enabled, wait for this list length before dispatch. Zero skips waiting. |
| `maxBatchItemDispatchWaitTimeout` | 0 | Wait threshold in seconds when a minimum is set. Zero disables the timeout. |
| `configExpireTimeout` | 0 | Lifetime of a named configuration in seconds since registration or refresh. Zero disables expiry. |

[Priority resolution](../src/main/java/org/swisspush/redisques/util/PrioritizedSettings.java) is independent for retry, enqueue delay, trim, patrol and batch settings. The delay factor and cap travel together. The batch fields travel together. A rule with a disabled setting can allow another matching rule to supply that setting. An out-of-range priority fails static configuration loading or rejects the dynamic update while preserving the previous rule.

Tied names compare as case-sensitive strings, so `Z-config` wins over `a-config` and `config10` wins over `config2`. Static rules use their pattern as the name. Give rules distinct priorities when the outcome matters.

For runtime changes, use `buildSetPerQueueConfiguration(configName, filter, settings)`. Pass a fresh settings object because the builder adds fields to it. An update with the same name refreshes `lastRegisterTime` and applies supplied settings. The current provider keeps an existing rule's compiled pattern. To change the regex, remove that named rule and create it again. Use `buildGetPerQueueConfiguration("*")` to inspect the result.

### Limit intake without discarding old work

For a queue containing 25 items, a delay factor of 4 and cap of 200 delay the next enqueue success reply by about 100 ms. The item has already been appended. Allow for the delay in the producer's timeout.

```json
{
  "pattern": "books-import",
  "enqueueDelayFactorMillis": 4,
  "enqueueMaxDelayMillis": 200,
  "enqueuePatrolLimit": 500
}
```

[Enqueue patrol](../src/main/java/org/swisspush/redisques/action/AbstractQueueAction.java) rejects when the cached length reaches the threshold. The [size cache](../src/main/java/org/swisspush/redisques/util/QueueStatisticsCollector.java) starts on first use and refreshes every 30 seconds. It can initially report zero and keeps the previous result after a failed refresh. The threshold is approximate. Use `maxQueueEntries` only when discarding older items is acceptable.

### Batch delivery

| Maximum | Minimum | Wait in seconds | What the processor receives |
| --- | --- | --- | --- |
| 0 or 1 | 0 | 0 | One original payload, no `batchQueue` flag |
| 10 | 0 | 0 | Up to ten payloads immediately. Even a single available item uses the batch format. |
| 10 | 3 | 5 | Wait for three items or the time threshold, then send up to ten matching items. |
| 10 | 3 | 0 | Wait for three. Low traffic can leave a queue waiting indefinitely. |

[QueueConsumerRunner](../src/main/java/org/swisspush/redisques/queue/QueueConsumerRunner.java) compares elapsed time with the last consumption timestamp during its checks. The timeout is not an exact deadline for each message. Keep the minimum at or below the maximum.

A maximum of 0 and a maximum of 1 deliver the same way but resolve priority differently. A rule with 0 defines no batch setting, so a lower-priority matching rule can still enable batching. A rule with 1 defines one and forces single delivery over lower-priority rules.

For JSON items, the first item sets the `method` and `uri` for a batch. With `PUT /books/1`, `PUT /books/1`, `PUT /books/2` in order, the first two can travel together. The third starts a later batch. The runner stops at the first mismatch, so a batch can be smaller than the minimum even when the list is long enough. Payloads that cannot be parsed as JSON objects skip this comparison.

The processor receives one message whose `payload` is a JSON array of the queued payloads. For example, two plain titles can arrive in one message.

```json
{"queue":"books-import","batchQueue":true,"payload":"[\"Dune\",\"Emma\"]"}
```

See the [processor example](api-event-bus.md#process-a-message) for decoding and acknowledgement. A failed batch can replay all its items.

## Memory, metrics and quotas

| JSON key | Default | What it controls |
| --- | --- | --- |
| `memoryUsageLimitPercent` | 100 | Reject enqueues when measured Redis memory usage exceeds this percentage. Valid range 0 to 100. |
| `memoryUsageCheckIntervalSec` | 60 | Positive interval in seconds for refreshing the memory reading |
| `queueSpeedIntervalSec` | 60 | Local processing counter window in seconds. A nonpositive value disables collection. |
| `dequeueStatisticReportIntervalSec` | -1 | A positive value enables writing this owner's dequeue timestamps to Redis at this interval in seconds. |
| `redisMonitoringEnabled` | true | Enables Redis INFO metrics when an address is configured |
| `publish-metrics-address` | unset | Destination for Redis metric events. Set a positive refresh period with this address. |
| `metric-storage-name` | `queue` | Storage name used to prefix Redis metrics |
| `metric-refresh-period` | 0 | Refresh interval in seconds. Choose a positive interval for periodic collection. |
| `micrometerMetricsEnabled` | false | Initialize Micrometer metrics |
| `micrometerMetricsIdentifier` | `default` | Label for a group of owners sharing metrics |
| `micrometerPerQueueMetricsEnabled` | false | Track individual consumer lifetimes. Also enable Micrometer. Many names can increase memory usage. |

[DefaultMemoryUsageProvider](../src/main/java/org/swisspush/redisques/util/DefaultMemoryUsageProvider.java) compares Redis `used_memory` with `maxmemory`, falling back to `total_system_memory` when needed. This setting concerns Redis memory. Monitor JVM memory separately.

### Micrometer

Supply a registry with `RedisQues.builder().withMeterRegistry(registry).build()` or initialize the default Vert.x Micrometer backend before deployment. [QueueMetrics](../src/main/java/org/swisspush/redisques/queue/QueueMetrics.java) resolves the registry during initialization. Set `micrometerMetricsEnabled` and choose a positive `metric-refresh-period` for periodic measurements. Use the same prefix and refresh period for owners sharing a registry and identifier. See [SharedMetricsOwner](../src/main/java/org/swisspush/redisques/metrics/SharedMetricsOwner.java).

```json
{
  "micrometerMetricsEnabled": true,
  "micrometerMetricsIdentifier": "library",
  "metric-refresh-period": 15
}
```

| [Meter IDs](../src/main/java/org/swisspush/redisques/util/MetricMeter.java) | What to watch |
| --- | --- |
| `redisques.enqueue.success`, `redisques.enqueue.fail`, `redisques.dequeue` | Intake and removal counters |
| `redisques.active.queues`, `redisques.max.queue.size` | Number of active queues and largest backlog |
| `redisques.queue.state.ready.size`, `redisques.queue.state.consuming.size` | Queues by processing state |
| `redisques.queue.consumers`, `redisques.queue.consumer.life.cycle` | Consumer count and per-queue lifetime tracking |

For a local Prometheus endpoint, add a compatible Micrometer Prometheus registry to the application. Configure Vert.x before deploying RedisQues. The example uses `io.vertx.core.VertxOptions`, `io.vertx.core.http.HttpServerOptions` and the two options classes from `io.vertx.micrometer`.

```java
MicrometerMetricsOptions metrics = new MicrometerMetricsOptions()
    .setPrometheusOptions(new VertxPrometheusOptions()
        .setStartEmbeddedServer(true)
        .setEmbeddedServerOptions(new HttpServerOptions().setHost("127.0.0.1").setPort(9101))
        .setEnabled(true))
    .setEnabled(true);
Vertx instrumented = Vertx.vertx(new VertxOptions().setMetricsOptions(metrics));
```

Deploy the owner on `instrumented` and check `curl -sS http://127.0.0.1:9101/metrics`. Exporters can convert dots to underscores and append counter suffixes. This listener is separate from the queue administration API.

For Redis INFO publication, configure `publish-metrics-address` and a positive `metric-refresh-period`. [EventBusMetricsPublisher](../src/main/java/org/swisspush/redisques/util/EventBusMetricsPublisher.java) sends objects with `name`, `action` set to `set` and numeric `n`.

### Concurrency limits

[RedisQuesBuilder](../src/main/java/org/swisspush/redisques/RedisQuesBuilder.java) accepts Java semaphores to limit concurrent work. Each retry property defaults to **-1 ms** for immediate rejection when permits are unavailable.

> **Warning:** Enabling any of these retry timeouts risks severe latency and blocked threads throughout the application. Do not enable them unless you know exactly what you are doing.

| JSON key | Builder method for the corresponding semaphore |
| --- | --- |
| `redisMonitoringReqQuotaAcquireRetryTimeMs` | `withRedisMonitoringReqQuota` |
| `checkQueueRequestsQuotaAcquireRetryTimeMs` | `withCheckQueueRequestsQuota` |
| `queueStatsRequestQuotaAcquireRetryTimeMs` | `withQueueStatsRequestQuota` |
| `getQueuesItemsCountRedisRequestQuotaAcquireRetryTimeMs` | `withGetQueuesItemsCountRedisRequestQuota` |
| `activeQueueRegRefreshReqQuotaAcquireRetryTimeMs` | `withActiveQueueRegRefreshReqQuota` |

For a Hazelcast cluster using Vert.x shared locks, check the cluster's CP semaphore configuration separately. The existing cluster setup expects a semaphore named `__vertx.*` with one initial permit and JDK compatibility disabled. This is independent of the local concurrency limits above.

## Check a configuration change

- Start with [RedisquesConfigurationTest](../src/test/java/org/swisspush/redisques/util/RedisquesConfigurationTest.java) for defaults and serialization.
- Use [QueueConfigurationProviderTest](../src/test/java/org/swisspush/redisques/util/QueueConfigurationProviderTest.java) for overlapping rules, expiry and removal. [QueueStatisticsCollectorQueueSizeCacheTest](../src/test/java/org/swisspush/redisques/util/QueueStatisticsCollectorQueueSizeCacheTest.java) covers the cache used by enqueue patrol.
- Inspect the [HTTP monitor and direct counts](api-http.md#monitoring) before and after changing limits. For a delayed queue, check the lock and last failure before changing its retry policy.
