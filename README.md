# vertx-redisques
 
![Build Status](https://github.com/swisspost/vertx-redisques/actions/workflows/maven.yml/badge.svg)
[![codecov](https://codecov.io/gh/swisspost/vertx-redisques/branch/master/graph/badge.svg?token=z0zQXWoqzB)](https://codecov.io/gh/swisspost/vertx-redisques)
[![Maven Central](https://img.shields.io/maven-central/v/org.swisspush/redisques.svg)](http://search.maven.org/#artifactdetails|org.swisspush|redisques|2.2.0|)

A highly scalable redis-persistent queuing system for vert.x

## Getting Started
### Install
* Clone this repository or unzip [archive](https://github.com/swisspush/vertx-redisques/archive/master.zip)
* Install and start Redis
  * Debian/Ubuntu: `apt-get install redis-server`
  * Fedora/RedHat/CentOS: `yum install redis`
  * OS X: `brew install redis`
  * [Windows](https://github.com/MSOpenTech/redis/releases/download/win-2.8.2400/Redis-x64-2.8.2400.zip)
  * [Other](http://redis.io/download)

### Build
You need **Java 11** and Maven
```
cd vertx-redisques
mvn clean install
```

## Dynamic Queues

They are stored as redis lists, thus created only when needed and removed when empty. 
There is nothing left even if you just used thousands of queues with thousands of messages.

## Smart Consuming

It is guaranteed that a queue is consumed by the same RedisQuesVerticle instance (a consumer). 
If no consumer is registered for a queue, one is assigned (this uses redis setnx to ensure only one is assigned).
When idle for a given time, a consumer is removed. This prevents subscription leaks and makes recovering automatic
when a consumer dies.

## Safe Distribution

There is no single point of control/failure. Just create many instances of RedisQues, they will work together.
If an instance dies, its queues will be assigned to other instances.

## Configuration

The following configuration values are available:

| Property                                               | Default value                   | Description                                                                                                                                                                                                      |
|:-------------------------------------------------------|:--------------------------------|:-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| address                                                | redisques                       | The eventbus address the redisques module is listening to                                                                                                                                                        |
| configuration-updated-address                          | redisques-configuration-updated | The eventbus address the redisques module publishes the configuration updates to                                                                                                                                 |
| redis-prefix                                           | redisques:                      | Prefix for redis keys holding queues and consumers                                                                                                                                                               |
| processor-address                                      | redisques-processor             | Address of message processors                                                                                                                                                                                    |
| refresh-period                                         | 10                              | The frequency [s] of consumers refreshing their subscriptions to consume                                                                                                                                         |
| processorTimeout                                       | 240000                          | The timeout [ms] to wait for the queue processor to answer the event bus message                                                                                                                                 |
| shutdownTimeoutMs                                      | 240000                          | Total shutdown budget [ms], including draining, ownership release and cleanup. Valid range: 1..2147483647.                                                                                                      |
| processorDelayMax                                      | 0                               | The maximum delay [ms] to wait between queue items before notify the consumer                                                                                                                                    |
| redisHost                                              | localhost                       | The host where redis is running on                                                                                                                                                                               |
| redisPort                                              | 6379                            | The port where redis is running on                                                                                                                                                                               |
| redisAuth                                              |                                 | The authentication key (password) to connect to redis                                                                                                                                                            |
| maxPoolSize                                            | 200                             | The maximum size of the redis connection pool                                                                                                                                                                    |
| maxPoolWaitingSize                                     | -1                              | The maximum waiting requests for a connection from the pool                                                                                                                                                      |
| maxPipelineWaitingSize                                 | 2048                            | The maximum allowed queued waiting handlers                                                                                                                                                                      |
| checkInterval                                          | 60                              | The interval [s] to check timestamps of not-active / empty queues by executing **check** queue operation. _checkInterval_ value must be greater 0, otherwise the default is used.                                |
| queueSpeedIntervalSec                                  | 60                              | The interval [s] to check queue speed                                                                                                                                                                            |
| memoryUsageLimitPercent                                | 100                             | Percentage of the available system memory to be used by vertx-redisques. Only values between 0 and 100 are allowed. When the used memory ratio is higher than this limit, enqueues are rejected                  |
| memoryUsageCheckIntervalSec                            | 60                              | The interval [s] to check the current memory usage. _memoryUsageCheckIntervalSec_ value must be greater 0, otherwise the default is used.                                                                        |
| redisReconnectAttempts                                 | 0                               | The amount of attempts to reconnect when redis connection is lost. Use **0** to not reconnect at all or **-1** to reconnect indefinitely.                                                                        |
| redisReconnectDelaySec                                 | 30                              | The initial delay [s] before reconnecting when redis connection is lost. Failed attempts use exponential backoff, capped at 1024 times this delay.                                                              |
| redisPoolRecycleTimeoutMs                              | 180000                          | The timeout [ms] when the connection pool is recycled. Use **-1** when having reconnect feature enabled.                                                                                                         |
| redisMonitoringEnabled                                 | true                            | Enable / disable monitoring of redis metrics                                                                                                                                                                     |
| micrometerMetricsEnabled                               | false                           | Enable / disable collection of metrics using micrometer                                                                                                                                                          |
| micrometerMetricsIdentifier                            | default                         | Identifier to track values from multiple redisques instances                                                                                                                                                     |
| micrometerPerQueueMetricsEnabled                       | false                           | Enable / disable monitoring of per queue registration metric, Note: high memory usage and will have performance impact.                                                                                          |    
| httpRequestHandlerEnabled                              | false                           | Enable / disable the HTTP API                                                                                                                                                                                    |
| httpRequestHandlerAuthenticationEnabled                | false                           | Enable / disable authentication for the HTTP API                                                                                                                                                                 |
| httpRequestHandlerUsername                             |                                 | The username for the HTTP API authentication                                                                                                                                                                     |
| httpRequestHandlerPassword                             |                                 | The password for the HTTP API authentication                                                                                                                                                                     |
| enableQueueNameDecoding                                | true                            | Enable / disable the encoding of queue names when using the HTTP API                                                                                                                                             |
| httpRequestHandlerPrefix                               | /queuing                        | The url prefix for all HTTP API endpoints                                                                                                                                                                        |
| httpRequestHandlerPort                                 | 7070                            | The port of the HTTP API                                                                                                                                                                                         |
| httpRequestHandlerUserHeader                           | x-rp-usr                        | The name of the header property where the user information is provided. Used for the HTTP API                                                                                                                    |
| queueConfigurations                                    |                                 | Configure retry intervals, enqueue delaying and queue item limit for queue patterns                                                                                                                              |
| dequeueStatisticReportIntervalSec                      | -1                              | The interval [s] to publish the dequeue statistics into shared map. Use **-1** to not publish at all. In a hazelcast-cluster environment need config Semaphore first, see: [Semaphore Config](#Semaphore Config) |
| publish-metrics-address                                |                                 | The EventBus address to send collected redis metrics to                                                                                                                                                          |
| metric-storage-name                                    | queue                           | The name of the storage used in the published metrics                                                                                                                                                            |
| metric-refresh-period                                  | 0                               | The frequency [s] of collecting metrics from redis database. Use **0** or **-1** to not periodically collect metrics                                                                                             |
| redisMonitoringReqQuotaAcquireRetryTimeMs              | -1                              | Redis monitoring requests quota acquire retry delay time [ms]. Use **-1** to reject immediately                                                                                                                  |
| checkQueueRequestsQuotaAcquireRetryTimeMs              | -1                              | Check queue requests quota acquire retry delay time [ms]. Use **-1** to reject immediately                                                                                                                       |
| queueStatsRequestQuotaAcquireRetryTimeMs               | -1                              | Queue stats requests quota acquire retry delay time [ms]. Use **-1** to reject immediately                                                                                                                       |
| getQueuesItemsCountRedisRequestQuotaAcquireRetryTimeMs | -1                              | Get queues items count action  requests quota acquire retry delay time [ms]. Use **-1** to reject immediately                                                                                                    |
| activeQueueRegRefreshReqQuotaAcquireRetryTimeMs        | -1                              | Active queue register refresh requests quota acquire retry delay time [ms]. Use **-1** to reject immediately                                                                                                     |

### Startup singleton lock timeout

Concurrent RedisQues instances wait up to **60 seconds** to acquire the local singleton
initialization lock for the shared queue-configuration provider. This timeout applies
to lock acquisition, not the duration of initialization, and is not configurable.

### Redis reconnection

Automatic reconnection is disabled by default. To recover after a Redis restart, set
`redisReconnectAttempts` to **-1** (unlimited retries) or a positive attempt limit,
and set `redisPoolRecycleTimeoutMs` to **-1**. With reconnection enabled, the default
Redis provider invalidates a disconnected connection and shares a single connection
attempt between callers. A subsequent provider call can also initiate a connection
attempt, including after the automatic retry limit has been reached.

Commands already in flight can fail during a restart and are not replayed automatically.
Obtain the current API or connection from the provider for each operation rather than
caching it across reconnects.

### Warning about Quota Timeout Configuration

**WARNING**: Whoever enables any of those timeouts risks to cause severe
latency issues throughout the application! So DO NOT enable this feature
unless you know exactly what you're doing! If you do, DO NOT complain
due to latency issues and blocked threads. Because that's exactly what
that feature causes.



### Configuration util

The configurations have to be passed as JsonObject to the module. For a simplified configuration the _RedisquesConfigurationBuilder_ can be used.

Example:

```java
RedisquesConfiguration config = RedisquesConfiguration.with()
		.redisHost("anotherhost")
		.redisPort(1234)
		.build();

JsonObject json = config.asJsonObject();
```

Properties not overridden will not be changed. Thus remaining default.

To use default values only, the _RedisquesConfiguration_ constructor without parameters can be used:

```java
JsonObject json  = new RedisquesConfiguration().asJsonObject();
```

## RedisQues APIs

### Awaitable queue-owner shutdown

For a deployed `RedisQues` instance, call `shutdown()` to use `shutdownTimeoutMs`,
or `shutdown(long timeoutMs)` to supply the total budget in milliseconds. Native
verticle stop joins the same lifecycle. The first call establishes the budget;
later calls share its completion/failure and do not restart, extend or shorten it.

```java
redisQues.shutdown(30_000).onComplete(result -> {
    if (result.succeeded()) {
        // Accepted processor replies and dequeues, ownership release, and cleanup have settled.
        // Now stop the processor verticles and remaining application resources.
    } else {
        // Report the failure and unresolved operations; do not assume work was cancelled.
    }
});
```

Keep processor verticles available while queue owners drain. Shutdown stops new
local acquisition, processing and retries, but does not empty the backlog or
globally pause peers. A successful reply remains in flight until its dequeue
outcome settles. Ownership release and renewal are conditional on the expected
owner, using single-key atomic Redis operations.

On deadline expiry, shutdown fails with phase/unresolved-work diagnostics,
blocks new local dequeue/renewal submissions, and initiates best-effort cleanup.
A failed result is **not** confirmation that cleanup finished. Queues with
uncertain dequeues are not deliberately released by that failure path.
Already-submitted commands and backend effects cannot be cancelled reliably:
ownership TTL recovery is not storage-side dequeue fencing. Delivery remains
at-least-once, and safe forced handoff with a pending raw dequeue is not promised.

This is internal RedisQues ordering, not automatic shutdown ordering for all
co-deployed verticles during `vertx.close()`.

Successful shutdown also closes the Redisques HTTP listener and stops the
default memory poller and metrics scheduler created by that RedisQues instance.
Already-started background operations settle before final cleanup; listener
startup/closure and background stopping share the same total deadline.
Application-supplied memory providers, shared meter registries, and the Vert.x
instance are not closed by Redisques.

Redisques API for Vert.x - Eventbus

**Evenbus Settings:**

> address = redisque

### RedisquesAPI util
For a simplified working with the Redisques module, see the RedisquesAPI class:

> org.swisspush.redisques.util.RedisquesAPI

This class provides utility methods for a simple configuration of the queue operations. See _Queue operations_ chapter below for details.

### Queue operations
The following operations are available in the Redisques module.

#### getConfiguration

Request Data

```
{
    "operation": "getConfiguration"
}
```

Response Data

```
{
    "status": "ok" / "error",
    "value": <obj RESULT>
}
```

#### setConfiguration

Request Data

```
{
    "operation": "setConfiguration",
    "payload": {
        "<str propertyName>": <str propertyValue>,
        "<str property2Name>": <str property2Value>,
        "<str property3Name>": <str property3Value>
    }    
}
```

Response Data

```
{
    "status": "ok" / "error",
    "message": <string error message when status=error>
}
```

#### enqueue

Request Data

```
{
    "operation": "enqueue",
    "payload": {
        "queuename": <str QUEUENAME>
    },
    "message": {
        "method": "POST",
        "uri": <st REQUEST URI>,
        "payload": null
    }
}
```

Response Data

```
{
    "status": "ok" / "error",
    "message": "enqueued" / <str RESULT>
}
```

#### lockedEnqueue
Request Data

```
{
    "operation": "lockedEnqueue",
    "payload": {
        "queuename": <str QUEUENAME>,
        "requestedBy": <str user who created the lock>
    },
    "message": {
        "method": "POST",
        "uri": <st REQUEST URI>,
        "payload": null
    }
}
```
Response Data
```
{
    "status": "ok" / "error",
    "message": "enqueued" / <str RESULT>
}
```

#### getQueues

Request Data

```
{
    "operation": "getQueues"
}
```

Response Data

```
{
    "status": "ok" / "error",
    "value": <objArr RESULT>
}
```

#### getQueuesCount

Request Data

```
{
    "operation": "getQueuesCount",
    "payload": {
        "filter": <str regex pattern to filter queues to count (optional)>
    }
}
```

Response Data

```
{
    "status": "ok" / "error",
    "value": <long RESULT>
}
```

#### getQueueItemsCount

Request Data
```
{
    "operation": "getQueueItemsCount",
    "payload": {
        "queuename": <str QUEUENAME>
    }
}
```

Response Data
```
{
    "status": "ok" / "error",
    "value": <long RESULT>
}
```

#### check

Request Data
```
{
    "operation": "check"
}
```

Response Data
```
{}
```

#### reset

Request Data
```
{
    "operation": "reset"
}
```

Response Data
```
{}
```

#### stop

Stops the local queue owner and replies after the same lifecycle used by
`RedisQues.shutdown(...)`. The payload is optional; without it the configured
`shutdownTimeoutMs` is used. Malformed or unsupported timeouts return `error`
without starting shutdown.

Request Data
```
{
    "operation": "stop",
    "payload": {
        "shutdownTimeoutMs": 30000
    }
}
```

Response Data
```
{
    "status": "ok" / "error",
    "message": "Failure or timeout details (present on error)"
}
```

Use `RedisquesAPI.buildStopOperation(timeoutMs)` to build the request. Request
callers must inspect the reply's `status`; an event-bus response with `error` is
not a successful shutdown. Set the event-bus send timeout to cover the lifecycle
budget and transport overhead. A later stop request does not shorten a budget
already established by another caller. Fire-and-forget `send` remains supported,
but cannot report completion to its caller.

#### monitor

Request Data
```
{
    "operation": "monitor",
    "payload": {
        "emptyQueues": <boolean value to define whether to include empty queues or not>,
        "limit": <limit the amount of queues to return>
        "excludeDequeueStates": <set to true to excludes dequeues stats info>
    }
}
```

Response Data
```
{
    "status": "ok" / "error",
    "value": <objArr RESULT>
}
```

#### getQueueItems

Request Data
```
{
    "operation": "getQueueItems",
    "payload": {
        "queuename": <str QUEUENAME>,
        "limit": <str LIMIT>
    }
}
```

Response Data
```
{
    "status": "ok" / "error",
    "value": <objArr RESULT>,
    "info": <nbrArray with result array (value property) size and total queue item count (can be greater than limit)>
}
```

#### addQueueItem

Request Data
```
{
    "operation": "addQueueItem",
    "payload": {
        "queuename": <str QUEUENAME>,
        "buffer": <str BUFFERDATA>
    }
}
```

Response Data
```
{
    "status": "ok" / "error"
}
```

#### getQueueItem

Request Data
```
{
    "operation": "getQueueItem",
    "payload": {
        "queuename": <str QUEUENAME>,
        "index": <int INDEX>
    }
}
```

Response Data
```
{
    "status": "ok" / "error",
    "value": <obj RESULT>
}
```

#### replaceQueueItem

Request Data
```
{
    "operation": "replaceQueueItem",
    "payload": {
        "queuename": <str QUEUENAME>,
        "buffer": <str BUFFERDATA>,
        "index": <int INDEX>
    }
}
```

Response Data
```
{
    "status": "ok" / "error"
}
```

#### deleteQueueItem

Request Data
```
{
    "operation": "deleteQueueItem",
    "payload": {
        "queuename": <str QUEUENAME>,
        "index": <int INDEX>
    }
}
```

Response Data
```
{
    "status": "ok" / "error"
}
```

#### deleteAllQueueItems

Request Data
```
{
    "operation": "deleteAllQueueItems",
    "payload": {
        "queuename": <str QUEUENAME>,
        "unlock": true/false
    }
}
```

Response Data
```
{
    "status": "ok" / "error",
    "value": <long 1 when the queue was deleted, long 0 when no queue was found>
}
```

#### bulkDeleteQueues

Request Data
```
{
    "operation": "bulkDeleteQueues",
    "payload": {
        "queues": <JsonArray queues to delete>
    }
}
```

Response Data
```
{
    "status": "ok" / "error",
    "value": <Long Amount of deleted queues>
}
```

#### getAllLocks

Request Data
```
{
    "operation": "getAllLocks",
    "payload": {
        "filter": <str regex pattern to filter locks (optional)>
    }
}
```

Response Data
```
{
    "status": "ok" / "error",
    "value": <obj RESULT>
}
```

#### putLock

Request Data
```
{
    "operation": "putLock",
    "payload": {
        "queuename": <str QUEUENAME>,
        "requestedBy": <str user who created the lock>
    }
}
```

Response Data
```
{
    "status": "ok" / "error"
}
```

#### bulkPutLocks

Request Data
```
{
    "operation": "bulkPutLocks",
    "payload": {
        "locks": <JsonArray locks to add>,
        "requestedBy": <str user who created the locks>
    }
}
```

Response Data
```
{
    "status": "ok" / "error"
}
```

#### getLock

Request Data
```
{
    "operation": "getLock",
    "payload": {
        "queuename": <str QUEUENAME>
    }
}
```

Response Data
```
{
    "status": "ok" / "error",
    "value": <obj RESULT>
}
```

#### deleteLock

Request Data
```
{
    "operation": "deleteLock",
    "payload": {
        "queuename": <str QUEUENAME>
    }
}
```

Response Data
```
{
    "status": "ok" / "error"
}
```

#### bulkDeleteLocks

Request Data
```
{
    "operation": "bulkDeleteLocks",
    "payload": {
        "locks": <JsonArray locks to delete>
    }
}
```

Response Data
```
{
    "status": "ok" / "error",
    "value": <Long Amount of deleted locks>
}
```

#### deleteAllLocks

Request Data
```
{
    "operation": "deleteAllLocks"
}
```

Response Data
```
{
    "status": "ok" / "error",
    "value": <Long Amount of deleted locks>
}
```

#### getQueuesStatistics

Request Data
```
{
    "operation": "getQueueStatistics",
    "payload": {
        "filter": <str regex pattern to filter queues to retrieve statistics information (optional)>
    }
}
```

Response Data
```
{
    "status": "ok" / "error",
    "queues": [   <JsonArray of resulting queue statistics>
    {
      "name": <str QUEUENAME>
      "size": <Long Size of queue>
      "failures": <Long Number of current failure count of queue>
      "slowdownTime": <Long Current slowdown time in ms>
      "backpressureTime": <Long Current backpressure time in ms>
    }
    ]    
}
```

#### getQueuesSpeed

Request Data
```
{
    "operation": "getQueuesSpeed",
    "payload": {
        "filter": <str regex pattern to filter queues to retrieve the cumulated speed (optional)>
    }
}
```

Response Data
```
{
    "speed": <Long speed>
    "unitSec": <Long seconds>
}
```

#### setPerQueueConfiguration

For more details related to [Queue items batch dispatch](#queue-items-batch-dispatch)

Request Data
```
{
    "operation": "setPerQueueConfiguration",
    "payload": {
        "configName": <string of a queue config (request)>,
        "filter": <str regex pattern to apply to queues (request)>,
        "retryIntervals": <de queue retry intervals array (optional)>,
        "maxQueueEntries": <max queue items will keep (optional)>,
        "enqueueDelayFactorMillis": <max enqueue delay factor (optional)>,
        "enqueueMaxDelayMillis": <max enqueue delay in millis (optional)>,
        "maximumItemInBatchDispatch": <Maximum queue items allowed in a batch request (optional).>,
        "minimumItemInBatchDispatch": <Minimum queue items required to do a batch (optional)>,
        "maxBatchItemDispatchWaitTimeout": <Maximum number of seconds to wait for the queue to reach the minimum required number of items before dispatching, even if the minimum is not reached (optional)>,
        "configExpireTimeout": <config live time in seconds, after timeout the config will be removed (optional)>,
        "priority": <precedence 0-100 when several configs match the same queue, default 50 (optional)>
    }
}
```

Each config is stored under its `configName`, so several configs may share the same pattern. When more than one config matches a queue, every setting is resolved independently: among the matching configs that define the setting, the one with the highest `priority` wins; ties are broken by `configName` (alphabetical). A config that does not define a setting never hides that setting from a lower-priority config.

Notes on the tie-break:
* `configName` values are compared as plain strings (case-sensitive, character by character): uppercase sorts before lowercase (`Z-config` wins over `a-config`) and digits are not compared numerically (`config10` wins over `config2`).
* Static configs from the `queueConfigurations` module configuration have no `configName`; their `pattern` is used as the name, also for the tie-break.
* If the outcome matters, give the configs distinct priorities instead of relying on the name order.

Response Data
```
{
    "status": "ok" / "error"
}
```

#### getPerQueueConfiguration
Request Data
```
{
    "operation": "getPerQueueConfiguration",
    "payload": {
        "configName": <string of a queue config (optional)>
    }
}
```

Response Data (Empty configName, will return all configs)
```
{
    "queues-10s-fix-delay":
    {
        "pattern":"listener-hook-http.*",
        "retryIntervals":[10],
        "enqueueDelayFactorMillis":0.0,
        "enqueueMaxDelayMillis":0,
        "maxQueueEntries":0,
        "enqueuePatrolLimit":0,
        "priority":50
    }, 
    "queues-20s-fix-delay":
    {
        "pattern":"listener-hook-http-more-delay.*",
        "retryIntervals":[20],
        "enqueueDelayFactorMillis":0.0,
        "enqueueMaxDelayMillis":0,
        "maxQueueEntries":0,
        "enqueuePatrolLimit":0,
        "priority":50
    }, 
    .
    .
}
```

Response Data (with a exist configName)
```
{
    "queues-10s-fix-delay":
    {
        "pattern":"listener-hook-http.*",
        "retryIntervals":[10],
        "enqueueDelayFactorMillis":0.0,
        "enqueueMaxDelayMillis":0,
        "maxQueueEntries":0,
        "enqueuePatrolLimit":0,
        "priority":50
    }
}
```

Response Data (with a not-exist configName)
```
{
}
```

#### deleteQueueConfiguration

Request Data
```
{
    "operation": "deleteQueueConfiguration",
    "payload": {
        "configName": <string of a queue config (request)>
    }
}
```

Response Data
```
{
    "status": "ok" / "error"
}
```

#### getQueuesSizeStatistics

Request Data
```
{
    "operation": "getQueuesSizeStatistics",
    "payload": {}
}
```

Response Data
```
{
    "status": "ok" / "error",
    "payload": {
      "queue_1": 10,
      "queue_2": 25
    }
}
```

#### getQueueRunningStates

Broadcasts a request to all RedisQues verticle instances in the cluster and collects their local
in-memory queue running states (e.g. current queue item size counter, last consumed timestamp, last
register refreshed timestamp). Unlike `getQueuesSizeStatistics`, the raw per-instance states are
returned instead of a single merged result, allowing the caller to decide how to merge/aggregate them
(see `QueueStatisticsCollector#mergeQueueSzieFromAllQueueRunningStates`).

Request Data
```
{
    "operation": "getQueueRunningStates",
    "payload": {
        "lastUpdateWithInMs": <long only include queue states refreshed within this time window, in milliseconds; 0 means include all (optional, default 0)>,
        "expectedReplies": <int number of verticle replies to wait for before completing early; 0 means unknown, wait until timeout (optional, default 0)>,
        "timeoutMs": <long maximum time to wait for replies, in milliseconds; values <= 0 use the default timeout of 2000ms (optional)>
    }
}
```

Response Data
```
{
    "payload": [   <JsonArray with one JsonObject per verticle instance that replied>
        {
            "consumerId": <str consumer/verticle identifier>,
            "queues": {
                "<str QUEUENAME>": {
                    "state": <str current queue state, e.g. "CONSUMING" / "IDLE">,
                    "lastConsumedTimestampMillis": <long timestamp of the last consumed queue item>,
                    "lastRegisterRefreshedMillis": <long timestamp when this queue's registration was last refreshed>,
                    "queueItemSizeCounter": <long current queue item size counter>,
                    "rebalancePending": <boolean true only while a claimed queue awaits handoff confirmation (optional)>,
                    "rebalancePreviousOwner": <str previous consumer ID for a pending rebalance claim (optional)>
                },
                "<str ANOTHERQUEUENAME>": { ... }
            }
        }
    ]
}
```

Note: on failure, the response only contains `"status": "error"` (no `payload`).

#### rebalanceQueues

Triggers queue ownership rebalancing across active RedisQues verticle instances. All queues that
match the optional `filter` count toward the scoped ownership load, but only queues currently in
`READY` state are eligible to move. Set `dryRun` to `true` to preview how many moves would be
planned without changing ownership.

Balancing is based on the number of queues owned by each instance, not on the actual workload of those
queues, and queues that are currently being processed are never moved. A run therefore evens out the queue
count, but does not guarantee an even processing load. Nothing triggers a rebalance automatically; it only
happens when this operation is sent, so the caller decides how often it runs.
If a handoff cannot be confirmed (for example the source's release reply is lost), the target keeps the
claim pending (`rebalancePending` in the running state) and does not consume the queue. Such a claim is
reconciled by later `rebalanceQueues` requests and, otherwise, automatically by the target itself once it
has been pending for 2 minutes. If the previous owner does not respond, the target only takes the queue
over once that owner has also stopped refreshing its alive-consumer entry.

Only one rebalance that moves queues runs at a time across the whole cluster, no matter which instance receives the
request. It is guarded by the Redis key `<redisPrefix>rebalance:lock`, which is owned by a random token, extended before
every move and released when the run ends. If the instance running it dies, the lock expires on its own after about 30
seconds (plus `runningStateTimeoutMs`). A request that arrives meanwhile is rejected with `"status": "error"` and
`"errorType": "rebalance in progress"`; callers can simply retry later. A `dryRun` does not need the lock. The per-queue
handoff stays safe even if the lock is lost, in which case the run skips its remaining moves with the reason `lock-lost`.

Request Data
```
{
    "operation": "rebalanceQueues",
    "payload": {
        "filter": <str regex pattern to restrict the queues to rebalance (optional)>,
        "dryRun": <boolean when true, only calculate the rebalance plan (optional, default false)>,
        "maxMovesPerRun": <int maximum amount of queue moves to execute in one run; must be at least 1, values above 100 are capped to 100 (optional, default 100)>,
        "runningStateTimeoutMs": <long maximum time in milliseconds to wait for the running state replies of all instances; between 1 and 60000 (optional, default 2000)>
    }
}
```

Note: a `maxMovesPerRun` of `0` or negative, or a `runningStateTimeoutMs` outside its range, is rejected with `"status": "error"`, `"errorType": "bad input"`. A run that cannot take the cluster-wide lock is rejected with `"status": "error"`, `"errorType": "rebalance in progress"`.

Response Data
```
{
    "status": "ok" / "error",
    "value": {
        "plannedMoves": <int amount of moves selected by the planner>,
        "executedMoves": <int amount of moves that were actually completed>,
        "skipped": <int amount of planned moves that were skipped during execution>,
        "reasonsByQueue": {
            "<str QUEUENAME>": <str skip reason such as "owner-changed", "not-ready", "release-failed", "claim-failed", "activate-failed", "owner-lookup-failed", "lock-lost">
        }
    }
}
```


## RedisQues HTTP API
RedisQues provides a HTTP API to modify queues, queue items and get information about queue counts and queue item counts.

### Configuration
To enable the HTTP API, the _httpRequestHandlerEnabled_ configuration property has to be set to _TRUE_. When authentication for the HTTP API
is enabled, an _Authorization_ request header (basic auth) has to be provided.

For additional configuration options relating the HTTP API, see the [Configuration](#configuration) section.

### API Endpoints
The following request examples will use a configured prefix of _/queuing_

### List endpoints
To list the available endpoints use
> GET /queuing

The result will be a json object with the available endpoints like the example below

```json
{
  "queuing": [
    "locks/",
    "queues/",
    "monitor/",
    "configuration/"
  ]
}
```

### Get configuration
The configuration information contains the currently active configuration values. To get the configuration use
> GET /queuing/configuration

The result will be a json object with the configuration values like the example below

```json
{
  "address": "redisques",
  "configuration-updated-address": "redisques-configuration-updated",
  "redis-prefix": "redisques:",
  "processor-address": "processor-address",
  "refresh-period": 2,
  "redisHost": "localhost",
  "redisPort": 6379,
  "redisReconnectAttempts": 0,
  "redisReconnectDelaySec": 30,
  "redisPoolRecycleTimeoutMs": 180000,  
  "redisAuth": null,
  "checkInterval": 60,
  "processorTimeout": 240000,
  "processorDelayMax": 0,
  "httpRequestHandlerEnabled": false,
  "httpRequestHandlerPrefix": "/queuing",
  "httpRequestHandlerPort": 7070,
  "httpRequestHandlerUserHeader": "x-rp-usr",
  "queueConfigurations": [{
    "pattern": "queue.*",
    "retryIntervals": [2, 7, 12, 17, 22, 27, 32, 37, 42, 47, 52],
    "enqueueDelayFactorMillis": 0.0,
    "enqueueMaxDelayMillis": 0,
    "maxQueueEntries": 10,
    "priority": 50
  }],
  "enableQueueNameDecoding": true,
  "maxPoolSize": 200,
  "maxPoolWaitingSize": -1,
  "maxPipelineWaitingSize": 2048,
  "queueSpeedIntervalSec": 60,
  "memoryUsageLimitPercent": 100,
  "memoryUsageCheckIntervalSec": 60
}
```

### Set configuration
To set the configuration use
> POST /queuing/configuration

having the payload in the request body. The current implementation supports the following configuration values only:
```
{
  "processorDelayMax": 0, // number value in milliseconds 
  "processorTimeout": 1 // number value in milliseconds 
}
```
The following conditions will cause a _400 Bad Request_ response with a corresponding error message:
* Body is not a valid json object
* Body contains not supported configuration values

### Get monitor information
The monitor information contains the active queues and their queue items count. To get the monitor information use
> GET /queuing/monitor

Available url parameters are:
* _limit_: The maximum amount of queues to list
* _emptyQueues=true_: Also show empty queues

The result will be a json object with the monitor information like the example below

```json
{
  "queues": [
    {
      "name": "queue_1",
      "size": 3
    },
    {
      "name": "queue_2",
      "size": 2
    }
  ]
}
```

### Enqueue
To enqueue a new queue use
> PUT /queuing/enqueue/myNewQueue

having the payload in the request body. When the request body is not a valid json object, a statusCode 400 with the error message _'Bad Request'_ will be returned.

Available url parameters are:
* _locked=true_: Lock the queue before enqueuing to prevent processing

When the _locked=true_ url parameter is set, the configured _httpRequestHandlerUserHeader_ property will be used to define the user which requested the lock. If no header is provided, "Unknown" will be used instead.

### List or count queues
To list the active queues use
> GET /queuing/queues

Available url parameters are:
* _filter=<regex pattern>_: Filter the queues to list or count

The result will be a json object with a list of active queues like the example below

```json
{
  "queues": [
    "queue_1",
    "queue_2",
    "queue_3"
  ]
}
```
**Attention:** The result will also contain empty queues when requested before the internal cleanup has passed. Use the monitor endpoint when non-empty queues should be listed only.

To get the count of active queues only, use
> GET /queuing/queues?count=true

The result will be a json object with the count of active queues like the example below

```json
{
  "count": 3
}
```
**Attention:** The count will also contain empty queues when requested before the internal cleanup has passed. Use the monitor endpoint when non-empty queues should be counted only.

### List or count queue items
To list the queue items of a single queue use
> GET /queuing/queues/myQueue

Add the _limit_ url parameter to define the maximum amount of queue items to retrieve

The result will be a json object with a list of queue items like the example below

```json
{
  "myQueue": [
    "queueItem1",
    "queueItem2",
    "queueItem3",
    "queueItem4"
  ]
}
```

To get the count of queue items only, use
> GET /queuing/queues/myQueue?count=true

The result will be a json object with the count of queue items like the example below

```json
{
  "count": 4
}
```

### Delete all queue items
To delete all queue items of a single queue use
> DELETE /queuing/queues/myQueue

The result will be a statusCode _200 OK_ when the queue could be successfully deleted or a _404 Not Found_ when the queue did not exist. Any error will result in a statusCode _500 Internal Server Error_. 

Available url parameters are:
* _unlock=true_: Unlock the queue after deleting all queue items

### Bulk delete queues
To delete a custom subset of existing queues use
> POST /queuing/queues?bulkDelete=true

The payload must contain an array with the queues to delete.

Example:
```json
{
  "queues": [
    "queue1",
    "queue2"
  ]
}
```

The result will be a json object containing the number of deleted queues like the example below

```json
{
  "deleted": 2
}
```

### Get single queue item
To get a single queue item use
> GET /queuing/queues/myQueue/0

The result will be a json object representing the queue item at the given index (0 in the example above). When no queue item at the given index exists, a statusCode 404 with the error message _'Not Found'_ will be returned.

### Replace single queue item
To replace a single queue item use
> PUT /queuing/queues/myQueue/0

having the payload in the request body. The queue must be locked to perform this operation, otherwise a statusCode 409 with the error message _'Queue must be locked to perform this operation'_ will be returned. When no queue item at the given index exists, a statusCode 404 with the error message _'Not Found'_ will be returned.

### Delete single queue item
To delete a single queue item use
> DELETE /queuing/queues/myQueue/0

The queue must be locked to perform this operation, otherwise a statusCode 409 with the error message _'Queue must be locked to perform this operation'_ will be returned. When no queue item at the given index exists, a statusCode 404 with the error message _'Not Found'_ will be returned.

### Add queue item
To add a queue item (to the end of the queue) use
> POST /queuing/queues/myQueue/

having the payload in the request body. When the request body is not a valid json object, a statusCode 400 with the error message _'Bad Request'_ will be returned.

### Get all locks
To list all existing locks use
> GET /queuing/locks/

Available url parameters are:
* _filter=<regex pattern>_: Filter the locks to return

The result will be a json object with a list of all locks like the example below

```json
{
  "locks": [
    "queue1",
    "queue2"
  ]
}
```

### Add lock
To add a lock use
> PUT /queuing/locks/myQueue

having an empty json object {} in the body. The configured _httpRequestHandlerUserHeader_ property will be used to define the user which requested the lock. If no header is provided, "Unknown" will be used instead.

### Bulk add locks
To add multiple locks use
> POST /queuing/locks

The payload must contain an array with the locks to add.

Example:
```json
{
  "locks": [
    "queue1",
    "queue2"
  ]
}
```

### Get single lock
To get a single lock use
> GET /queuing/locks/queue1

The result will be a json object with the lock information like the example below

```json
{
  "requestedBy": "someuser",
  "timestamp": 1478100330698
}
```

### Delete single lock
To delete a single lock use
> DELETE /queuing/locks/queue1

### Bulk delete locks
To delete a custom subset of existing locks use
> POST /queuing/locks?bulkDelete=true

The payload must contain an array with the locks to delete.

Example:
```json
{
  "locks": [
    "queue1",
    "queue2"
  ]
}
```

The result will be a json object containing the number of deleted locks like the example below

```json
{
  "deleted": 2
}
```

### Delete all locks
To delete all existing locks use
> DELETE /queuing/locks

The result will be a json object containing the number of deleted locks like the example below

```json
{
  "deleted": 22
}
```

### Get statistics information
The statistics information contains the active queues and their queue items count plus the current number of failures and delay times in ms. 
To get the monitor information use
> GET /queuing/statistics

Available url parameters are:
* _limit_: The maximum amount of queues to list
* _emptyQueues=true_: Also show empty queues
* _filter=<regex pattern>_: Filter the queues to list or count

The result will be a json object with the statistics information like the example below.

```json
{
    "queues": [
    {
      "name": "queue_1",
      "size": 3,
      "failures": 0,
      "slowdownTime": 0,
      "backpressureTime": 0
    }
    ]    
}
```

### Get statistics queues item size
The statistics queues size information contains all queue's size from all instances. but queues size here are collected while the queue processing,
so can not use as a realtime time reference.
> GET /queuing/statistics/queuesize

The result will be a json object with the queue name and size.

```json
{
  "queue_1": 10,
  "queue_2": 25
}
```

### Get queue speed
The speed evaluation collects and calculates the cumulated speed of all queues matchting the given filter.
To get the speed information use
> GET /queuing/speed

Available url parameters are:
* _filter=<regex pattern>_: Filter the queues for which the cumulated speed is evaluated

The result will be a json object with the speed of the last measurement period calculated
over all queues matching the given filter regex. Additionally, the used measurement time in seconds
is returned (eg. 60 seconds by default)

```json
{
  "speed": 42,
  "unitSec": 60
}
```

### Semaphore Config
If you are running in a Hazelcast cluster, the semaphore default permit must set to **1**.
https://github.com/vert-x3/vertx-hazelcast/blob/master/src/main/asciidoc/index.adoc#using-an-existing-hazelcast-cluster

```java
SemaphoreConfig semaphoreConfig = new SemaphoreConfig().setInitialPermits(1).setJDKCompatible(false).setName("__vertx.*");
hazelcastConfig.getCPSubsystemConfig().addSemaphoreConfig(semaphoreConfig);
```

## Metric collection
Besides the API, redisques provides some key metrics collected by [micrometer.io](https://micrometer.io/).

The collected metrics include:

| Metric name                          | Description                                                 |
|:-------------------------------------|:------------------------------------------------------------|
| redisques_enqueue_success_total      | Overall count of queue items to be enqueued                 |
| redisques_enqueue_fail_total         | Overall count of failing enqueues                           |
| redisques_dequeue_total              | Overall count of queue items to be dequeued from the queues |
| redisques_active_queues              | Overall count of active queues                              |
| redisques_max_queue_size             | Amount of queue items of the biggest queue                  |
| redisques_queue_state_ready_size     | Amount of queue in state ready                              |
| redisques_queue_state_consuming_size | Amount of queue in state consuming                          |
| redisques_queue_consumers            | Amount of consumer registered                               |
| redisques_queue_consumers            | Amount of consumer registered                               |
| redisques_queue_consumer_life_cycle  | A time line trace for each consumer                         |
| redisques_rebalance_moves_total      | Moves handled by `rebalanceQueues` requests, tagged `result` (`executed` or the skip reason, e.g. `release-failed`) |
| redisques_rebalance_claim_recovery_total | Stale pending rebalance claims recovered by the claiming consumer, tagged `result` (`activated`, `abandoned`, `failed`) |
| redisques_rebalance_queues_released_total | Queues this node gave up to another node through rebalancing (the "removed" side) |
| redisques_rebalance_queues_activated_total | Queues this node started consuming after receiving them through rebalancing (the "added" side) |
| redisques_rebalance_queues_abandoned_total | Rebalance claims this node rolled back to the previous owner |
| redisques_rebalance_claims_pending   | Gauge of rebalance claims this node holds that were not yet activated or rolled back (back to 0 shortly after a rebalance) |

The `released`/`activated`/`abandoned` counters are incremented on the node that performs the step, so group them by the scrape instance label to see which node loses and which gains queues, e.g. `sum by (instance) (increase(redisques_rebalance_queues_released_total[1h]))`. They intentionally carry no node-id or queue tags, to avoid creating new series on every restart or per queue.

The rebalance counters are only incremented on the instance that handles the request (or, for claim recovery, on the claiming instance), so aggregate them across instances.
## Special features
### Queue items batch dispatch
The queue runner supports configurable queue item batching to improve
throughput and reduce dispatch overhead.

Queue items may either be:

- dispatched immediately one-by-one
- grouped together into batches as a array

depending on the batch dispatch configuration.

---

#### Batch Dispatch Flow

1. Queue items are collected from the Redis

2. If `maximumItemInBatchDispatch == 0`:
   - batching is completely disabled
   - every queue item is dispatched individually
   - QueueRunner uses the single-item dispatch path, or normal path

3. If `maximumItemInBatchDispatch > 0`:
   - batching mode is enabled
   - queue items are grouped into an array / collection
   - batch size will never exceed `maximumItemInBatchDispatch`

4. If `minimumItemInBatchDispatch > 0`:
   - QueueRunner may temporarily wait for additional queue items
   - dispatch starts immediately once enough items are available

5. While waiting for additional queue items:
   - if enough items arrive before timeout:
     - dispatch starts immediately
   - otherwise:
     - once `maxBatchItemDispatchWaitTimeout` is reached
     - QueueRunner sends all currently available items, which will never exceed `maximumItemInBatchDispatch`

---

#### Same `method` / `uri` grouping

Batched queue items are expected to be dispatched to the same downstream endpoint.
To guarantee this, the queue runner only groups consecutive queue items together
when they share the **same `method` and `uri`**.

Behavior:

- the first queue item read from the queue defines the `method` / `uri` for the batch
- subsequent queue items are appended to the batch only while their `method` and `uri`
  match the first item
- as soon as a queue item with a different `method` and/or `uri` is encountered,
  the batch is closed (dispatched) without including that item
- the differing item (and everything after it) remains in the queue and will be
  picked up by the next dispatch cycle, potentially starting a new batch
- queue items that cannot be parsed as JSON (i.e. no `method` / `uri` fields) are not
  checked for consistency and are simply included in the batch

This means a single call to the batch dispatch logic may send fewer items than
`maximumItemInBatchDispatch`, even if more items are available in the queue, whenever
a `method` / `uri` change is detected within the inspected range.

---

#### Important Difference Between `0` and `1` for `maximumItemInBatchDispatch`

Although both configurations may result in processing one queue item at a time,
they are **not equivalent**.

```properties
maximumItemInBatchDispatch=0
```

Behavior:

- batching is disabled entirely
- queue runner uses the non-batch execution path
- queue item is dispatched as a single item object
- no batch container / array is created

Conceptually Json:

```json
{
  "field-1": "value1",
  "field-2": "value2"
}
```

Typical use case:

- lowest possible dispatch overhead
- direct single-item processing
- systems with dedicated non-batch APIs / handlers

---

```properties
maximumItemInBatchDispatch=1
```

Behavior:

- batching mode remains enabled
- queue runner still creates a batch container
- batch size is limited to exactly 1 item
- queue item is dispatched inside an array / collection

Conceptually:

```json
[
  {
    "field-1": "value1",
    "field-2": "value2"
  }
]
```

Typical use case:

- unified batch processing pipeline
- APIs that always expect collections
- compatibility with batch-oriented APIs / handlers

---

#### Configuration Examples

##### Example 1 — Disable batching completely

```properties
maximumItemInBatchDispatch=0
```

Behavior:

- batching disabled

---

##### Example 2 — Batch mode with max 1 item

```properties
maximumItemInBatchDispatch=1
```

Behavior:

- batching enabled
- each batch contains exactly 1 item maximum
- queue runner still uses batch processing logic
- item dispatched as an element of arrays / collections

---

##### Example 3 — Immediate batch dispatch

```properties
maximumItemInBatchDispatch=100
minimumItemInBatchDispatch=0
```

Behavior:

- queue runner batches items immediately if there have items
- up to 100 queue items per batch
- no waiting for additional queue items

---

##### Example 4 — Wait for larger batches

```properties
maximumItemInBatchDispatch=100
minimumItemInBatchDispatch=20
maxBatchItemDispatchWaitTimeout=5
```

Behavior:

- queue runner tries to collect at least 20 queue items
- waits up to 5 seconds for additional items
- if 20 items arrive before timeout:
  - dispatch starts immediately
- if timeout happens first:
  - queue runner sends all currently available items
- batch size never exceeds 100 items

---
#### Timeout disabled

If:

```properties
minimumItemInBatchDispatch > 0
maxBatchItemDispatchWaitTimeout = 0
```

then queue items may wait indefinitely until enough items arrive.

This can potentially block dispatch progress during low traffic conditions.

---

### Testing locally
When you include redisques in you project, you probably already have the configuration for publishing the metrics.

To export the metrics locally you have to add this dependency to the `pom.xml`

```
<dependency>
    <groupId>io.micrometer</groupId>
    <artifactId>micrometer-registry-prometheus</artifactId>
    <version>${micrometer.version}</version>
</dependency>
```
Also add the micrometer configuration to `RedisQuesRunner` class like this:

```java
MicrometerMetricsOptions options = new MicrometerMetricsOptions()
        .setPrometheusOptions(new VertxPrometheusOptions()
                .setStartEmbeddedServer(true)
                .setEmbeddedServerOptions(new HttpServerOptions().setPort(9101))
                .setEnabled(true))
        .setEnabled(true);
Vertx vertx = Vertx.vertx(new VertxOptions().setMetricsOptions(options));
```
Using the configuration above, the metrics can be accessed with

> GET http://localhost:9101/metrics


## Dependencies

- Starting from version 2.6.x redisques requires **Java 11**.

- Redisques versions greater than 01.00.17 depend on Vert.x v3.2.0 and therefore require Java 8.
