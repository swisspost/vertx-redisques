# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),


## [4.1.62-SNAPSHOT] - 2026-12-21
### New features
- Added new action:
    - rebalanceQueues: redistributes queue ownership across the active RedisQues verticle instances (see README). Supports `filter`, `dryRun`, `maxMovesPerRun` and `runningStateTimeoutMs`. Runs that move queues are exclusive across the whole cluster (Redis lock `<redisPrefix>rebalance:lock`); a concurrent request is answered with `"errorType": "rebalance in progress"`.
- Added `redisques.rebalance.*` metrics (e.g. released, activated and abandoned queues, and a `redisques.rebalance.claims.pending` gauge).

### Important notes
- Breaking change: the `getQueueRunningStates` reply of each instance changed its shape to `{"consumerId": <str>, "queues": {<queueName>: <state>}}` (previously the queue states were the top level object).
- Breaking change: the event bus address used to collect running states is now `<redisPrefix>-runningState` instead of `<address>-runningState`, so that the request reaches every instance in the cluster. Rolling upgrades from versions before 4.1.62 are therefore not compatible: during mixed-version operation `getQueueRunningStates` and `rebalanceQueues` only see the already upgraded nodes, and queue-size statistics may temporarily fall back to Redis `LLEN`. Upgrade all nodes before triggering `rebalanceQueues`.
- `rebalanceQueues` is never triggered automatically; it only runs when the operation is sent to the event bus.

## [4.1.61-SNAPSHOT] - 2026-12-14
### Bugfixes
- The HTTP monitor no longer reports `size: 0` (or hides the queue without `emptyQueues=true`) for a locked, non-empty
  queue after the consumer detects the lock (#440). When the consumer detects a lock, it now refreshes the queue's item
  count from Redis (`LLEN`) instead of resetting it to 0. If that lookup fails, the last recorded count is kept. A late
  `LLEN` reply is ignored when the queue state was removed or replaced in the meantime.

## [4.1.59-SNAPSHOT] - 2026-12-08
### New features
- Per-queue configurations support an optional `priority` (0-100, default 50). When several configurations match a queue,
  each setting is taken from the matching configuration with the highest priority that defines it; ties are broken by
  config name. Previously the winner was arbitrary. A priority outside 0-100 is rejected: `setPerQueueConfiguration`
  replies with an error (the existing config stays unchanged) and static `queueConfigurations` fail to load.

### Bugfixes
- Per-queue configurations are now keyed by config name instead of pattern internally, so configurations sharing the same
  pattern no longer overwrite each other's settings.
- `QueueConfigurationProvider#removeQueueConfiguration(String)` now also removes the config's settings on the instance
  executing the delete (previously only the other instances cleaned them up, the local one kept them until restart).
- Enqueue with an enqueue patrol limit no longer waits the full running-state collection timeout (2 s) per request.
  `QueueStatisticsCollector#getApproximateQueueSize(String)` now serves the size from a local cache that is refreshed
  in the background every 30 s (started lazily on first use). The size may therefore be up to one refresh interval stale,
  and is reported as 0 until the first refresh has completed (fail-open). A failed refresh keeps the previously cached sizes.

## [4.1.54-SNAPSHOT] - 2026-07-20
### New features
- Added new action:
    - getQueueRunningStates: broadcasts a request to all RedisQues verticle instances and collects their local queue running states (e.g. queue item size counter, last consumed/refreshed timestamps)

### Important notes
- Queue-size synchronization now uses a pull-based request/reply protocol over event bus JSON payloads (custom queue-size codec removed).
- Rolling upgrades between pre-4.1.54 and 4.1.54+ are not wire-compatible for running-state exchange. During mixed-version operation, queue-size statistics may temporarily fall back to Redis `LLEN` until all nodes are upgraded.
- Public API changes in this redesign:
    - `QueueStatisticsCollector#getApproximateQueueSize(String)` now returns `Future<Long>` (was `long`)
    - `QueueStatisticsCollector#getAllApproximateQueueSize()` now returns `Future<Map<String, Long>>` (was `Map<String, Long>`)
    - `QueueStatisticsCollector#getAllApproximateQueueSize(long)` added with max-age filter
    - `AbstractQueueAction#isQueuePatrolLimited(String)` now returns `Future<Boolean>` (was `boolean`)
    - `GetQueuesItemsCountHandler` constructor now requires `QueueStatisticsCollector`, `KeyspaceHelper`, and `reloadSize`
    - Removed API surface: `QueueStatisticsCollector.CODECS_REGISTERED`, `QueueStatisticsCollector.registerCodecs(...)`, `QueueStatisticsCollector.updateApproximateQueueSize(...)`

## [4.1.46-SNAPSHOT] - 2026-07-15
### Bugfixes
- Fixed `QueueConsumerRunner#processMultipleItems` to ensure all queue items grouped
  into a batch share the same `method` and `uri`. Previously, items with different
  `method`/`uri` values could be dispatched together in the same batch. Now the batch
  is closed as soon as an item with a different `method`/`uri` is encountered; that
  item and any following items remain in the queue for the next dispatch cycle.
- Fixed `QueueStatisticsCollector` to register the `QueueSizeInfoMapCodec` event bus
  codec only once. Previously, creating multiple `QueueStatisticsCollector` instances
  could trigger a duplicate codec registration error on the Vert.x event bus.


## [4.1.42-SNAPSHOT] - 2026-06-22
### Minor changes
- added a flag named "batchQueue" into the batch queue dispatch message
- unregister eventbus consumers of QueueStatisticsCollector on stop of the verticle. This prevents stale consumers that are not reachable anymore

### New features
- Add support for per-queue config timeout
  To enable this feature, you need to set it via QueueConfiguration.configExpireTimeout. '0' means timeout disabled
  the config will be removed after the timeout, if no update via setPerQueueConfiguration happened
    - Example:
```json
{
  "pattern":"listener-hook-http.*",
  "retryIntervals":[10],
  "configExpireTimeout": 10
}
```

## [4.1.41-SNAPSHOT] - 2026-05-21
### Major changes
- From this version the Redis API version requirement change to > 7

### Minor changes
- Update [`supercharge/redis-github-action`](https://github.com/supercharge/redis-github-action) from `1.4.0` to `1.8.1`
- Update [`redis`](https://github.com/supercharge/redis-github-action) from `4` to `7`


### New features
- Add support batch queue items dispatch
  To enable this feature, you need set it via QueueConfiguration.withMaximumItemInBatchDispatch. once you have item in batch > 2,
  the payload in message will change from a normal string to a JsonArray which contains mutilple items.
    - Additional parameter:
        - minimumItemInBatchDispatch: Minimum queue items required to do a batch, if not enough items, will wait until reach the condition, '0' means not in use
        - maxBatchItemDispatchWaitTimeout: How many seconds need to wait the queue items reach the condition, '0' means always wait
    - Example:
```json
{
  "queue": "batch-queue",
  "payload": "[\"message-1\", \"message-2\", \"message-3\"]"
}
```

## [4.1.41-SNAPSHOT] - 2026-05-20
### Major changes
- removed "globalQueuePatrol" from RedisquesConfiguration, queue patrol replaced with Per-Queue config

### New features
- Add rule based queue patrol

Can config by QueueConfiguration or use setPerQueueConfiguration action
```json
{
  "operation": "setPerQueueConfiguration",
  "payload": {
    "configName": "queu-limiter-5k",
    "filter": "queue.*",
    "enqueuePatrolLimit": 5000
  }
}
```

- Added new actions:
    - getPerQueueConfiguration
    - deleteQueueConfiguration
    - getQueuesSizeStatistics


- Added new endpoint to get all approximate queue size:
    - GET /queuing/statistics/queuesize