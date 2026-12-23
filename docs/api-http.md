# RedisQues HTTP API

[Run the demo](../README.md#run-the-demo) to try these examples. The library leaves HTTP off by default. To embed the API, enable `httpRequestHandlerEnabled` in your [deployment configuration](configuration.md#http-listener). [RedisquesHttpRequestHandler](../src/main/java/org/swisspush/redisques/handler/RedisquesHttpRequestHandler.java) registers the routes below.

## Connect

The default base URL is `http://127.0.0.1:7070/queuing`. For the demo, enter the password you set when starting Java. These commands use Bash.

```sh
api=http://127.0.0.1:7070/queuing
read -rs -p 'Demo password: ' password
auth="demo:$password"
curl -sS -u "$auth" "$api"
```

Expect `{"queuing":["locks/","queues/","monitor/","configuration/"]}`. This is a short navigation list. The other endpoints are available even though they are absent from that response.

If you are using Gateleen's uploaded playground rules, its `/playground/server/queuing` proxy can replace the base path. Confirm your Gateleen deployment's version, forwarding rules and authentication. The examples here target the standalone demo.

- Paths below are relative to `/queuing` except for the base URL itself. Keep the final slash on `PUT /enqueue/<queue>/` and `POST /queues/<queue>/`.
- Choose names like `learn-books`. With `enableQueueNameDecoding=true` most single-name paths use UTF-8 form decoding, so `+` becomes a space. The whole-queue DELETE uses the raw final path segment. Avoid ambiguous encodings for destructive operations.
- Flags `locked`, `unlock`, `count`, `bulkDelete` and `emptyQueues` accept an empty value or `true`. Use `excludeDequeueStates=true` explicitly.
- `filter` is a Java regular expression matched with [find()](../src/main/java/org/swisspush/redisques/util/HandlerUtil.java). Use anchors for an exact match. Pass regexes with `curl -G --data-urlencode 'filter=^learn-.*$'` to preserve special characters.

## Message format

HTTP enqueue, append and replace take a JSON object. Always include `headers`, even when it is `[]`. Each header is an array of two strings. The following example stores a JSON document for a processor that understands HTTP requests.

```json
{
  "method": "PUT",
  "uri": "/books/2",
  "headers": [["Content-Type", "application/json"]],
  "payloadObject": {"title": "Emma"}
}
```

[HttpServerRequestUtil](../src/main/java/org/swisspush/redisques/util/HttpServerRequestUtil.java) encodes `payloadObject` as UTF-8 JSON. For text, use `payloadString` with a `text/plain` header. An existing `payload` can carry Base64 bytes. Supply one form. The server updates an existing Content-Length header to the decoded byte count.

Queue listings return each stored **payload** unparsed, so a JSON object arrives encoded as text. Reading one index decodes the payload for `application/json` and `text/` media types into `payloadObject` or `payloadString`. An event bus producer can also enqueue arbitrary text payloads. Use the listing for those items because the single-item HTTP view expects the structured format.

## Queues and items

| Method and path | Input | Successful result |
| --- | --- | --- |
| PUT `/enqueue/<queue>/` | Message object. Add `?locked=true` to hold the queue. | 200, empty body. Normal enqueue records activity and notifies a consumer. |
| GET `/queues` | Optional `filter` or `count=true`, or both | `{"queues":["learn-books"]}` or `{"count":1}` for active queue names |
| GET `/queues/<queue>` | Optional `limit=N`. Use `count=true` for the full list length instead. | `{"learn-books":[...]}` with the stored payloads, or `{"count":1}` |
| GET `/monitor/<queue>` | Optional `limit=N` | Same item listing as GET `/queues/<queue>`. Use the queues endpoint to count. |
| GET `/queues/<queue>/<index>` | Zero-based index | Decoded message object. Missing items return 404. |
| POST `/queues/<queue>/` | Message object | Append an item directly to the list. Use regular enqueue for new work that needs consumer notification. |
| PUT `/queues/<queue>/<index>` | Message object, queue locked | Replace the indexed item, 200 with empty body |
| DELETE `/queues/<queue>/<index>` | Queue locked | Remove the indexed item, 200 with empty body |
| DELETE `/queues/<queue>` | Optional `unlock=true` | Delete every item in this queue. 200 on deletion, 404 if no list was deleted. By default any lock remains. |
| POST `/queues` | Requires `?bulkDelete=true` and `{"queues":["learn-a","learn-b"]}` | Delete those lists and return the count of deleted keys, such as `{"deleted":2}`. Locks remain. |

Lists start at index 0. [GetQueueItemsAction](../src/main/java/org/swisspush/redisques/action/GetQueueItemsAction.java) returns up to 50 entries by default. A positive limit changes the maximum. A missing list normally has count 0. For GET by index, the current handler strips two characters when extracting the queue name. For indices above 9 use [getQueueItem](api-event-bus.md#queues-and-items) to avoid a misread queue name.

### Correct an item before processing

Use a fresh queue on the demo. Enqueue and lock in one call, inspect the first item, replace it and confirm the new title **before** releasing the lock.

```sh
curl -i -u "$auth" -H 'X-RP-Usr: reader' -H 'Content-Type: application/json' \
  -X PUT -d '{"method":"PUT","uri":"/books/2","headers":[["Content-Type","application/json"]],"payloadObject":{"title":"Draft"}}' \
  "$api/enqueue/learn-edit/?locked=true"
curl -sS -u "$auth" "$api/queues/learn-edit/0"
curl -i -u "$auth" -H 'Content-Type: application/json' \
  -X PUT -d '{"method":"PUT","uri":"/books/2","headers":[["Content-Type","application/json"]],"payloadObject":{"title":"Emma"}}' \
  "$api/queues/learn-edit/0"
curl -sS -u "$auth" "$api/queues/learn-edit/0"
```

The first GET should contain `Draft` and the last should contain `Emma`. Run `curl -i -u "$auth" -X DELETE "$api/locks/learn-edit"` to release the corrected item. If a processor was already handling an item before you locked its queue, the lock cannot undo that work.

## Locks

The `X-RP-Usr` header supplies `requestedBy` by default. If absent, RedisQues records `Unknown`. Basic authentication is checked separately. A lock prevents consumption while producers can still add items.

| Method and path | Input | Successful result |
| --- | --- | --- |
| GET `/locks` | Optional `filter` | `{"locks":["learn-edit"]}` |
| PUT `/locks/<queue>` | Empty body, optional requester header | Lock one queue, 200 |
| GET `/locks/<queue>` | None | `{"requestedBy":"reader","timestamp":1700000000000}` with epoch milliseconds. A missing lock returns 404. |
| DELETE `/locks/<queue>` | Empty body | Release one queue, 200. Pending items can now run. |
| POST `/locks` | `{"locks":["learn-a","learn-b"]}` | Lock both names. With `?bulkDelete=true` release just those locks and return the deleted count. |
| DELETE `/locks` | No body | **Release all locks** in this keyspace. The response contains `deleted`. This can start unrelated pending work. |

### Pause two test queues

Use the same list for both calls so only your test queues resume.

```sh
curl -i -u "$auth" -H 'Content-Type: application/json' -d '{"locks":["learn-a","learn-b"]}' "$api/locks"
curl -sS -u "$auth" -G --data-urlencode 'filter=^learn-' "$api/locks"
curl -sS -u "$auth" -H 'Content-Type: application/json' -d '{"locks":["learn-a","learn-b"]}' "$api/locks?bulkDelete=true"
```

## Monitoring

| Method and path | Parameters | Response |
| --- | --- | --- |
| GET `/monitor` | `filter`, `limit`, `emptyQueues=true`, `excludeDequeueStates=true` | `queues` array, largest first. Entries include `name` and `size`. Dequeue details can include `lastDequeueAttempt`, `lastDequeueSuccess`, `nextDequeueDueTimestamp` and `statusInfo`. |
| GET `/statistics` | `filter`, `limit`, `emptyQueues=true` | `queues` array with `name`, `size`, `failures`, `backpressureTime`, `slowdownTime` and `speed` |
| GET `/statistics/queuesize` | None | Approximate sizes keyed by queue name, for example `{"learn-held":1}` |
| GET `/speed` | Optional `filter` | Local count for the last measurement interval, for example `{"speed":12,"unitSec":60}`. The fallback response can contain only `speed: 0`. |

Monitor and statistics hide empty queues by default. Use a positive limit for the largest N queues. Empty timestamp strings indicate unavailable data. A lock can leave a nonzero backlog. When detecting a lock, the consumer refreshes its count with Redis `LLEN` and keeps the previous count if the lookup fails.

```sh
curl -sS -u "$auth" "$api/monitor?emptyQueues=true&limit=5"
curl -sS -u "$auth" "$api/statistics?emptyQueues=true&limit=5"
curl -sS -u "$auth" "$api/statistics/queuesize"
curl -sS -u "$auth" "$api/speed?filter=learn-.*"
```

For an individual queue, use `GET /queues/<queue>?count=true` for the Redis list length. The monitor gathers recent owner reports and consults Redis for missing sizes. Gathering replies can take about two seconds. The approximate size map comes from running owners and may omit a queue. See [QueueStatsService](../src/main/java/org/swisspush/redisques/QueueStatsService.java) and [GetQueuesItemsCountHandler](../src/main/java/org/swisspush/redisques/handler/GetQueuesItemsCountHandler.java).

## Service and configuration

| Method and path | Behavior |
| --- | --- |
| GET `/queuing` (full default path) | Read the navigation list at the base URL. |
| GET `/configuration` | Read the effective configuration. It can contain credentials. Restrict access and redact it before sharing. |
| POST `/configuration` | Send a nonempty JSON object containing `processorTimeout` or `processorDelayMax` or both, in milliseconds. Success returns 200. Unsupported keys give 400. |

For example, `{"processorTimeout":30000}` changes the processor reply deadline to 30 seconds. Record the current value before changing it. The [default provider](../src/main/java/org/swisspush/redisques/util/DefaultRedisquesConfigurationProvider.java) applies changes locally and publishes them. Edit [startup configuration](configuration.md) for a persistent change.

## Diagnose a failure

| HTTP result | Check |
| --- | --- |
| 400 | Missing `headers`, bad JSON, malformed queue name, invalid bulk list or unsupported configuration key. Check the body and server logs. |
| 401 | Basic authentication is enabled. Check user and password. |
| 404 | Missing lock or item, or no list to delete. Confirm the queue, index and prefix. |
| 405 | Unmatched route or verb. Check the final slash on enqueue and append. |
| 409 | Lock the queue before replacing or deleting one indexed item. |
| 429 | Monitoring concurrency quota exhausted. Reduce overlapping requests. |
| 500 | Check Redis, event bus availability and the HTTP authentication configuration. |
| 507 | RedisQues rejected an enqueue because of the configured memory limit. |

See the [HTTP integration tests](../src/test/java/org/swisspush/redisques/handler/RedisquesHttpRequestHandlerTest.java), [authentication checks](../src/test/java/org/swisspush/redisques/handler/RedisquesAuthenticationHttpRequestHandlerTest.java) and [disabled decoding tests](../src/test/java/org/swisspush/redisques/handler/DisableQueueNameEncodingTest.java). When finished, run `unset auth password` in the demo shell.
