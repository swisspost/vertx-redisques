# vertx-redisques

RedisQues is a Vert.x library for putting work in Redis and delivering it to a processor over the event bus. Each queue is an ordered list of payloads. The processor acknowledges successful work so RedisQues can remove it. A failed delivery can be retried, so make the processor safe to run twice.

![Build Status](https://github.com/swisspost/vertx-redisques/actions/workflows/maven.yml/badge.svg)
[![codecov](https://codecov.io/gh/swisspost/vertx-redisques/branch/master/graph/badge.svg?token=z0zQXWoqzB)](https://codecov.io/gh/swisspost/vertx-redisques)
[![Maven Central](https://img.shields.io/maven-central/v/org.swisspush/redisques.svg)](https://central.sonatype.com/artifact/org.swisspush/redisques)

| I want to… | Start here |
| --- | --- |
| Run one producer and consumer | [Run the demo](#run-the-demo) |
| Hold a message and inspect it before delivery | [Queue a book update](#queue-a-book-update) |
| Call RedisQues from curl or Gateleen | [HTTP routes, bodies and errors](docs/api-http.md) |
| Build a Java client, processor or shutdown sequence | [Event bus operations and delivery](docs/api-event-bus.md) |
| Configure Redis, backoff, queue size, batches or metrics | [Configuration and operations](docs/configuration.md) |
| Test a change or check compatibility | [Build and test](#build-and-test) and [changelog](CHANGELOG.md) |

## Run the demo

Use JDK 11, Maven and a disposable Redis instance. [CI](.github/workflows/maven.yml) uses Redis 7. Confirm `java -version` and `mvn -version` both use JDK 11. Run the commands from this repository's root.

> **Isolate Redis before you start.** The demo acknowledges work on the configured queues. The full test suite calls `FLUSHALL` on Redis, which erases every database on that server. A different key prefix or database number will not protect existing data. See [AbstractTestCase](src/test/java/org/swisspush/redisques/AbstractTestCase.java).

1. Start a clean Redis server. On a disposable development machine with Redis installed, run `redis-server --bind 127.0.0.1 --port 6379` in its own terminal. Check `redis-cli -h 127.0.0.1 -p 6379 ping` for `PONG`. If that port is in use, choose a separate instance and see the port options below.
2. Compile the library and write the runtime classpath. This command does not run tests.

   ```sh
   mvn compile dependency:build-classpath "-DincludeScope=runtime" "-Dmdep.outputFile=target/runtime.txt"
   ```

### QueueDemo

Save the following code as `target/QueueDemo.java` after running Maven. The `target` directory is ignored by Git and cleared by `mvn clean`. Java 11 can run the source file directly.

The demo registers a processor that prints each message and acknowledges it. Once RedisQues starts, the demo sends `Dune` to the `learn-books` queue.

```java
import io.vertx.core.DeploymentOptions;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import org.swisspush.redisques.RedisQues;
import org.swisspush.redisques.util.RedisquesAPI;
import org.swisspush.redisques.util.RedisquesConfiguration;

public class QueueDemo {
    public static void main(String[] args) {
        String password = System.getenv("DEMO_PASSWORD");
        if (password == null || password.isEmpty()) {
            throw new IllegalArgumentException("Set DEMO_PASSWORD first");
        }
        RedisquesConfiguration config = RedisquesConfiguration.with()
            .redisHost("127.0.0.1")
            .redisPort(Integer.getInteger("demo.redisPort", 6379))
            .httpRequestHandlerEnabled(true)
            .httpRequestHandlerPort(Integer.getInteger("demo.httpPort", 7070))
            .httpRequestHandlerAuthenticationEnabled(true)
            .httpRequestHandlerUsername("demo")
            .httpRequestHandlerPassword(password)
            .build();

        Vertx vertx = Vertx.vertx();
        vertx.eventBus().<JsonObject>consumer(config.getProcessorAddress(), job -> {
            System.out.println("Processing " + job.body().encode());
            // In a real processor, reply only after the work succeeds.
            job.reply(new JsonObject().put("status", "ok"));
        });

        JsonObject op = RedisquesAPI.buildEnqueueOperation("learn-books", "Dune");
        vertx.deployVerticle(new RedisQues(), new DeploymentOptions().setConfig(config.asJsonObject()))
            .compose(id -> vertx.eventBus().<JsonObject>request(config.getAddress(), op))
            .onSuccess(reply -> System.out.println("Enqueue reply " + reply.body().encode()))
            .onFailure(error -> {
                error.printStackTrace();
                vertx.close();
            });
    }
}
```

### Start the demo

Choose a temporary password and run the commands for your shell. The demo enables the administrative HTTP API on port 7070 with Basic authentication. Use a private development machine. The listener can accept connections on other interfaces and uses plain HTTP.

**Bash**

```sh
read -rs -p 'Demo password: ' DEMO_PASSWORD
export DEMO_PASSWORD
java -cp "target/classes:$(cat target/runtime.txt)" target/QueueDemo.java
```

**PowerShell on Windows**

```powershell
$env:DEMO_PASSWORD = (Get-Credential -UserName demo -Message 'Choose a temporary demo password').GetNetworkCredential().Password
$cp = 'target/classes;' + (Get-Content -Raw target/runtime.txt).Trim()
java -cp $cp target/QueueDemo.java
```

To choose other ports, insert `-Ddemo.redisPort=6380 -Ddemo.httpPort=7071` immediately after `java`. In PowerShell, quote each `-D` argument. Adjust the HTTP URL below too. These overrides are specific to the demo. The integration tests use their own connection settings.

### What success looks like

Leave the demo running. Look for these two lines, which can appear in either order.

```text
Enqueue reply {"status":"ok","message":"enqueued"}
Processing {"queue":"learn-books","payload":"Dune"}
```

The enqueue reply confirms acceptance. The processor prints the payload and replies `{"status":"ok"}`. In an application, send that reply only after the work succeeds. See [processor messages and retries](docs/api-event-bus.md#process-a-message).

## Queue a book update

In a **second terminal**, use Bash and curl or skip to the [PowerShell example](#the-same-exercise-in-powershell). Enter the same demo password when prompted. The example uses a new queue called `learn-held`. Use an empty demo instance so the first item is at index 0.

```sh
api=http://127.0.0.1:7070/queuing
read -rs -p 'Demo password: ' password
auth="demo:$password"
curl -i -u "$auth" -X PUT -H 'Content-Type: application/json' -H 'X-RP-Usr: reader' \
  -d '{"method":"PUT","uri":"/books/2","headers":[["Content-Type","application/json"]],"payloadObject":{"title":"Emma"}}' \
  "$api/enqueue/learn-held/?locked=true"

curl -sS -u "$auth" "$api/locks/learn-held"
curl -sS -u "$auth" "$api/queues/learn-held?count=true"
curl -sS -u "$auth" "$api/queues/learn-held/0"
curl -sS -u "$auth" "$api/monitor?filter=learn-.*&limit=5"
```

Expect HTTP 200, a lock with `requestedBy` set to `reader`, a count of 1 and the original book under `payloadObject`. The monitor should show `learn-held` with `size` 1 once the count refreshes. The trailing slash after the queue name matters on enqueue.

Release only this lock and check the count again.

```sh
curl -i -u "$auth" -X DELETE "$api/locks/learn-held"
curl -sS -u "$auth" "$api/queues/learn-held?count=true"
```

The processor prints the stored payload, with the book encoded in its `payload` field. It acknowledges the example without calling a book service. After delivery the count drops to 0. Repeat the count request if processing is still underway. When finished, run `unset auth password`. See [how HTTP encodes the body](docs/api-http.md#message-format).

### The same exercise in PowerShell

```powershell
$api = 'http://127.0.0.1:7070/queuing'
$secret = (Get-Credential -UserName demo -Message 'Enter the demo password').GetNetworkCredential().Password
$token = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes("demo:$secret"))
$headers = @{ Authorization = "Basic $token"; 'X-RP-Usr' = 'reader' }
$body = '{"method":"PUT","uri":"/books/2","headers":[["Content-Type","application/json"]],"payloadObject":{"title":"Emma"}}'
Invoke-RestMethod -Method Put -Uri "$api/enqueue/learn-held/?locked=true" -Headers $headers -ContentType 'application/json' -Body $body
Invoke-RestMethod "$api/locks/learn-held" -Headers $headers
Invoke-RestMethod "$api/queues/learn-held?count=true" -Headers $headers
Invoke-RestMethod "$api/queues/learn-held/0" -Headers $headers | ConvertTo-Json -Depth 5
Invoke-RestMethod "$api/monitor?filter=learn-.*&limit=5" -Headers $headers
Invoke-RestMethod -Method Delete -Uri "$api/locks/learn-held" -Headers $headers
Invoke-RestMethod "$api/queues/learn-held?count=true" -Headers $headers
Remove-Variable secret,token,headers
```

Stop the demo with Ctrl+C after the queue drains. Clear the demo password in the first terminal with `unset DEMO_PASSWORD` or `Remove-Item Env:DEMO_PASSWORD`. Stop your disposable Redis when finished.

## Use RedisQues in an application

This checkout builds `org.swisspush:redisques`. Use `mvn install -DskipTests` to install the local snapshot. In your consumer project's POM use the version shown in [pom.xml](pom.xml) for that local build, or choose the version your application pins.

```xml
<dependency>
  <groupId>org.swisspush</groupId>
  <artifactId>redisques</artifactId>
  <version>4.1.61-SNAPSHOT</version>
</dependency>
```

The [QueueDemo example](#queuedemo) shows the complete setup. [RedisQuesRunner](src/main/java/org/swisspush/redisques/RedisQuesRunner.java) also starts an HTTP listener, but supplies no processor and enables no authentication. An embedded [RedisQues](src/main/java/org/swisspush/redisques/RedisQues.java) instance leaves HTTP off by default. For a custom Redis provider, memory monitor, metrics registry or concurrency quotas, start with [RedisQues.builder()](src/main/java/org/swisspush/redisques/RedisQuesBuilder.java).

### How delivery works

1. A producer sends a message to the `redisques` event bus address. A successful enqueue appends the payload to a Redis list. Different queue names can progress independently.
2. One owner normally processes a queue at a time. It refreshes its Redis ownership key. Another instance can take over after an owner dies and the lease expires. A manual [queue lock](docs/api-http.md#locks) pauses delivery separately.
3. A processor at `redisques-processor` receives the head item. Failure or timeout can delay everything behind it. A retry can repeat work that already reached a backend. Use an application-level ID to deduplicate side effects.
4. Redis removes the list when it becomes empty. A queue name can remain visible in the registry until cleanup. Use the item count to confirm that the backlog drained.

## Build and test

The following targeted tests run without a Redis server.

```sh
mvn test "-Dtest=RedisquesAPITest,RedisquesConfigurationTest,EnqueueActionTest,HttpServerRequestUtilTest"
```

To run all tests, stop the demo, ensure Redis at `localhost:6379` is disposable and run `mvn install -Dmaven.javadoc.skip=true -B`. Tests can **erase unrelated data**. Read `target/surefire-reports` for failures. [HTTP tests](src/test/java/org/swisspush/redisques/handler/RedisquesHttpRequestHandlerTest.java), [processor tests](src/test/java/org/swisspush/redisques/RedisQuesProcessorTest.java) and [locked queue monitoring tests](src/test/java/org/swisspush/redisques/handler/LockedQueueMonitorIntegrationTest.java) exercise the integrated behavior.

| Symptom | Check |
| --- | --- |
| Connection refused | Check the selected Redis port and demo startup log. Confirm `GET /queuing` responds using the demo credentials. |
| 401 or 405 | Check Basic credentials first, then the [method, prefix and trailing slash](docs/api-http.md). |
| 400 on enqueue | Send an object with a `headers` array. Plain-text payloads are accepted on the event bus. |
| A queue stays full | Inspect its lock, check the processor address and reply, then examine [retry and batching settings](docs/configuration.md#per-queue-settings). |
| Different counts in two views | Compare the [direct count with owner statistics](docs/api-http.md#monitoring). |

[Release history](CHANGELOG.md) · [Apache License 2.0](LICENSE.txt)
