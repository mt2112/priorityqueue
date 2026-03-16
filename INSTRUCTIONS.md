# Priority Queue with Azure Service Bus and Azure Functions

A tutorial for senior developers new to Azure Service Bus. You will build a local-only .NET 8 application that demonstrates priority queue processing, rate limiting, and the producer/consumer pattern using Azure Functions v4 (isolated worker model).

---

## What You Will Build

```
[TimerFn: HighProducer]  ──→  Queue: "high" ─┐
[TimerFn: LowProducer ]  ──→  Queue: "low"  ─┤
                                               ↓
                              [PriorityConsumer] ← SlidingWindowRateLimiter (5 msg/sec)
                                               │
                                               ↓
                              [HttpFn: /api/receiver] → logs payload
```

Two timer functions push messages into two Service Bus queues. A manual-polling consumer reads from both queues using a **weighted round-robin** algorithm (high priority gets 2× more reads than low), then forwards each message to an HTTP endpoint — all throttled to 5 messages per second.

---

## Part 1: Prerequisites

Install the following tools:

| Tool | Purpose | Install |
|------|---------|---------|
| .NET 8 SDK | Runtime and build | https://dotnet.microsoft.com/download |
| Azure Functions Core Tools v4 | `func` CLI for local execution | `npm install -g azure-functions-core-tools@4 --unsafe-perm true` |
| Docker Desktop | Runs Service Bus Emulator + Azurite | https://www.docker.com/products/docker-desktop |

Verify your environment:

```sh
dotnet --version         # 8.x.x
func --version           # 4.x.x
docker --version         # 24.x or higher
```

---

## Part 2: Local Infrastructure with Docker Compose

The **Azure Service Bus Emulator** runs a local, fully compatible Service Bus namespace inside Docker. **Azurite** provides the Azure Storage emulator used by Functions runtime for internal state (leases, timers).

### 2.1 Directory Structure

Create the following layout before writing any code:

```
priorityqueue/
├── docker-compose.yml
├── servicebus-config.json
└── PriorityQueue/          ← Functions project (created in Part 3)
```

### 2.2 Service Bus Queue Configuration File

The emulator reads a JSON file that declares namespaces and queues at startup. Create `servicebus-config.json` in the project root:

```json
{
  "UserConfig": {
    "Namespaces": [
      {
        "Name": "priorityns",
        "Queues": [
          {
            "Name": "high",
            "Properties": {
              "MaxDeliveryCount": 3
            }
          },
          {
            "Name": "low",
            "Properties": {
              "MaxDeliveryCount": 3
            }
          }
        ]
      }
    ]
  }
}
```

**Key points:**
- `MaxDeliveryCount` controls how many times the emulator retries a message before moving it to the dead-letter queue.
- You do not need to create queues in code — the emulator creates them at startup from this file.

### 2.3 docker-compose.yml

```yaml
version: "3.8"

services:
  azurite:
    image: mcr.microsoft.com/azure-storage/azurite:latest
    ports:
      - "10000:10000"   # Blob
      - "10001:10001"   # Queue
      - "10002:10002"   # Table
    command: "azurite --loose --blobHost 0.0.0.0 --queueHost 0.0.0.0 --tableHost 0.0.0.0"

  servicebus-emulator:
    image: mcr.microsoft.com/azure-messaging/servicebus-emulator:latest
    ports:
      - "5672:5672"     # AMQP
    environment:
      ACCEPT_EULA: "Y"
      MSSQL_SA_PASSWORD: "Passw0rdPriorityQueue!"
    volumes:
      - ./servicebus-config.json:/ServiceBus_Emulator/ConfigFiles/Config.json
    depends_on:
      - azurite
```

**Key points:**
- The Service Bus Emulator uses an embedded SQL Server process and requires accepting the EULA via the environment variable.
- Port `5672` is the AMQP protocol port used by the .NET SDK.
- `MSSQL_SA_PASSWORD` must meet SQL Server password complexity requirements.
- The volume mounts your queue config into the container.

Start the infrastructure:

```sh
docker compose up -d
```

Check both containers are healthy:

```sh
docker compose ps
```

To stop:

```sh
docker compose down
```

---

## Part 3: Create the Azure Functions Project

Azure Functions v4 with the **isolated worker model** runs your code in a separate .NET process, decoupled from the Functions host. This is the recommended model for .NET 8 — it gives you full control over the application startup, dependency injection, and middleware.

### 3.1 Scaffold the Project

```sh
mkdir PriorityQueue && cd PriorityQueue
func init . --worker-runtime dotnet-isolated --target-framework net8.0
```

This creates:
- `PriorityQueue.csproj` — MSBuild project targeting `net8.0`
- `local.settings.json` — local configuration (not deployed to Azure)
- `host.json` — Functions host configuration
- `Program.cs` — application entry point with DI host builder

### 3.2 Add NuGet Packages

```sh
dotnet add package Microsoft.Azure.Functions.Worker.Extensions.ServiceBus
dotnet add package Microsoft.Azure.Functions.Worker.Extensions.Timer
dotnet add package Microsoft.Azure.Functions.Worker.Extensions.Http
dotnet add package Azure.Messaging.ServiceBus
dotnet add package System.Threading.RateLimiting
```

**Package purposes:**
- `Extensions.ServiceBus` — `[ServiceBusTrigger]` binding and `ServiceBusSender` output binding
- `Extensions.Timer` — `[TimerTrigger]` binding for scheduled functions
- `Extensions.Http` — `[HttpTrigger]` binding
- `Azure.Messaging.ServiceBus` — SDK for manually creating `ServiceBusClient`, `ServiceBusSender`, `ServiceBusReceiver`
- `System.Threading.RateLimiting` — `SlidingWindowRateLimiter` for throttling

---

## Part 4: Configuration Files

### 4.1 local.settings.json

This file is read only during local development and is excluded from source control by default. Replace the generated file content:

```json
{
  "IsEncrypted": false,
  "Values": {
    "AzureWebJobsStorage": "UseDevelopmentStorage=true",
    "FUNCTIONS_WORKER_RUNTIME": "dotnet-isolated",
    "ServiceBusConnection": "Endpoint=sb://localhost;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"
  }
}
```

**Key points:**
- `AzureWebJobsStorage: "UseDevelopmentStorage=true"` tells the Functions runtime to use Azurite for its internal storage (timer state, locks).
- `ServiceBusConnection` is the connection string for the emulator. The `UseDevelopmentEmulator=true` parameter tells the SDK to disable TLS and connect to localhost.
- The key name `ServiceBusConnection` is referenced by name in `[ServiceBusTrigger]` and `[ServiceBusSender]` binding attributes.

### 4.2 host.json

```json
{
  "version": "2.0",
  "logging": {
    "applicationInsights": {
      "samplingSettings": {
        "isEnabled": false
      }
    }
  },
  "extensions": {
    "serviceBus": {
      "prefetchCount": 0,
      "messageHandlerOptions": {
        "maxConcurrentCalls": 1,
        "autoCompleteMessages": true
      }
    }
  }
}
```

**Key points:**
- `prefetchCount: 0` disables pre-fetching so the consumer fetches one message at a time, giving the priority algorithm full control.
- `maxConcurrentCalls: 1` ensures the triggered functions process one message at a time per instance — important for correct rate limiting behaviour.
- `autoCompleteMessages: true` automatically calls `CompleteMessageAsync` when the function returns without error.

---

## Part 5: Program.cs — Dependency Injection Host

The isolated worker model uses the .NET generic host. This is where you register services shared across all functions.

Replace the generated `Program.cs`:

```csharp
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using System.Threading.RateLimiting;

var host = new HostBuilder()
    .ConfigureFunctionsWorkerDefaults()
    .ConfigureServices((context, services) =>
    {
        // Register ServiceBusClient as a singleton so all functions share one connection.
        // The connection string key matches local.settings.json "ServiceBusConnection".
        var connectionString = context.Configuration["ServiceBusConnection"]
            ?? throw new InvalidOperationException("ServiceBusConnection is not configured.");

        services.AddSingleton(new ServiceBusClient(connectionString));

        // Register the rate limiter as a singleton so all consumer instances share
        // the same 5 messages/second budget, regardless of concurrency.
        services.AddSingleton<RateLimiter>(_ =>
            new SlidingWindowRateLimiter(new SlidingWindowRateLimiterOptions
            {
                PermitLimit        = 5,                  // max 5 permits per window
                Window             = TimeSpan.FromSeconds(1),
                SegmentsPerWindow  = 2,                  // 2 segments = 500 ms resolution
                QueueProcessingOrder = QueueProcessingOrder.OldestFirst,
                QueueLimit         = 50,                 // buffer up to 50 waiting requests
                AutoReplenishment  = true                // replenish on a background timer
            }));
    })
    .Build();

host.Run();
```

**Key points:**
- `ConfigureFunctionsWorkerDefaults()` wires up the Functions middleware pipeline (serialization, binding, etc.).
- `ServiceBusClient` is expensive to create (it manages AMQP connections). Register it as a **singleton** and inject it into functions.
- `SlidingWindowRateLimiter` with `PermitLimit = 5` and `Window = 1 second` enforces a throughput cap of 5 messages/second. `SegmentsPerWindow = 2` divides the window into 500 ms buckets, smoothing bursts.
- `QueueLimit = 50` allows up to 50 requests to queue for a lease rather than failing immediately when the limiter is saturated.

---

## Part 6: Timer Functions — Message Producers

These functions simulate upstream systems emitting high- and low-priority work items at random volumes.

### 6.1 HighPriorityProducer.cs

Create `Functions/HighPriorityProducer.cs`:

```csharp
using Azure.Messaging.ServiceBus;
using Microsoft.Azure.Functions.Worker;
using Microsoft.Extensions.Logging;

namespace PriorityQueue.Functions;

public class HighPriorityProducer(ServiceBusClient client, ILogger<HighPriorityProducer> logger)
{
    private static readonly Random _rng = Random.Shared;

    // CRON: "*/5 * * * * *" = every 5 seconds (6-part expression including seconds)
    [Function(nameof(HighPriorityProducer))]
    public async Task RunAsync([TimerTrigger("*/5 * * * * *")] TimerInfo timer,
        CancellationToken cancellationToken)
    {
        await using var sender = client.CreateSender("high");

        int count = _rng.Next(1, 6); // 1 – 5 messages
        var batch = await sender.CreateMessageBatchAsync(cancellationToken);

        for (int i = 0; i < count; i++)
        {
            var payload = $"HIGH-{DateTimeOffset.UtcNow:HH:mm:ss.fff}-{i}";
            var message = new ServiceBusMessage(payload) { ContentType = "text/plain" };

            if (!batch.TryAddMessage(message))
            {
                // Batch is full — send what we have and start a new one
                await sender.SendMessagesAsync(batch, cancellationToken);
                batch = await sender.CreateMessageBatchAsync(cancellationToken);
                batch.TryAddMessage(message);
            }
        }

        await sender.SendMessagesAsync(batch, cancellationToken);
        logger.LogInformation("HighProducer sent {Count} messages", count);
    }
}
```

**Key points:**
- `[TimerTrigger("*/5 * * * * *")]` uses a **6-part CRON** expression (seconds, minutes, hours, day, month, weekday). The standard 5-part UNIX cron does not support seconds — Azure Functions adds the seconds component on the left.
- `ServiceBusSender` is created and disposed per invocation (`await using`). Senders are lightweight wrappers; the expensive AMQP connection is held by `ServiceBusClient`.
- `CreateMessageBatchAsync` / `TryAddMessage` is the safe way to send multiple messages: it respects the 256 KB message batch limit.
- `Random.Shared` is the thread-safe static instance available in .NET 6+.

### 6.2 LowPriorityProducer.cs

Create `Functions/LowPriorityProducer.cs`:

```csharp
using Azure.Messaging.ServiceBus;
using Microsoft.Azure.Functions.Worker;
using Microsoft.Extensions.Logging;

namespace PriorityQueue.Functions;

public class LowPriorityProducer(ServiceBusClient client, ILogger<LowPriorityProducer> logger)
{
    private static readonly Random _rng = Random.Shared;

    [Function(nameof(LowPriorityProducer))]
    public async Task RunAsync([TimerTrigger("*/5 * * * * *")] TimerInfo timer,
        CancellationToken cancellationToken)
    {
        await using var sender = client.CreateSender("low");

        int count = _rng.Next(1, 6);
        var batch = await sender.CreateMessageBatchAsync(cancellationToken);

        for (int i = 0; i < count; i++)
        {
            var payload = $"LOW-{DateTimeOffset.UtcNow:HH:mm:ss.fff}-{i}";
            var message = new ServiceBusMessage(payload) { ContentType = "text/plain" };

            if (!batch.TryAddMessage(message))
            {
                await sender.SendMessagesAsync(batch, cancellationToken);
                batch = await sender.CreateMessageBatchAsync(cancellationToken);
                batch.TryAddMessage(message);
            }
        }

        await sender.SendMessagesAsync(batch, cancellationToken);
        logger.LogInformation("LowProducer sent {Count} messages", count);
    }
}
```

Both producer functions are intentionally identical except for the queue name and log prefix. In a real system they would be emitted by different bounded contexts.

---

## Part 7: HTTP Receiver Function

This function acts as the "remote API" that the consumer forwards messages to. It logs every received payload so you can trace the full message flow.

Create `Functions/MessageReceiver.cs`:

```csharp
using Microsoft.Azure.Functions.Worker;
using Microsoft.Azure.Functions.Worker.Http;
using Microsoft.Extensions.Logging;
using System.Net;

namespace PriorityQueue.Functions;

public class MessageReceiver(ILogger<MessageReceiver> logger)
{
    [Function(nameof(MessageReceiver))]
    public async Task<HttpResponseData> RunAsync(
        [HttpTrigger(AuthorizationLevel.Anonymous, "post", Route = "receiver")] HttpRequestData req,
        CancellationToken cancellationToken)
    {
        var body = await req.ReadAsStringAsync() ?? string.Empty;

        logger.LogInformation("Receiver got message: {Payload}", body);

        var response = req.CreateResponse(HttpStatusCode.OK);
        response.Headers.Add("Content-Type", "text/plain");
        await response.WriteStringAsync("Accepted", cancellationToken);
        return response;
    }
}
```

**Key points:**
- `AuthorizationLevel.Anonymous` means no API key is required — acceptable for local development.
- `Route = "receiver"` sets the URL path to `http://localhost:7071/api/receiver`.
- The isolated worker `HttpResponseData` type replaces the in-process `IActionResult`. You build the response from the request object rather than returning it directly.

---

## Part 8: Priority Consumer — The Core Component

This is the most important function. Azure Service Bus does not have a native priority queue; you implement priority by reading from two separate queues and applying a **weighted round-robin** algorithm.

### 8.1 Why Manual Polling Instead of `[ServiceBusTrigger]`?

`[ServiceBusTrigger]` fires once per message from one specific queue. You cannot bind a single trigger to two queues, and you cannot control which queue is read next. To implement weighted round-robin — process 2 messages from "high" for every 1 from "low" — you need to control the receive loop yourself using `ServiceBusReceiver`.

The approach: use a short-interval **timer** (every 200 ms) as the scheduling heartbeat, then inside the function manually receive from both queues according to the priority algorithm.

### 8.2 The Algorithm

```
On each tick:
  Acquire a rate limiter lease (blocks if budget is exhausted)
  Determine which queue to read from this tick:
    slot = tick_count % (HIGH_WEIGHT + LOW_WEIGHT)
    if slot < HIGH_WEIGHT  → receive from "high"
    else                   → receive from "low"
  If chosen queue is empty, try the other queue (fallback)
  If both queues are empty, skip
  Forward message to HTTP receiver
  Complete (acknowledge) the message
```

With `HIGH_WEIGHT = 2` and `LOW_WEIGHT = 1`, the queue selection cycles: high → high → low → high → high → low...

### 8.3 PriorityConsumer.cs

Create `Functions/PriorityConsumer.cs`:

```csharp
using Azure.Messaging.ServiceBus;
using Microsoft.Azure.Functions.Worker;
using Microsoft.Extensions.Logging;
using System.Net.Http.Json;
using System.Threading.RateLimiting;

namespace PriorityQueue.Functions;

public class PriorityConsumer
{
    private const int HighWeight = 2;
    private const int LowWeight  = 1;
    private const int TotalWeight = HighWeight + LowWeight;

    // A static counter survives across invocations within the same process lifetime.
    // Use Interlocked to make increments thread-safe when maxConcurrentCalls > 1.
    private static long _tickCount = 0;

    private readonly ServiceBusClient  _client;
    private readonly RateLimiter       _rateLimiter;
    private readonly HttpClient        _http;
    private readonly ILogger<PriorityConsumer> _logger;

    // IHttpClientFactory is registered by ConfigureFunctionsWorkerDefaults()
    public PriorityConsumer(
        ServiceBusClient client,
        RateLimiter rateLimiter,
        IHttpClientFactory httpClientFactory,
        ILogger<PriorityConsumer> logger)
    {
        _client      = client;
        _rateLimiter = rateLimiter;
        _http        = httpClientFactory.CreateClient();
        _logger      = logger;
    }

    // Runs every 200 ms. Adjust interval to tune latency vs. CPU overhead.
    [Function(nameof(PriorityConsumer))]
    public async Task RunAsync(
        [TimerTrigger("*/1 * * * * *")] TimerInfo timer,   // every 1 second — see note
        CancellationToken cancellationToken)
    {
        // Receive a small batch per tick (up to 5, matching the rate limit budget)
        await using var highReceiver = _client.CreateReceiver("high");
        await using var lowReceiver  = _client.CreateReceiver("low");

        for (int i = 0; i < 5; i++)
        {
            // Acquire a permit from the rate limiter.
            // AcquireAsync blocks until a permit is available or the token is cancelled.
            using var lease = await _rateLimiter.AcquireAsync(permitCount: 1, cancellationToken);
            if (!lease.IsAcquired)
            {
                _logger.LogWarning("Rate limiter rejected permit (queue full)");
                break;
            }

            long tick  = Interlocked.Increment(ref _tickCount);
            int  slot  = (int)(tick % TotalWeight);

            ServiceBusReceivedMessage? message =
                slot < HighWeight
                    ? await ReceiveWithFallbackAsync(highReceiver, lowReceiver, cancellationToken)
                    : await ReceiveWithFallbackAsync(lowReceiver,  highReceiver, cancellationToken);

            if (message is null)
            {
                // Both queues are empty — release unused tick and stop the inner loop
                break;
            }

            string queue    = message.To ?? (slot < HighWeight ? "high" : "low");
            string payload  = message.Body.ToString();

            _logger.LogInformation(
                "[{Queue}] Forwarding: {Payload} (tick {Tick})", queue, payload, tick);

            await ForwardToReceiverAsync(payload, cancellationToken);

            // Acknowledge the message. This removes it from the queue permanently.
            // With autoCompleteMessages=false in the receiver options,
            // you must call CompleteMessageAsync explicitly.
            ServiceBusReceiver receiver = slot < HighWeight ? highReceiver : lowReceiver;
            await CompleteMessageAsync(receiver, message, cancellationToken);
        }
    }

    // Try the preferred queue first; if empty, fall back to the other queue.
    private static async Task<ServiceBusReceivedMessage?> ReceiveWithFallbackAsync(
        ServiceBusReceiver preferred,
        ServiceBusReceiver fallback,
        CancellationToken cancellationToken)
    {
        var message = await preferred.ReceiveMessageAsync(
            maxWaitTime: TimeSpan.FromMilliseconds(100),
            cancellationToken: cancellationToken);

        return message
            ?? await fallback.ReceiveMessageAsync(
                maxWaitTime: TimeSpan.FromMilliseconds(100),
                cancellationToken: cancellationToken);
    }

    private async Task ForwardToReceiverAsync(string payload, CancellationToken cancellationToken)
    {
        var response = await _http.PostAsJsonAsync(
            "http://localhost:7071/api/receiver",
            new { payload },
            cancellationToken);

        response.EnsureSuccessStatusCode();
    }

    private static async Task CompleteMessageAsync(
        ServiceBusReceiver receiver,
        ServiceBusReceivedMessage message,
        CancellationToken cancellationToken)
    {
        try
        {
            await receiver.CompleteMessageAsync(message, cancellationToken);
        }
        catch (ServiceBusException ex) when (ex.Reason == ServiceBusFailureReason.MessageLockLost)
        {
            // Lock expired before completion — message will be redelivered.
            // Log but do not rethrow; this is recoverable.
        }
    }
}
```

**Key points:**

**Weighted round-robin:** `_tickCount % TotalWeight` maps each tick to a slot in a repeating `[0, 1, 2]` cycle. Slots 0 and 1 read from "high"; slot 2 reads from "low". The fallback ensures we never skip a tick if the preferred queue is empty.

**`Interlocked.Increment`:** Although `maxConcurrentCalls: 1` is set in host.json, using `Interlocked` costs nothing and is correct-by-construction if someone changes the concurrency setting.

**`ReceiveMessageAsync` with `maxWaitTime`:** Passing a short timeout (100 ms) avoids blocking the function indefinitely when a queue is empty. Without it, the call would wait up to the default lock timeout (60 s).

**`CompleteMessageAsync`:** In the default `PeekLock` receive mode, a message is locked to your receiver but not removed from the queue until you explicitly complete (acknowledge) it. If the lock expires, the message becomes visible again and is redelivered — enabling at-least-once processing. The `MessageLockLost` catch handles the edge case where processing took longer than the lock duration.

**Rate limiter `AcquireAsync`:** Blocks until the sliding window has budget. This means the inner `for` loop self-throttles to 5 message forwards per second without any `Task.Delay` or manual bookkeeping.

### 8.4 Register HttpClient in Program.cs

Add `AddHttpClient()` to the service registration in `Program.cs`:

```csharp
services.AddHttpClient();
```

`IHttpClientFactory` manages `HttpClient` lifetimes and connection pooling. Always inject via the factory rather than `new HttpClient()` to avoid socket exhaustion.

---

## Part 9: Register PriorityConsumer in Program.cs

Because `PriorityConsumer` uses constructor injection, update `Program.cs` to include `AddHttpClient`:

```csharp
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using System.Threading.RateLimiting;

var host = new HostBuilder()
    .ConfigureFunctionsWorkerDefaults()
    .ConfigureServices((context, services) =>
    {
        var connectionString = context.Configuration["ServiceBusConnection"]
            ?? throw new InvalidOperationException("ServiceBusConnection is not configured.");

        services.AddSingleton(new ServiceBusClient(connectionString));

        services.AddSingleton<RateLimiter>(_ =>
            new SlidingWindowRateLimiter(new SlidingWindowRateLimiterOptions
            {
                PermitLimit          = 5,
                Window               = TimeSpan.FromSeconds(1),
                SegmentsPerWindow    = 2,
                QueueProcessingOrder = QueueProcessingOrder.OldestFirst,
                QueueLimit           = 50,
                AutoReplenishment    = true
            }));

        services.AddHttpClient();   // ← add this line
    })
    .Build();

host.Run();
```

---

## Part 10: Final Project Structure

At this point your project should look like this:

```
priorityqueue/
├── docker-compose.yml
├── servicebus-config.json
└── PriorityQueue/
    ├── PriorityQueue.csproj
    ├── Program.cs
    ├── local.settings.json
    ├── host.json
    └── Functions/
        ├── HighPriorityProducer.cs
        ├── LowPriorityProducer.cs
        ├── MessageReceiver.cs
        └── PriorityConsumer.cs
```

---

## Part 11: Running and Validating

### 11.1 Start Infrastructure

```sh
# From the repo root
docker compose up -d
```

Confirm both containers are running:

```sh
docker compose ps
```

Wait ~10 seconds for the Service Bus Emulator to finish initialising. You can watch its log:

```sh
docker compose logs -f servicebus-emulator
```

Look for a line similar to:
```
ServiceBusEmulator started successfully
```

### 11.2 Build and Start Functions

```sh
cd PriorityQueue
dotnet build
func start
```

The output will list all discovered functions:

```
Functions:
  HighPriorityProducer: timerTrigger
  LowPriorityProducer:  timerTrigger
  MessageReceiver:      [POST] http://localhost:7071/api/receiver
  PriorityConsumer:     timerTrigger
```

### 11.3 Expected Log Output

After a few seconds you should see interleaved output from all four functions. Look for these patterns:

**Producers (every 5 seconds):**
```
[HighPriorityProducer] HighProducer sent 3 messages
[LowPriorityProducer]  LowProducer sent 2 messages
```

**Consumer (every 1 second, at most 5 messages per tick):**
```
[PriorityConsumer] [high] Forwarding: HIGH-14:22:03.441-0 (tick 1)
[PriorityConsumer] [high] Forwarding: HIGH-14:22:03.441-1 (tick 2)
[PriorityConsumer] [low]  Forwarding: LOW-14:22:03.610-0  (tick 3)
```

**HTTP Receiver:**
```
[MessageReceiver] Receiver got message: {"payload":"HIGH-14:22:03.441-0"}
```

### 11.4 Validate Rate Limiting

Count the "Forwarding" log lines over a 10-second window. You should see at most 50 lines — confirming the 5 msg/sec cap. A quick shell check:

```sh
# Pipe func start output to a file, then count
func start 2>&1 | tee func.log

# In a second terminal, after 10 seconds:
grep "Forwarding" func.log | wc -l    # Should be ≤ 50
```

### 11.5 Validate Priority Weighting

Check that "high" queue messages appear roughly twice as often as "low":

```sh
grep "Forwarding" func.log | grep -c "\[high\]"   # should be ~2×
grep "Forwarding" func.log | grep -c "\[low\]"
```

---

## Part 12: Key Design Decisions and Trade-offs

### Why Two Queues Instead of Message Properties?

Azure Service Bus has no native priority queue. The two-queue pattern is the recommended approach: high-priority messages are routed to a dedicated queue and processed preferentially. An alternative — using a single queue with a `Priority` message property — would require reading all messages and filtering, losing the ordering guarantees.

### Why a Timer Consumer Instead of `[ServiceBusTrigger]`?

`[ServiceBusTrigger]` is excellent for simple, single-queue consumers. It:
- Is easy to configure
- Auto-scales with the Functions host
- Handles locking and completion transparently

However, it does not support reading from multiple queues in a single function or applying custom scheduling logic between queues. The timer-based manual poll gives you full algorithmic control. The trade-off is that you own the retry and error-handling logic.

### SlidingWindowRateLimiter vs Fixed Window

A fixed window (`FixedWindowRateLimiter`) allows up to N requests in each discrete period, which can result in burst spikes at window boundaries (e.g., 5 messages at 0:59.999 + 5 messages at 1:00.001 = 10 in 2 ms). The sliding window smooths this by tracking permit usage across overlapping windows, providing a more consistent throughput ceiling.

### Singleton Rate Limiter

The rate limiter is registered as a singleton so all invocations of `PriorityConsumer` share the same token budget. If it were scoped or transient, each invocation would get its own limiter and the 5 msg/sec limit would not be enforced across concurrent calls.

---

## Appendix: Troubleshooting

| Symptom | Cause | Fix |
|---------|-------|-----|
| `Connection refused` on `sb://localhost` | Emulator not running or still starting | `docker compose ps`, wait 10 s, check logs |
| `401 Unauthorized` from Service Bus | Wrong connection string | Verify `ServiceBusConnection` in `local.settings.json` |
| Timer functions not firing | Functions Core Tools version < 4 | `func --version`, reinstall if needed |
| `Azurite` errors in func log | Azurite container not running | `docker compose up -d` |
| `MessageLockLostException` | Processing takes longer than lock timeout (60 s default) | Increase lock duration in `servicebus-config.json` or reduce processing time |
| HTTP 404 from `PostAsJsonAsync` | `MessageReceiver` not started | Check func output lists `MessageReceiver` |
