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
        Console.WriteLine($"Forwarding payload: {payload}");
        var response = await _http.PostAsJsonAsync(
            "http://localhost:7071/api/receiver",
            new { payload },
            cancellationToken);
        Console.WriteLine($"Response Status: {response.StatusCode}");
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