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