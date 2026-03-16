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
        logger.LogInformation("LowProducer sent  {Count} messages", count);
    }
}