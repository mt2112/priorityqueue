using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Azure.Functions.Worker;
using Microsoft.Extensions.Logging;

namespace PriorityQueue.Functions;

public class MessageReceiver(ILogger<MessageReceiver> logger)
{
    [Function(nameof(MessageReceiver))]
    public async Task<IActionResult> RunAsync(
        [HttpTrigger(AuthorizationLevel.Anonymous, "post", Route = "receiver")] HttpRequest req,
        CancellationToken cancellationToken)
    {
        using var reader = new StreamReader(req.Body);
        var body = await reader.ReadToEndAsync(cancellationToken);

        logger.LogInformation("Receiver got message: {Payload}", body);

        return new OkObjectResult("Accepted");
    }
}