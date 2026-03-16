using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using System.Threading.RateLimiting;

var host = new HostBuilder()
    .ConfigureFunctionsWebApplication()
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
        services.AddHttpClient(); // For sending received messages to an external API
    })
    .Build();



host.Run();