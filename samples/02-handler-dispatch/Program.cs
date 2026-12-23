using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using NetMessageQueue;
using NetMessageQueue.Abstractions;
using NetMessageQueue.Abstractions.Attributes;
using NetMessageQueue.RabbitMQ;
using RabbitMQ.Client;
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Testcontainers.RabbitMq;

namespace MessageQueue.Samples.Sample02
{
    public sealed record RabbitMqConnectionInfo(string Host, int Port, string User, string Password, string VirtualHost);

    public sealed record StockReserved(string Sku, int Quantity);

    public sealed record ReserveStock(string Sku, int Quantity);

    // The Subscription attribute pins the subscription/queue name instead of the
    // service-derived default.
    [Subscription(Name = "stock-audit")]
    public sealed class AuditStockHandler : IEventMessageHandler<StockReserved>
    {
        private readonly List<string> _received;

        public AuditStockHandler(List<string> received) => _received = received;

        public bool Received { get; private set; }

        public Task Handle(StockReserved message, CancellationToken cancellationToken)
        {
            Received = true;
            _received.Add($"Audit: StockReserved({message.Sku}, qty={message.Quantity})");
            return Task.CompletedTask;
        }
    }

    public sealed class NotificationStockHandler : IEventMessageHandler<StockReserved>
    {
        private readonly List<string> _received;

        public NotificationStockHandler(List<string> received) => _received = received;

        public bool Received { get; private set; }

        public Task Handle(StockReserved message, CancellationToken cancellationToken)
        {
            Received = true;
            _received.Add($"Notification: StockReserved({message.Sku}, qty={message.Quantity})");
            return Task.CompletedTask;
        }
    }

    public sealed class ReserveStockHandler : ICommandMessageHandler<ReserveStock>
    {
        private readonly List<string> _received;

        public ReserveStockHandler(List<string> received) => _received = received;

        public bool Received { get; private set; }

        public Task Handle(ReserveStock message, CancellationToken cancellationToken)
        {
            Received = true;
            _received.Add($"Reserved: ReserveStock({message.Sku}, qty={message.Quantity})");
            return Task.CompletedTask;
        }
    }

    public static class Program
    {
        public static async Task<int> Main(string[] args)
        {
            var lines = await RunDemo();
            foreach (var line in lines)
                Console.WriteLine(line);

            return 0;
        }

        // When run standalone, the sample starts its own RabbitMQ container.
        // Tests pass a shared fixture connection instead.
        public static async Task<IReadOnlyList<string>> RunDemo(RabbitMqConnectionInfo? connection = null)
        {
            var lines = new List<string>();

            RabbitMqContainer? container = null;
            try
            {
                if (connection == null)
                {
                    container = new RabbitMqBuilder("rabbitmq:management").Build();
                    await container.StartAsync();
                    connection = FromContainer(container);
                }

                var auditReceived = new List<string>();
                var notificationReceived = new List<string>();
                var reserveReceived = new List<string>();

                var services = new ServiceCollection();
                services.AddLogging(b => b.AddConsole().SetMinimumLevel(Microsoft.Extensions.Logging.LogLevel.Warning));
                services.AddSingleton<IConfiguration>(CreateConfiguration(connection));
                services.SuppressContinuousPolling();
                services.AddMessageQueue();
                services.AddRabbitMq("RabbitMQ");
                services.AddSingleton<IEventMessageHandler>(new AuditStockHandler(auditReceived));
                services.AddSingleton<IEventMessageHandler>(new NotificationStockHandler(notificationReceived));
                services.AddSingleton<ICommandMessageHandler>(new ReserveStockHandler(reserveReceived));
                await using var provider = services.BuildServiceProvider();

                var consumer = provider.GetRequiredService<IMessageConsumer>();
                await consumer.Initialize(default);

                var queue = provider.GetRequiredService<IMessageQueue>();

                // Events fan out: every handler has its own subscription queue, so the
                // event is delivered once per handler — confirm both deliveries.
                lines.Add("Sending event StockReserved(SKU-1, qty=3) to RabbitMQ");
                await queue.SendEvent(new StockReserved("SKU-1", 3));
                await HandleNextConfirmedAsync(consumer);
                await HandleNextConfirmedAsync(consumer);
                lines.AddRange(auditReceived);
                lines.AddRange(notificationReceived);

                // Commands are for a single handler (competing consumers share them across instances).
                lines.Add("Sending command ReserveStock(SKU-1, qty=3) to RabbitMQ");
                await queue.SendCommand(new ReserveStock("SKU-1", 3));
                await HandleNextConfirmedAsync(consumer);
                lines.AddRange(reserveReceived);

                return lines;
            }
            finally
            {
                if (container != null)
                    await container.DisposeAsync();
            }
        }

        private static RabbitMqConnectionInfo FromContainer(RabbitMqContainer container)
        {
            var factory = new ConnectionFactory
            {
                Uri = new Uri(container.GetConnectionString())
            };
            return new RabbitMqConnectionInfo(factory.HostName, factory.Port, factory.UserName, factory.Password, "/");
        }

        private static IConfiguration CreateConfiguration(RabbitMqConnectionInfo connection)
        {
            return new ConfigurationBuilder()
                .AddInMemoryCollection(new Dictionary<string, string?>
                {
                    ["RabbitMQ:Connection:Host"] = connection.Host,
                    ["RabbitMQ:Connection:Port"] = connection.Port.ToString(),
                    ["RabbitMQ:Connection:User"] = connection.User,
                    ["RabbitMQ:Connection:Password"] = connection.Password,
                    ["RabbitMQ:Connection:VirtualHost"] = connection.VirtualHost
                })
                .Build();
        }

        // Confirmed handling: after publishing, drain exactly the expected message and
        // verify it was handled before anything else is sent. No timing-based pumping —
        // the drain completes only on a successful handle (10s internal timeout), so
        // the demo cannot race ahead of the broker.
        private static async Task HandleNextConfirmedAsync(IMessageConsumer consumer)
        {
            if (!await consumer.TryHandleNext())
                throw new TimeoutException("The expected message was not handled within 10 seconds.");
        }
    }
}
