using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using NetMessageQueue;
using NetMessageQueue.Abstractions;
using NetMessageQueue.RabbitMQ;
using RabbitMQ.Client;
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Testcontainers.RabbitMq;

namespace MessageQueue.Samples.Sample01
{
    public sealed record RabbitMqConnectionInfo(string Host, int Port, string User, string Password, string VirtualHost);

    public sealed record OrderCreated(string OrderId);

    public sealed record PlaceOrder(string OrderId, int Quantity);

    public sealed class OrderCreatedHandler : IEventMessageHandler<OrderCreated>
    {
        private readonly Action<string> _log;

        public OrderCreatedHandler(Action<string> log) => _log = log;

        public bool Received { get; private set; }

        public Task Handle(OrderCreated message, CancellationToken cancellationToken)
        {
            Received = true;
            _log($"Handler received event: OrderCreated({message.OrderId})");
            return Task.CompletedTask;
        }
    }

    public sealed class PlaceOrderHandler : ICommandMessageHandler<PlaceOrder>
    {
        private readonly Action<string> _log;

        public PlaceOrderHandler(Action<string> log) => _log = log;

        public bool Received { get; private set; }

        public Task Handle(PlaceOrder message, CancellationToken cancellationToken)
        {
            Received = true;
            _log($"Handler received command: PlaceOrder({message.OrderId}, qty={message.Quantity})");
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
            void Log(string line) => lines.Add(line);

            RabbitMqContainer? container = null;
            try
            {
                if (connection == null)
                {
                    container = new RabbitMqBuilder("rabbitmq:management").Build();
                    await container.StartAsync();
                    connection = FromContainer(container);
                }

                var services = new ServiceCollection();
                services.AddLogging(b => b.AddConsole().SetMinimumLevel(Microsoft.Extensions.Logging.LogLevel.Warning));
                services.AddSingleton<IConfiguration>(CreateConfiguration(connection));
                services.SuppressContinuousPolling();
                services.AddMessageQueue();
                services.AddRabbitMq("RabbitMQ");
                services.AddSingleton<Action<string>>(Log);
                services.AddEventMessageHandler<OrderCreatedHandler>();
                services.AddCommandMessageHandler<PlaceOrderHandler>();
                await using var provider = services.BuildServiceProvider();

                var consumer = provider.GetRequiredService<IMessageConsumer>();
                await consumer.Initialize(default);

                var queue = provider.GetRequiredService<IMessageQueue>();

                Log("Sending event OrderCreated(123) to RabbitMQ");
                await queue.SendEvent(new OrderCreated("123"));
                await HandleNextConfirmedAsync(consumer);

                Log("Sending command PlaceOrder(123, qty=2) to RabbitMQ");
                await queue.SendCommand(new PlaceOrder("123", 2));
                await HandleNextConfirmedAsync(consumer);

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
