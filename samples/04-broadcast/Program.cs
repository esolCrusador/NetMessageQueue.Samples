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

namespace MessageQueue.Samples.Sample04
{
    public sealed record RabbitMqConnectionInfo(string Host, int Port, string User, string Password, string VirtualHost);

    public sealed record RefreshPrice(string Symbol, decimal Price);

    // [Broadcast] gives every instance its own queue (named with the configured
    // InstanceId suffix), so a command reaches all instances instead of just one
    // of them (competing consumption).
    [Broadcast]
    public sealed class RefreshPriceHandler : ICommandMessageHandler<RefreshPrice>
    {
        private readonly List<string> _received;

        public RefreshPriceHandler(List<string> received) => _received = received;

        public bool Handled { get; private set; }

        public Task Handle(RefreshPrice message, CancellationToken cancellationToken)
        {
            Handled = true;
            _received.Add($"handled RefreshPrice({message.Symbol}, {message.Price})");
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

                var receivedByA = new List<string>();
                var receivedByB = new List<string>();
                var handlerA = new RefreshPriceHandler(receivedByA);
                var handlerB = new RefreshPriceHandler(receivedByB);

                await using var providerA = await CreateInstanceProviderAsync(connection, "instance-a", handlerA);
                await using var providerB = await CreateInstanceProviderAsync(connection, "instance-b", handlerB);
                Console.WriteLine("S04 MARKER: providers initialized");

                var consumerA = providerA.GetRequiredService<IMessageConsumer>();
                var consumerB = providerB.GetRequiredService<IMessageConsumer>();
                var queue = providerA.GetRequiredService<IMessageQueue>();

                lines.Add("Sending broadcast command RefreshPrice(ACME, 12.50) to RabbitMQ");
                Console.WriteLine("S04 MARKER: sending broadcast command");
                await queue.SendCommand(new RefreshPrice("ACME", 12.50m));
                Console.WriteLine("S04 MARKER: broadcast command sent, draining A");

                // Confirm handling on each instance before reading their state.
                await HandleNextConfirmedAsync(consumerA);
                Console.WriteLine("S04 MARKER: drain A done, draining B");
                await HandleNextConfirmedAsync(consumerB);
                Console.WriteLine("S04 MARKER: drain B done");

                foreach (var line in receivedByA)
                    lines.Add($"Instance A {line}");
                foreach (var line in receivedByB)
                    lines.Add($"Instance B {line}");

                Console.WriteLine("S04 MARKER: returning lines (provider disposal next)");
                return lines;
            }
            finally
            {
                if (container != null)
                    await container.DisposeAsync();
            }
        }

        private static async Task<ServiceProvider> CreateInstanceProviderAsync(
            RabbitMqConnectionInfo connection,
            string instanceId,
            RefreshPriceHandler handler)
        {
            var services = new ServiceCollection();
            services.AddLogging(b => b.AddConsole().SetMinimumLevel(Microsoft.Extensions.Logging.LogLevel.Warning));
            services.AddSingleton<IConfiguration>(CreateConfiguration(connection, instanceId));
            services.SuppressContinuousPolling();
            services.AddMessageQueue();
            services.AddRabbitMq("RabbitMQ");
            services.AddSingleton<ICommandMessageHandler>(handler);
            var provider = services.BuildServiceProvider();
            await provider.GetRequiredService<IMessageConsumer>().Initialize(default);
            return provider;
        }

        private static RabbitMqConnectionInfo FromContainer(RabbitMqContainer container)
        {
            var factory = new ConnectionFactory
            {
                Uri = new Uri(container.GetConnectionString())
            };
            return new RabbitMqConnectionInfo(factory.HostName, factory.Port, factory.UserName, factory.Password, "/");
        }

        private static IConfiguration CreateConfiguration(RabbitMqConnectionInfo connection, string instanceId)
        {
            return new ConfigurationBuilder()
                .AddInMemoryCollection(new Dictionary<string, string?>
                {
                    ["RabbitMQ:Connection:Host"] = connection.Host,
                    ["RabbitMQ:Connection:Port"] = connection.Port.ToString(),
                    ["RabbitMQ:Connection:User"] = connection.User,
                    ["RabbitMQ:Connection:Password"] = connection.Password,
                    ["RabbitMQ:Connection:VirtualHost"] = connection.VirtualHost,
                    ["RabbitMQ:InstanceId"] = instanceId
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
