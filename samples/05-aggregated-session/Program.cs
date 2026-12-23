using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using NetMessageQueue;
using NetMessageQueue.Abstractions;
using NetMessageQueue.Abstractions.Aggregations;
using NetMessageQueue.RabbitMQ;
using RabbitMQ.Client;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Testcontainers.RabbitMq;

namespace MessageQueue.Samples.Sample05
{
    public sealed record RabbitMqConnectionInfo(string Host, int Port, string User, string Password, string VirtualHost);

    public sealed record PlannedEvent(string Name);

    public sealed class PlannedEventBatch
    {
        public List<PlannedEvent> Events { get; set; } = new List<PlannedEvent>();
    }

    public sealed record Heartbeat(string Source);

    public sealed record ExpireDraft(string DraftId);

    public sealed class PlannedEventBatchHandler : IEventMessageHandler<PlannedEventBatch>
    {
        private readonly List<string> _received;

        public PlannedEventBatchHandler(List<string> received) => _received = received;

        public bool Received { get; private set; }

        public Task Handle(PlannedEventBatch message, CancellationToken cancellationToken)
        {
            Received = true;
            _received.Add($"Batch handler received {message.Events.Count} events: {string.Join(", ", message.Events.Select(e => e.Name))}");
            return Task.CompletedTask;
        }
    }

    public sealed class PlannedEventHandler : IEventMessageHandler<PlannedEvent>
    {
        private readonly List<string> _received;

        public PlannedEventHandler(List<string> received) => _received = received;

        public Task Handle(PlannedEvent message, CancellationToken cancellationToken)
        {
            _received.Add($"Individual handler received PlannedEvent({message.Name})");
            return Task.CompletedTask;
        }
    }

    public sealed class HeartbeatHandler : IEventMessageHandler<Heartbeat>
    {
        private readonly List<string> _received;

        public HeartbeatHandler(List<string> received) => _received = received;

        public bool Received { get; private set; }

        public Task Handle(Heartbeat message, CancellationToken cancellationToken)
        {
            Received = true;
            _received.Add($"Heartbeat handler received: {message.Source}");
            return Task.CompletedTask;
        }
    }

    public sealed class ExpireDraftHandler : ICommandMessageHandler<ExpireDraft>
    {
        private readonly List<string> _received;

        public ExpireDraftHandler(List<string> received) => _received = received;

        public bool Received { get; private set; }

        public Task Handle(ExpireDraft message, CancellationToken cancellationToken)
        {
            Received = true;
            _received.Add($"ExpireDraft command handled: {message.DraftId}");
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

                var batchReceived = new List<string>();
                var individualReceived = new List<string>();
                var heartbeatReceived = new List<string>();
                var expireReceived = new List<string>();

                var batchHandler = new PlannedEventBatchHandler(batchReceived);
                var heartbeatHandler = new HeartbeatHandler(heartbeatReceived);
                var expireHandler = new ExpireDraftHandler(expireReceived);

                var services = new ServiceCollection();
                services.AddLogging(b => b.AddConsole().SetMinimumLevel(Microsoft.Extensions.Logging.LogLevel.Warning));
                services.AddSingleton<IConfiguration>(CreateConfiguration(connection));
                services.SuppressContinuousPolling();
                services.AddMessageQueue();
                services.AddRabbitMq("RabbitMQ");
                services.AddMessageQueueSession();
                services.AddMessageAggregator<PlannedEvent, PlannedEventBatch>(
                    static (batch, message) => batch.Events.Add(message));
                services.AddSingleton<IEventMessageHandler>(batchHandler);
                services.AddSingleton<IEventMessageHandler>(new PlannedEventHandler(individualReceived));
                services.AddSingleton<IEventMessageHandler>(heartbeatHandler);
                services.AddSingleton<ICommandMessageHandler>(expireHandler);
                await using var provider = services.BuildServiceProvider();

                var consumer = provider.GetRequiredService<IMessageConsumer>();
                await consumer.Initialize(default);

                await using (var scope = provider.CreateAsyncScope())
                {
                    var session = scope.ServiceProvider.GetRequiredService<IMessageQueueSession>();

                    lines.Add("Accumulating events in a session (nothing is published yet)");
                    session.SendEvent(new PlannedEvent("created"));
                    session.SendEvent(new PlannedEvent("priced"));
                    session.SendEvent(new PlannedEvent("published"));
                    session.SendEvent(new Heartbeat("scheduler"));
                    session.SendCommand(new ExpireDraft("draft-1"));

                    lines.Add("Flushing the session to RabbitMQ");
                    await session.FlushMessages();
                }

                // The flush published three messages (the ExpireDraft command, the
                // Heartbeat event and the folded batch) to three different queues, so
                // they may be handled in any order. Drain exactly those three — each
                // drain only completes once its message was handled — then check state.
                await HandleNextConfirmedAsync(consumer);
                await HandleNextConfirmedAsync(consumer);
                await HandleNextConfirmedAsync(consumer);

                // Deterministic assembly: report in a fixed order regardless of delivery order.
                lines.AddRange(expireReceived);
                lines.AddRange(heartbeatReceived);
                lines.AddRange(batchReceived);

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
