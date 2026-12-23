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

namespace MessageQueue.Samples.Sample06
{
    public sealed record RabbitMqConnectionInfo(string Host, int Port, string User, string Password, string VirtualHost);

    public sealed record InterviewStepRecorded(string SurveyId, string Step);

    public sealed class InterviewStepBatch
    {
        public List<InterviewStepRecorded> Steps { get; set; } = new List<InterviewStepRecorded>();
    }

    public sealed class InterviewStepBatchHandler : IEventMessageHandler<InterviewStepBatch>
    {
        private readonly Action<string> _log;

        public InterviewStepBatchHandler(Action<string> log) => _log = log;

        public int ReceivedCount { get; private set; }

        public bool Received { get; private set; }

        public Task Handle(InterviewStepBatch message, CancellationToken cancellationToken)
        {
            ReceivedCount++;
            Received = true;
            _log($"Handler received batch: {string.Join(", ", message.Steps.Select(s => s.Step))}");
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

        // The flush-on-persist pattern: a unit of work accumulates events in a session
        // while it runs, and flushes them from the persist callback — so events are
        // published atomically with the state change, and not at all when the unit of
        // work aborts. (This mirrors production code that hooks session flush into a
        // "before persist" callback.)
        //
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

                var handler = new InterviewStepBatchHandler(Log);

                var services = new ServiceCollection();
                services.AddLogging(b => b.AddConsole().SetMinimumLevel(Microsoft.Extensions.Logging.LogLevel.Warning));
                services.AddSingleton<IConfiguration>(CreateConfiguration(connection));
                services.SuppressContinuousPolling();
                services.AddMessageQueue();
                services.AddRabbitMq("RabbitMQ");
                services.AddMessageQueueSession();
                services.AddMessageAggregator<InterviewStepRecorded, InterviewStepBatch>(
                    static (batch, message) => batch.Steps.Add(message));
                services.AddSingleton<IEventMessageHandler>(handler);
                await using var provider = services.BuildServiceProvider();

                var consumer = provider.GetRequiredService<IMessageConsumer>();
                await consumer.Initialize(default);

                // Commit path: accumulate, persist, then publish.
                await using (var scope = provider.CreateAsyncScope())
                {
                    var session = scope.ServiceProvider.GetRequiredService<IMessageQueueSession>();

                    Log("Accumulated 2 events; persisting");
                    session.SendEvent(new InterviewStepRecorded("survey-1", "started"));
                    session.SendEvent(new InterviewStepRecorded("survey-1", "answered-q1"));

                    Log("Persisting unit of work");

                    Log("Flushing the session to RabbitMQ");
                    await session.FlushMessages();
                }

                await HandleNextConfirmedAsync(consumer);

                // Abort path: accumulate, fail validation, clear instead of flushing.
                await using (var scope = provider.CreateAsyncScope())
                {
                    var session = scope.ServiceProvider.GetRequiredService<IMessageQueueSession>();

                    Log("Accumulating 1 event in a new session");
                    session.SendEvent(new InterviewStepRecorded("survey-1", "started"));

                    Log("Validation failed; clearing the session instead of flushing");
                    session.ClearEvents(_ => true);
                    await session.FlushMessages();
                }

                // Confirm nothing was published: a single short-token drain must time
                // out without handling anything (worst case ~2s), and the handler
                // state checked below must be unchanged.
                using (var attempt = new CancellationTokenSource(TimeSpan.FromSeconds(2)))
                {
                    if (await consumer.TryHandleNext(attempt.Token))
                        throw new InvalidOperationException("The aborted unit of work unexpectedly published a message.");
                }

                Log("Nothing persisted and nothing published for the aborted unit of work");
                Log($"Handler still has {handler.ReceivedCount} batch");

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
