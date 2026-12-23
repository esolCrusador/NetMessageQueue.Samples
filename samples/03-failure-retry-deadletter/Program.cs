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

namespace MessageQueue.Samples.Sample03
{
    public sealed record RabbitMqConnectionInfo(string Host, int Port, string User, string Password, string VirtualHost);

    public sealed record PaymentProcessed(string PaymentId);

    public sealed class RecordingHandler : IEventMessageHandler<PaymentProcessed>
    {
        private readonly Action<string> _log;

        public RecordingHandler(Action<string> log) => _log = log;

        public Task Handle(PaymentProcessed message, CancellationToken cancellationToken)
        {
            _log($"Recording handler saw PaymentProcessed({message.PaymentId})");
            return Task.CompletedTask;
        }
    }

    public sealed class FlakyHandler : IEventMessageHandler<PaymentProcessed>
    {
        private readonly Action<string> _log;

        public FlakyHandler(Action<string> log) => _log = log;

        public int Attempts { get; private set; }

        public bool Succeeded { get; private set; }

        public Task Handle(PaymentProcessed message, CancellationToken cancellationToken)
        {
            Attempts++;
            if (Attempts == 1)
            {
                _log("Flaky handler failed on attempt 1; message will be redelivered");
                return Task.FromException(new InvalidOperationException("transient failure"));
            }

            Succeeded = true;
            _log($"Flaky handler processed PaymentProcessed({message.PaymentId}) on attempt {Attempts}");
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

                var flakyHandler = new FlakyHandler(Log);

                var services = new ServiceCollection();
                services.AddLogging(b => b.AddConsole().SetMinimumLevel(Microsoft.Extensions.Logging.LogLevel.Warning));
                services.AddSingleton<IConfiguration>(CreateConfiguration(connection));
                services.SuppressContinuousPolling();
                // A failed message is redelivered after AckTimeout (30s by default);
                // shorten it so this sample's retry happens quickly.
                services.AddMessageQueue(opts => opts.AckTimeout = TimeSpan.FromSeconds(1));
                services.AddRabbitMq("RabbitMQ");
                services.AddSingleton<IEventMessageHandler>(new RecordingHandler(Log));
                services.AddSingleton<IEventMessageHandler>(flakyHandler);
                await using var provider = services.BuildServiceProvider();

                var consumer = provider.GetRequiredService<IMessageConsumer>();
                await consumer.Initialize(default);

                var queue = provider.GetRequiredService<IMessageQueue>();

                Log("Sending event PaymentProcessed(pay-1) to RabbitMQ");
                await queue.SendEvent(new PaymentProcessed("pay-1"));

                // Attempt 1: the recording handler runs, the flaky handler fails, and
                // the consumer republishes the message after AckTimeout. A confirmed
                // drain only completes on a *successful* handle, so this attempt's
                // drain times out on the short token — expected, not a failure.
                using (var attempt = new CancellationTokenSource(TimeSpan.FromSeconds(3)))
                    await consumer.TryHandleNext(attempt.Token);

                // Attempt 2 (the redelivery): on RabbitMQ the whole message is
                // redelivered, so the recording handler runs again too (the Azure
                // provider and the testing fake retry failed handlers only).
                await HandleNextConfirmedAsync(consumer);

                if (!flakyHandler.Succeeded)
                    throw new TimeoutException("The flaky handler did not succeed on redelivery.");

                Log("On redelivery all handlers ran again: RabbitMQ republishes the whole message");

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
