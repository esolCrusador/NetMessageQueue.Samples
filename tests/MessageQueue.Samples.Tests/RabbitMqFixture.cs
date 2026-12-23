using RabbitMQ.Client;
using System;
using System.Threading.Tasks;
using Testcontainers.RabbitMq;
using Xunit;

namespace MessageQueue.Samples.Tests
{
    [CollectionDefinition(nameof(RabbitMqCollection))]
    public sealed class RabbitMqCollection : ICollectionFixture<RabbitMqFixture>
    {
    }

    public sealed class RabbitMqFixture : IAsyncLifetime
    {
        private readonly RabbitMqContainer _container = new RabbitMqBuilder("rabbitmq:management").Build();

        public string Host { get; private set; } = null!;

        public int Port { get; private set; }

        public string User { get; private set; } = null!;

        public string Password { get; private set; } = null!;

        public async Task InitializeAsync()
        {
            Console.WriteLine("TEST FIXTURE: starting RabbitMQ container");
            await _container.StartAsync();
            Console.WriteLine("TEST FIXTURE: RabbitMQ container started");

            var factory = new ConnectionFactory
            {
                Uri = new Uri(_container.GetConnectionString())
            };

            Host = factory.HostName;
            Port = factory.Port;
            User = factory.UserName;
            Password = factory.Password;
        }

        public Task DisposeAsync() => _container.DisposeAsync().AsTask();
    }
}
