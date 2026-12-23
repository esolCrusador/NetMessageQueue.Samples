using FluentAssertions;
using NetMessageQueue.Testing;
using System.Collections.Generic;
using System.Threading.Tasks;
using Xunit;
using Sample01Program = MessageQueue.Samples.Sample01.Program;
using Sample02Program = MessageQueue.Samples.Sample02.Program;
using Sample03Program = MessageQueue.Samples.Sample03.Program;
using Sample04Program = MessageQueue.Samples.Sample04.Program;
using Sample05Program = MessageQueue.Samples.Sample05.Program;
using Sample06Program = MessageQueue.Samples.Sample06.Program;
using Sample07Program = MessageQueue.Samples.Sample07.Program;

namespace MessageQueue.Samples.Tests
{
    [Trait("Category", "Slow")]
    [Collection(nameof(RabbitMqCollection))]
    public class SamplesFacts
    {
        private readonly RabbitMqFixture _fixture;

        public SamplesFacts(RabbitMqFixture fixture) => _fixture = fixture;

        [Fact]
        public async Task Sample01_MinimalRabbitMq()
        {
            var lines = await Sample01Program.RunDemo(
                new MessageQueue.Samples.Sample01.RabbitMqConnectionInfo(_fixture.Host, _fixture.Port, _fixture.User, _fixture.Password, "/"));

            lines.Should().Equal(
                "Sending event OrderCreated(123) to RabbitMQ",
                "Handler received event: OrderCreated(123)",
                "Sending command PlaceOrder(123, qty=2) to RabbitMQ",
                "Handler received command: PlaceOrder(123, qty=2)");
        }

        [Fact]
        public async Task Sample02_HandlerDispatch()
        {
            var lines = await Sample02Program.RunDemo(
                new MessageQueue.Samples.Sample02.RabbitMqConnectionInfo(_fixture.Host, _fixture.Port, _fixture.User, _fixture.Password, "/"));

            lines.Should().Equal(
                "Sending event StockReserved(SKU-1, qty=3) to RabbitMQ",
                "Audit: StockReserved(SKU-1, qty=3)",
                "Notification: StockReserved(SKU-1, qty=3)",
                "Sending command ReserveStock(SKU-1, qty=3) to RabbitMQ",
                "Reserved: ReserveStock(SKU-1, qty=3)");
        }

        [Fact]
        public async Task Sample03_FailureRetry()
        {
            var lines = await Sample03Program.RunDemo(
                new MessageQueue.Samples.Sample03.RabbitMqConnectionInfo(_fixture.Host, _fixture.Port, _fixture.User, _fixture.Password, "/"));

            lines.Should().Equal(
                "Sending event PaymentProcessed(pay-1) to RabbitMQ",
                "Recording handler saw PaymentProcessed(pay-1)",
                "Flaky handler failed on attempt 1; message will be redelivered",
                "Recording handler saw PaymentProcessed(pay-1)",
                "Flaky handler processed PaymentProcessed(pay-1) on attempt 2",
                "On redelivery all handlers ran again: RabbitMQ republishes the whole message");
        }

        [Fact]
        public async Task Sample04_Broadcast()
        {
            var lines = await Sample04Program.RunDemo(
                new MessageQueue.Samples.Sample04.RabbitMqConnectionInfo(_fixture.Host, _fixture.Port, _fixture.User, _fixture.Password, "/"));

            lines.Should().Equal(
                "Sending broadcast command RefreshPrice(ACME, 12.50) to RabbitMQ",
                "Instance A handled RefreshPrice(ACME, 12.50)",
                "Instance B handled RefreshPrice(ACME, 12.50)");
        }

        [Fact]
        public async Task Sample05_AggregatedSession()
        {
            var lines = await Sample05Program.RunDemo(
                new MessageQueue.Samples.Sample05.RabbitMqConnectionInfo(_fixture.Host, _fixture.Port, _fixture.User, _fixture.Password, "/"));

            lines.Should().Equal(
                "Accumulating events in a session (nothing is published yet)",
                "Flushing the session to RabbitMQ",
                "ExpireDraft command handled: draft-1",
                "Heartbeat handler received: scheduler",
                "Batch handler received 3 events: created, priced, published");
        }

        [Fact]
        public async Task Sample06_SessionFlushOnPersist()
        {
            var lines = await Sample06Program.RunDemo(
                new MessageQueue.Samples.Sample06.RabbitMqConnectionInfo(_fixture.Host, _fixture.Port, _fixture.User, _fixture.Password, "/"));

            lines.Should().Equal(
                "Accumulated 2 events; persisting",
                "Persisting unit of work",
                "Flushing the session to RabbitMQ",
                "Handler received batch: started, answered-q1",
                "Accumulating 1 event in a new session",
                "Validation failed; clearing the session instead of flushing",
                "Nothing persisted and nothing published for the aborted unit of work",
                "Handler still has 1 batch");
        }

        [Fact]
        public async Task Sample07_RabbitMq()
        {
            var lines = await Sample07Program.RunDemo(
                new MessageQueue.Samples.Sample07.RabbitMqConnectionInfo(_fixture.Host, _fixture.Port, _fixture.User, _fixture.Password, "/"));

            lines.Should().Equal(
                "Sending event OrderCreated(123) to RabbitMQ",
                "Handler received event: OrderCreated(123)");
        }

        // The same handler class as the RabbitMQ sample above, driven through the
        // in-memory fake from NetMessageQueue.Testing — no broker involved.
        [Fact]
        public async Task Sample07_FakeTest()
        {
            var received = new List<string>();
            var handler = new MessageQueue.Samples.Sample07.OrderCreatedHandler(received.Add);

            var fake = new FakeMessageQueue(automaticPolling: false);
            fake.AddEventHandler(handler);

            await fake.SendEvent(new MessageQueue.Samples.Sample07.OrderCreated("123"));
            var handled = await fake.TryHandleNext();
            await fake.DisposeAsync();

            handled.Should().BeTrue();
            received.Should().Equal("Handler received event: OrderCreated(123)");
        }
    }
}
