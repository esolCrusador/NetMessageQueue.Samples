using FluentAssertions;
using Microsoft.Extensions.DependencyInjection;
using NetMessageQueue;
using NetMessageQueue.Abstractions;
using NetMessageQueue.Abstractions.Aggregations;
using NetMessageQueue.Testing;
using System.Collections.Generic;
using System.Threading.Tasks;
using Xunit;

namespace MessageQueue.Samples.Tests
{
    // Deterministic Fast-tier facts (the Wisk test style): the same sample handlers
    // and messages driven through the in-memory FakeMessageQueue. Every step is
    // publish -> drain an exact number of messages with TryHandleNext() == true ->
    // check the handler state. No broker, no sleeps, no polling — nothing to race.
    [Trait("Category", "Fast")]
    public class SamplesFakeFacts
    {
        [Fact]
        public async Task Sample01_Minimal()
        {
            var received = new List<string>();
            var fake = new FakeMessageQueue(automaticPolling: false);
            fake.AddEventHandler(new MessageQueue.Samples.Sample01.OrderCreatedHandler(received.Add));
            fake.AddCommandHandler(new MessageQueue.Samples.Sample01.PlaceOrderHandler(received.Add));

            await fake.SendEvent(new MessageQueue.Samples.Sample01.OrderCreated("123"));
            received.Should().BeEmpty("publishing must not handle anything by itself");
            (await fake.TryHandleNext()).Should().BeTrue();
            received.Should().Equal("Handler received event: OrderCreated(123)");

            await fake.SendCommand(new MessageQueue.Samples.Sample01.PlaceOrder("123", 2));
            (await fake.TryHandleNext()).Should().BeTrue();
            (await fake.TryHandleNext()).Should().BeFalse();
            received.Should().Equal(
                "Handler received event: OrderCreated(123)",
                "Handler received command: PlaceOrder(123, qty=2)");
        }

        [Fact]
        public async Task Sample02_HandlerDispatch()
        {
            var audit = new List<string>();
            var notification = new List<string>();
            var reserved = new List<string>();

            var fake = new FakeMessageQueue(automaticPolling: false);
            fake.AddEventHandler(new MessageQueue.Samples.Sample02.AuditStockHandler(audit));
            fake.AddEventHandler(new MessageQueue.Samples.Sample02.NotificationStockHandler(notification));
            fake.AddCommandHandler(new MessageQueue.Samples.Sample02.ReserveStockHandler(reserved));

            await fake.SendEvent(new MessageQueue.Samples.Sample02.StockReserved("SKU-1", 3));
            (await fake.TryHandleNext()).Should().BeTrue();
            audit.Should().Equal("Audit: StockReserved(SKU-1, qty=3)");
            notification.Should().Equal("Notification: StockReserved(SKU-1, qty=3)");
            reserved.Should().BeEmpty();

            await fake.SendCommand(new MessageQueue.Samples.Sample02.ReserveStock("SKU-1", 3));
            (await fake.TryHandleNext()).Should().BeTrue();
            (await fake.TryHandleNext()).Should().BeFalse();
            reserved.Should().Equal("Reserved: ReserveStock(SKU-1, qty=3)");
        }

        [Fact]
        public async Task Sample05_AggregatedSession()
        {
            var batchReceived = new List<string>();
            var individualReceived = new List<string>();
            var heartbeatReceived = new List<string>();
            var expireReceived = new List<string>();

            var services = new ServiceCollection();
            var fake = services.AddFakeMessageQueue();
            services.AddMessageQueueSession();
            services.AddMessageAggregator<MessageQueue.Samples.Sample05.PlannedEvent, MessageQueue.Samples.Sample05.PlannedEventBatch>(
                static (batch, message) => batch.Events.Add(message));
            await using var provider = services.BuildServiceProvider();

            fake.AddEventHandler(new MessageQueue.Samples.Sample05.PlannedEventBatchHandler(batchReceived));
            fake.AddEventHandler(new MessageQueue.Samples.Sample05.PlannedEventHandler(individualReceived));
            fake.AddEventHandler(new MessageQueue.Samples.Sample05.HeartbeatHandler(heartbeatReceived));
            fake.AddCommandHandler(new MessageQueue.Samples.Sample05.ExpireDraftHandler(expireReceived));

            await using (var scope = provider.CreateAsyncScope())
            {
                var session = scope.ServiceProvider.GetRequiredService<IMessageQueueSession>();
                session.SendEvent(new MessageQueue.Samples.Sample05.PlannedEvent("created"));
                session.SendEvent(new MessageQueue.Samples.Sample05.PlannedEvent("priced"));
                session.SendEvent(new MessageQueue.Samples.Sample05.PlannedEvent("published"));
                session.SendEvent(new MessageQueue.Samples.Sample05.Heartbeat("scheduler"));
                session.SendCommand(new MessageQueue.Samples.Sample05.ExpireDraft("draft-1"));
                await session.FlushMessages();
            }

            // Exactly three messages were published: the command, the heartbeat and
            // the folded batch. Drain all of them, then check each handler's state.
            (await fake.TryHandleNext()).Should().BeTrue();
            (await fake.TryHandleNext()).Should().BeTrue();
            (await fake.TryHandleNext()).Should().BeTrue();
            (await fake.TryHandleNext()).Should().BeFalse();

            expireReceived.Should().Equal("ExpireDraft command handled: draft-1");
            heartbeatReceived.Should().Equal("Heartbeat handler received: scheduler");
            batchReceived.Should().Equal("Batch handler received 3 events: created, priced, published");
            individualReceived.Should().BeEmpty("aggregated events are replaced by the batch");
        }

        [Fact]
        public async Task Sample06_SessionFlushOnPersist()
        {
            var received = new List<string>();
            var handler = new MessageQueue.Samples.Sample06.InterviewStepBatchHandler(received.Add);

            var services = new ServiceCollection();
            var fake = services.AddFakeMessageQueue();
            services.AddMessageQueueSession();
            services.AddMessageAggregator<MessageQueue.Samples.Sample06.InterviewStepRecorded, MessageQueue.Samples.Sample06.InterviewStepBatch>(
                static (batch, message) => batch.Steps.Add(message));
            await using var provider = services.BuildServiceProvider();
            fake.AddEventHandler(handler);

            // Commit path: accumulate, flush -> one folded batch.
            await using (var scope = provider.CreateAsyncScope())
            {
                var session = scope.ServiceProvider.GetRequiredService<IMessageQueueSession>();
                session.SendEvent(new MessageQueue.Samples.Sample06.InterviewStepRecorded("survey-1", "started"));
                session.SendEvent(new MessageQueue.Samples.Sample06.InterviewStepRecorded("survey-1", "answered-q1"));
                await session.FlushMessages();
            }

            (await fake.TryHandleNext()).Should().BeTrue();
            (await fake.TryHandleNext()).Should().BeFalse();
            received.Should().Equal("Handler received batch: started, answered-q1");

            // Abort path: accumulate, clear, flush -> nothing published.
            await using (var scope = provider.CreateAsyncScope())
            {
                var session = scope.ServiceProvider.GetRequiredService<IMessageQueueSession>();
                session.SendEvent(new MessageQueue.Samples.Sample06.InterviewStepRecorded("survey-1", "started"));
                session.ClearEvents(_ => true);
                await session.FlushMessages();
            }

            (await fake.TryHandleNext()).Should().BeFalse();
            handler.ReceivedCount.Should().Be(1);
        }

        // The same handler class as the RabbitMQ sample, driven through the fake.
        [Fact]
        public async Task Sample07_FakeTest()
        {
            var received = new List<string>();
            var handler = new MessageQueue.Samples.Sample07.OrderCreatedHandler(received.Add);

            var fake = new FakeMessageQueue(automaticPolling: false);
            fake.AddEventHandler(handler);

            await fake.SendEvent(new MessageQueue.Samples.Sample07.OrderCreated("123"));
            received.Should().BeEmpty("publishing must not handle anything by itself");
            (await fake.TryHandleNext()).Should().BeTrue();
            (await fake.TryHandleNext()).Should().BeFalse();
            received.Should().Equal("Handler received event: OrderCreated(123)");
        }
    }
}
