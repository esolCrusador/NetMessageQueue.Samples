using FluentAssertions;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.Extensions.DependencyInjection;
using NetMessageQueue.Testing;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Net.Http;
using System.Net.Http.Json;
using System.Threading.Tasks;
using Xunit;
using Sample01Program = MessageQueue.Samples.Sample01.Program;
using Sample02Program = MessageQueue.Samples.Sample02.Program;
using Sample03Program = MessageQueue.Samples.Sample03.Program;
using Sample04Program = MessageQueue.Samples.Sample04.Program;
using Sample05Program = MessageQueue.Samples.Sample05.Program;
using Sample06Program = MessageQueue.Samples.Sample06.Program;
using Sample07Program = MessageQueue.Samples.Sample07.Program;
using Sample08Program = MessageQueue.Samples.Sample08.Program;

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
            Console.WriteLine("TEST START: Sample01_MinimalRabbitMq");
            var lines = await Sample01Program.RunDemo(
                new MessageQueue.Samples.Sample01.RabbitMqConnectionInfo(_fixture.Host, _fixture.Port, _fixture.User, _fixture.Password, "/"));

            lines.Should().Equal(
                "Sending event OrderCreated(123) to RabbitMQ",
                "Handler received event: OrderCreated(123)",
                "Sending command PlaceOrder(123, qty=2) to RabbitMQ",
                "Handler received command: PlaceOrder(123, qty=2)");
            Console.WriteLine("TEST PASS: Sample01_MinimalRabbitMq");
        }

        [Fact]
        public async Task Sample02_HandlerDispatch()
        {
            Console.WriteLine("TEST START: Sample02_HandlerDispatch");
            var lines = await Sample02Program.RunDemo(
                new MessageQueue.Samples.Sample02.RabbitMqConnectionInfo(_fixture.Host, _fixture.Port, _fixture.User, _fixture.Password, "/"));

            lines.Should().Equal(
                "Sending event StockReserved(SKU-1, qty=3) to RabbitMQ",
                "Audit: StockReserved(SKU-1, qty=3)",
                "Notification: StockReserved(SKU-1, qty=3)",
                "Sending command ReserveStock(SKU-1, qty=3) to RabbitMQ",
                "Reserved: ReserveStock(SKU-1, qty=3)");
            Console.WriteLine("TEST PASS: Sample02_HandlerDispatch");
        }

        [Fact]
        public async Task Sample03_FailureRetry()
        {
            Console.WriteLine("TEST START: Sample03_FailureRetry");
            var lines = await Sample03Program.RunDemo(
                new MessageQueue.Samples.Sample03.RabbitMqConnectionInfo(_fixture.Host, _fixture.Port, _fixture.User, _fixture.Password, "/"));

            lines.Should().Equal(
                "Sending event PaymentProcessed(pay-1) to RabbitMQ",
                "Recording handler saw PaymentProcessed(pay-1)",
                "Flaky handler failed on attempt 1; message will be redelivered",
                "Recording handler saw PaymentProcessed(pay-1)",
                "Flaky handler processed PaymentProcessed(pay-1) on attempt 2",
                "On redelivery all handlers ran again: RabbitMQ republishes the whole message");
            Console.WriteLine("TEST PASS: Sample03_FailureRetry");
        }

        [Fact]
        public async Task Sample04_Broadcast()
        {
            Console.WriteLine("TEST START: Sample04_Broadcast");
            var lines = await Sample04Program.RunDemo(
                new MessageQueue.Samples.Sample04.RabbitMqConnectionInfo(_fixture.Host, _fixture.Port, _fixture.User, _fixture.Password, "/"));

            lines.Should().Equal(
                "Sending broadcast command RefreshPrice(ACME, 12.50) to RabbitMQ",
                "Instance A handled RefreshPrice(ACME, 12.50)",
                "Instance B handled RefreshPrice(ACME, 12.50)");
            Console.WriteLine("TEST PASS: Sample04_Broadcast");
        }

        [Fact]
        public async Task Sample05_AggregatedSession()
        {
            Console.WriteLine("TEST START: Sample05_AggregatedSession");
            var lines = await Sample05Program.RunDemo(
                new MessageQueue.Samples.Sample05.RabbitMqConnectionInfo(_fixture.Host, _fixture.Port, _fixture.User, _fixture.Password, "/"));

            lines.Should().Equal(
                "Accumulating events in a session (nothing is published yet)",
                "Flushing the session to RabbitMQ",
                "ExpireDraft command handled: draft-1",
                "Heartbeat handler received: scheduler",
                "Batch handler received 3 events: created, priced, published");
            Console.WriteLine("TEST PASS: Sample05_AggregatedSession");
        }

        [Fact]
        public async Task Sample06_SessionFlushOnPersist()
        {
            Console.WriteLine("TEST START: Sample06_SessionFlushOnPersist");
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
            Console.WriteLine("TEST PASS: Sample06_SessionFlushOnPersist");
        }

        [Fact]
        public async Task Sample07_RabbitMq()
        {
            Console.WriteLine("TEST START: Sample07_RabbitMq");
            var lines = await Sample07Program.RunDemo(
                new MessageQueue.Samples.Sample07.RabbitMqConnectionInfo(_fixture.Host, _fixture.Port, _fixture.User, _fixture.Password, "/"));

            lines.Should().Equal(
                "Sending event OrderCreated(123) to RabbitMQ",
                "Handler received event: OrderCreated(123)");
            Console.WriteLine("TEST PASS: Sample07_RabbitMq");
        }

        // Hosts the ASP.NET Core shop, places orders over HTTP, then flushes the
        // reporting session via the API — the folded batch produces the report line.
        [Fact]
        public async Task Sample08_WebShopReporting()
        {
            Console.WriteLine("TEST START: Sample08_WebShopReporting");
            var lines = await Sample08Program.RunDemo(
                new MessageQueue.Samples.Sample08.RabbitMqConnectionInfo(_fixture.Host, _fixture.Port, _fixture.User, _fixture.Password, "/"));

            lines.Should().Equal(
                "Order #1: 2 x Widget = $20.00",
                "Order #2: 1 x Gadget = $25.00",
                "Order #3: 1 x Widget = $10.00",
                "Report: 3 orders, $55.00 total (3 x Widget, 1 x Gadget)");
            Console.WriteLine("TEST PASS: Sample08_WebShopReporting");
        }

        // The reporting buffer with exactly one order: a session flush would
        // republish the single event as-is (no folding — see MessageQueueSession),
        // so the buffer sends the one-element batch directly. This pins that case.
        [Fact]
        public async Task Sample08_SingleOrderReport()
        {
            Console.WriteLine("TEST START: Sample08_SingleOrderReport");
            await using var app = Sample08Program.CreateApp(
                new MessageQueue.Samples.Sample08.RabbitMqConnectionInfo(_fixture.Host, _fixture.Port, _fixture.User, _fixture.Password, "/"),
                _ => { });
            await app.StartAsync();
            try
            {
                var address = app.Services.GetRequiredService<IServer>()
                    .Features.Get<IServerAddressesFeature>()!.Addresses.First();
                var buffer = app.Services.GetRequiredService<MessageQueue.Samples.Sample08.ReportingBuffer>();
                var store = app.Services.GetRequiredService<MessageQueue.Samples.Sample08.ReportStore>();
                using var http = new HttpClient { BaseAddress = new Uri(address) };

                using var orderResponse = await http.PostAsJsonAsync("/api/orders",
                    new MessageQueue.Samples.Sample08.PlaceOrderRequest("gadget", 1));
                orderResponse.EnsureSuccessStatusCode();

                var deadline = DateTimeOffset.UtcNow + TimeSpan.FromSeconds(15);
                while (buffer.Count == 0 && DateTimeOffset.UtcNow < deadline)
                    await Task.Delay(50);
                buffer.Count.Should().Be(1);

                using var flushResponse = await http.PostAsync("/api/report/generate", null);
                flushResponse.EnsureSuccessStatusCode();

                deadline = DateTimeOffset.UtcNow + TimeSpan.FromSeconds(15);
                while (!store.Get().Ready && DateTimeOffset.UtcNow < deadline)
                    await Task.Delay(50);

                store.Get().Text.Should().Be("Report: 1 orders, $25.00 total (1 x Gadget)");
                Console.WriteLine("TEST PASS: Sample08_SingleOrderReport");
            }
            finally
            {
                await app.StopAsync();
            }
        }
    }
}
