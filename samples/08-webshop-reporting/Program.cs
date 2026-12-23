using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using NetMessageQueue;
using NetMessageQueue.Abstractions;
using NetMessageQueue.Abstractions.Aggregations;
using NetMessageQueue.RabbitMQ;
using RabbitMQ.Client;
using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Net.Http;
using System.Net.Http.Json;
using System.Threading;
using System.Threading.Tasks;
using Testcontainers.RabbitMq;

namespace MessageQueue.Samples.Sample08
{
    public sealed record RabbitMqConnectionInfo(string Host, int Port, string User, string Password, string VirtualHost);

    public sealed record Product(string Id, string Name, decimal Price);

    public sealed record OrderPlaced(int OrderId, string ProductId, string ProductName, int Quantity, decimal UnitPrice, decimal Total);

    public sealed class OrderReportBatch
    {
        public List<OrderPlaced> Orders { get; set; } = new List<OrderPlaced>();
    }

    public sealed record PlaceOrderRequest(string ProductId, int Quantity);

    public sealed record ReportDto(bool Ready, string? Text, int Orders, string? Total);

    public static class Catalog
    {
        public static readonly IReadOnlyList<Product> Products = new[]
        {
            new Product("widget", "Widget", 10.00m),
            new Product("gadget", "Gadget", 25.00m),
            new Product("sprocket", "Sprocket", 7.50m)
        };
    }

    public sealed class OrderStore
    {
        private int _lastId;

        public int NextId() => Interlocked.Increment(ref _lastId);
    }

    // The latest generated report, exposed by GET /api/report and shown on the page.
    public sealed class ReportStore
    {
        private readonly object _lock = new object();
        private string? _text;
        private int _orders;
        private decimal _total;

        public void Set(string text, int orders, decimal total)
        {
            lock (_lock)
            {
                _text = text;
                _orders = orders;
                _total = total;
            }
        }

        public ReportDto Get()
        {
            lock (_lock)
                return _text == null
                    ? new ReportDto(false, null, 0, null)
                    : new ReportDto(true, _text, _orders, Money(_total));
        }

        internal static string Money(decimal value) => value.ToString("0.00", CultureInfo.InvariantCulture);
    }

    // Reporting-side buffer: OrderPlaced events handled by the consumer are collected
    // in a long-lived session instead of being processed one by one. Flushing the
    // session folds them into a single OrderReportBatch event, which the report
    // handler then processes. (Buffered orders are lost on shutdown unless flushed.)
    public sealed class ReportingBuffer : IAsyncDisposable
    {
        private readonly AsyncServiceScope _scope;
        private readonly IMessageQueueSession _session;
        private readonly IMessageQueue _queue;
        private readonly List<OrderPlaced> _orders = new List<OrderPlaced>();
        private readonly object _lock = new object();

        public ReportingBuffer(IServiceScopeFactory scopeFactory)
        {
            _scope = scopeFactory.CreateAsyncScope();
            _session = _scope.ServiceProvider.GetRequiredService<IMessageQueueSession>();
            _queue = _scope.ServiceProvider.GetRequiredService<IMessageQueue>();
        }

        public int Count
        {
            get
            {
                lock (_lock)
                    return _orders.Count;
            }
        }

        public void Add(OrderPlaced order)
        {
            _session.SendEvent(order);
            lock (_lock)
                _orders.Add(order);
        }

        public async Task FlushAsync()
        {
            List<OrderPlaced> orders;
            lock (_lock)
            {
                orders = new List<OrderPlaced>(_orders);
                _orders.Clear();
            }

            if (orders.Count == 0)
                return;

            if (orders.Count == 1)
            {
                // A session flush with exactly one event republishes it as-is (the
                // single-event shortcut in MessageQueueSession.FlushMessages) — the
                // consumer would buffer it again instead of reporting. Send the
                // one-element batch directly instead.
                _session.ClearEvents(_ => true);
                await _queue.SendEvent(new OrderReportBatch { Orders = orders });
                return;
            }

            await _session.FlushMessages();
        }

        public async ValueTask DisposeAsync()
        {
            // Drop buffered orders instead of letting the session's dispose-flush
            // publish a batch nobody will consume during shutdown.
            _session.ClearEvents(_ => true);
            _session.ClearCommands(_ => true);
            _session.ClearDelayedEvents(_ => true);
            await _scope.DisposeAsync();
        }
    }

    public sealed class OrderPlacedHandler : IEventMessageHandler<OrderPlaced>
    {
        private readonly ReportingBuffer _buffer;

        public OrderPlacedHandler(ReportingBuffer buffer) => _buffer = buffer;

        public Task Handle(OrderPlaced message, CancellationToken cancellationToken)
        {
            _buffer.Add(message);
            return Task.CompletedTask;
        }
    }

    public sealed class OrderReportBatchHandler : IEventMessageHandler<OrderReportBatch>
    {
        private readonly Action<string> _log;
        private readonly ReportStore _store;

        public OrderReportBatchHandler(Action<string> log, ReportStore store)
        {
            _log = log;
            _store = store;
        }

        public Task Handle(OrderReportBatch message, CancellationToken cancellationToken)
        {
            var groups = new List<(string Name, int Quantity)>();
            foreach (var order in message.Orders)
            {
                var index = groups.FindIndex(g => g.Name == order.ProductName);
                if (index >= 0)
                    groups[index] = (groups[index].Name, groups[index].Quantity + order.Quantity);
                else
                    groups.Add((order.ProductName, order.Quantity));
            }

            var total = message.Orders.Sum(o => o.Total);
            var text = FormattableString.Invariant(
                $"Report: {message.Orders.Count} orders, ${ReportStore.Money(total)} total ({string.Join(", ", groups.Select(g => $"{g.Quantity} x {g.Name}"))})");

            // Log before publishing the report to the store, so RunDemo's line list
            // is complete by the time the store signals readiness.
            _log(text);
            _store.Set(text, message.Orders.Count, total);
            return Task.CompletedTask;
        }
    }

    // Pumps the consumer for the lifetime of the app. In the console samples the
    // caller pumps by hand with TryHandleNext; in a web app a hosted service does it.
    public sealed class ReportingService : BackgroundService
    {
        private readonly IServiceProvider _provider;

        public ReportingService(IServiceProvider provider) => _provider = provider;

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            var consumer = _provider.GetRequiredService<IMessageConsumer>();
            await consumer.Initialize(default);

            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    await consumer.TryHandleNext(stoppingToken);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception)
                {
                    // Keep reporting alive across transient broker problems.
                    await Task.Delay(200, stoppingToken);
                }
            }
        }
    }

    public static class Program
    {
        // Default mode is interactive: starts its own RabbitMQ container and the shop,
        // prints the URL, and serves until Ctrl+C. `--demo` runs the scripted RunDemo
        // below and exits (this is what the tests drive).
        public static async Task<int> Main(string[] args)
        {
            if (args.Contains("--demo"))
            {
                var lines = await RunDemo();
                foreach (var line in lines)
                    Console.WriteLine(line);

                return 0;
            }

            var container = new RabbitMqBuilder("rabbitmq:management").Build();
            await container.StartAsync();
            try
            {
                var app = CreateApp(FromContainer(container), Console.WriteLine);
                await app.StartAsync();

                Console.WriteLine($"Shop is running at {AddressOf(app)}");
                Console.WriteLine("Open the URL in a browser, place some orders, then click \"Generate report\". Ctrl+C to stop.");

                await app.WaitForShutdownAsync();
            }
            finally
            {
                await container.DisposeAsync();
            }

            return 0;
        }

        // Hosts the shop on an ephemeral loopback port, places three orders over HTTP
        // (the same calls the page's buttons make), flushes the reporting buffer via
        // the API, and returns the order confirmations plus the generated report line.
        // When run standalone, the sample starts its own RabbitMQ container.
        // Tests pass a shared fixture connection instead.
        public static async Task<IReadOnlyList<string>> RunDemo(RabbitMqConnectionInfo? connection = null)
        {
            var lines = new List<string>();
            var linesLock = new object();
            void Log(string line)
            {
                lock (linesLock)
                    lines.Add(line);
            }

            RabbitMqContainer? container = null;
            try
            {
                if (connection == null)
                {
                    container = new RabbitMqBuilder("rabbitmq:management").Build();
                    await container.StartAsync();
                    connection = FromContainer(container);
                }

                var app = CreateApp(connection, Log);
                await app.StartAsync();
                try
                {
                    var buffer = app.Services.GetRequiredService<ReportingBuffer>();
                    var store = app.Services.GetRequiredService<ReportStore>();
                    using var http = new HttpClient { BaseAddress = new Uri(AddressOf(app)) };

                    foreach (var (productId, quantity) in new[] { ("widget", 2), ("gadget", 1), ("widget", 1) })
                    {
                        using var response = await http.PostAsJsonAsync("/api/orders", new PlaceOrderRequest(productId, quantity));
                        response.EnsureSuccessStatusCode();
                        var order = await response.Content.ReadFromJsonAsync<OrderPlaced>();
                        Log(FormattableString.Invariant(
                            $"Order #{order!.OrderId}: {order.Quantity} x {order.ProductName} = ${ReportStore.Money(order.Total)}"));
                    }

                    await WaitUntilAsync(() => buffer.Count == 3, "3 orders to reach the reporting buffer");

                    using (var flushResponse = await http.PostAsync("/api/report/generate", null))
                        flushResponse.EnsureSuccessStatusCode();

                    await WaitUntilAsync(() => store.Get().Ready, "the report batch to be handled");

                    lock (linesLock)
                        return lines.ToArray();
                }
                finally
                {
                    await app.StopAsync();
                    await app.DisposeAsync();
                }
            }
            finally
            {
                if (container != null)
                    await container.DisposeAsync();
            }
        }

        public static WebApplication CreateApp(RabbitMqConnectionInfo connection, Action<string> log)
        {
            var builder = WebApplication.CreateBuilder();
            builder.WebHost.UseUrls("http://127.0.0.1:0");
            builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["RabbitMQ:Connection:Host"] = connection.Host,
                ["RabbitMQ:Connection:Port"] = connection.Port.ToString(),
                ["RabbitMQ:Connection:User"] = connection.User,
                ["RabbitMQ:Connection:Password"] = connection.Password,
                ["RabbitMQ:Connection:VirtualHost"] = connection.VirtualHost
            });

            var services = builder.Services;
            services.AddSingleton<IConfiguration>(builder.Configuration);
            services.SuppressContinuousPolling();
            services.AddMessageQueue();
            services.AddRabbitMq("RabbitMQ");
            services.AddMessageQueueSession();
            services.AddMessageAggregator<OrderPlaced, OrderReportBatch>(
                static (batch, message) => batch.Orders.Add(message));
            services.AddSingleton<Action<string>>(log);
            services.AddSingleton<OrderStore>();
            services.AddSingleton<ReportStore>();
            services.AddSingleton<ReportingBuffer>();
            services.AddHostedService<ReportingService>();
            services.AddEventMessageHandler<OrderPlacedHandler>();
            services.AddEventMessageHandler<OrderReportBatchHandler>();

            var app = builder.Build();

            app.MapGet("/", () => Results.Content(PageHtml, "text/html"));

            app.MapGet("/api/products", () => Catalog.Products);

            app.MapPost("/api/orders", async (PlaceOrderRequest request, IMessageQueue queue, OrderStore store) =>
            {
                var product = Catalog.Products.FirstOrDefault(p => p.Id == request.ProductId);
                if (product == null)
                    return Results.NotFound(new { error = "unknown product" });
                if (request.Quantity <= 0)
                    return Results.BadRequest(new { error = "quantity must be positive" });

                var order = new OrderPlaced(
                    store.NextId(),
                    product.Id,
                    product.Name,
                    request.Quantity,
                    product.Price,
                    product.Price * request.Quantity);

                await queue.SendEvent(order);
                return Results.Created($"/api/orders/{order.OrderId}", order);
            });

            app.MapPost("/api/report/generate", async (ReportingBuffer buffer) =>
            {
                await buffer.FlushAsync();
                return Results.Accepted();
            });

            app.MapGet("/api/report", (ReportStore store) =>
            {
                var report = store.Get();
                return report.Ready ? Results.Ok(report) : Results.NotFound(report);
            });

            return app;
        }

        private static string AddressOf(WebApplication app)
        {
            var addresses = app.Services
                .GetRequiredService<IServer>()
                .Features
                .Get<IServerAddressesFeature>()!
                .Addresses;
            return addresses.First();
        }

        private static async Task WaitUntilAsync(Func<bool> condition, string expectation)
        {
            var deadline = DateTimeOffset.UtcNow + TimeSpan.FromSeconds(15);
            while (!condition())
            {
                if (DateTimeOffset.UtcNow >= deadline)
                    throw new TimeoutException($"Timed out waiting for {expectation}.");

                await Task.Delay(50);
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

        private static readonly string PageHtml = BuildPage();

        private static string BuildPage()
        {
            var buttons = string.Join("\n", Catalog.Products.Select(p =>
                $"<li>{p.Name} — ${ReportStore.Money(p.Price)} <button onclick=\"placeOrder('{p.Id}')\">Order</button></li>"));

            return $$"""
                <!DOCTYPE html>
                <html>
                <head><meta charset="utf-8"><title>NetMessageQueue Shop</title></head>
                <body>
                <h1>Shop — session-based reporting sample</h1>
                <p>Every order publishes an <code>OrderPlaced</code> event. The reporting service buffers the events in a session; generating the report flushes the session, which folds them into a single batch event.</p>
                <ul>
                {{buttons}}
                </ul>
                <p><button onclick="generateReport()">Generate report</button></p>
                <pre id="log"></pre>
                <script>
                function show(text) { document.getElementById('log').textContent += text + '\n'; }
                async function placeOrder(productId) {
                  const r = await fetch('/api/orders', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ productId: productId, quantity: 1 }) });
                  const o = await r.json();
                  show('Order #' + o.orderId + ': ' + o.quantity + ' x ' + o.productName + ' = $' + o.total.toFixed(2));
                }
                async function generateReport() {
                  show('Generating report...');
                  await fetch('/api/report/generate', { method: 'POST' });
                  for (;;) {
                    const r = await fetch('/api/report');
                    if (r.ok) { const report = await r.json(); show(report.text); break; }
                    await new Promise(res => setTimeout(res, 250));
                  }
                }
                </script>
                </body>
                </html>
                """;
        }
    }
}
