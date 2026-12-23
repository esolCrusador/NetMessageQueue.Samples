# 08 — Web shop with session-based reporting (ASP.NET Core)

A minimal web shop lives in the same process as the messaging consumer:

- `POST /api/orders` publishes one `OrderPlaced` event per order.
- A hosted service (`ReportingService`) pumps the consumer and buffers incoming `OrderPlaced` events into a long-lived `IMessageQueueSession` (`ReportingBuffer`) instead of processing them one by one.
- `POST /api/report/generate` flushes that session. The flush folds the buffered events into a single `OrderReportBatch` event, which `OrderReportBatchHandler` turns into a totals report — stored in `ReportStore`, served by `GET /api/report`, and printed to the console.

Registering the aggregator is the same as in sample 05:

```csharp
services.AddMessageQueueSession();
services.AddMessageAggregator<OrderPlaced, OrderReportBatch>(
    static (batch, message) => batch.Orders.Add(message));
```

Two session behaviours are worth knowing (both covered by tests):

- Flushing a session with **exactly one** event republishes that event as-is — no folding happens (the single-event shortcut in `MessageQueueSession.FlushMessages`). The reporting buffer therefore sends the one-element batch directly in that case (`ReportingBuffer.FlushAsync`); otherwise the consumer would buffer the same order again and again instead of reporting it.
- Disposing a session flushes it. The buffer clears its session on shutdown, so orders that were buffered but never reported are dropped rather than published to nobody.

The page at `/` is a plain HTML/JS front end over the same API the tests call. In the console samples the caller pumps the consumer by hand (`TryHandleNext`); here a `BackgroundService` does it for the lifetime of the app.

## Run

Interactive — starts its own RabbitMQ container via Testcontainers (Docker required). Open the printed URL, place orders with the buttons, then click **Generate report**:

```bash
dotnet run --project samples/08-webshop-reporting/Sample08.csproj
```

Scripted demo — the same orders and report as the tests, then exits:

```bash
dotnet run --project samples/08-webshop-reporting/Sample08.csproj -- --demo
```

## Expected output (`--demo`)

```
Order #1: 2 x Widget = $20.00
Order #2: 1 x Gadget = $25.00
Order #3: 1 x Widget = $10.00
Report: 3 orders, $55.00 total (3 x Widget, 1 x Gadget)
```
