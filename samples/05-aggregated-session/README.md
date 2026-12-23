# 05 — Aggregated events (sessions)

`IMessageQueueSession` accumulates events and commands in memory; nothing reaches the broker until `FlushMessages()` (disposing the scope/session flushes too). Registering an aggregator folds many small events into a single aggregated message at flush time:

```csharp
services.AddMessageQueueSession();
services.AddMessageAggregator<PlannedEvent, PlannedEventBatch>(
    static (batch, message) => batch.Events.Add(message));
```

Notes:

- Aggregated event types are replaced by one batch message — handlers registered for the individual event type do not run for aggregated messages.
- Events without an aggregator and commands are published as-is at flush.
- The aggregated DTO must have a settable collection property for serialization (`List<T> Events { get; set; }`).

This pattern prevents partial publishes mid-workflow (publish atomically with your unit of work — see sample 06) and saves traffic: three `PlannedEvent`s travel as one message.

## Run

From the repo root (starts its own RabbitMQ container; Docker required):

```bash
dotnet run --project samples/05-aggregated-session/Sample05.csproj
```

## Expected output

```
Accumulating events in a session (nothing is published yet)
Flushing the session to RabbitMQ
ExpireDraft command handled: draft-1
Heartbeat handler received: scheduler
Batch handler received 3 events: created, priced, published
```
