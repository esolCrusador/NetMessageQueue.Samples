# 01 — Minimal RabbitMQ

The smallest possible NetMessageQueue program against a real broker: send an event and a command, handle both. The sample starts its own RabbitMQ container (Testcontainers), so the only prerequisite is Docker.

What it shows:

- DI registration: `AddMessageQueue()` + `AddRabbitMq("RabbitMQ")` with the section bound from `IConfiguration`.
- Handler registration with `AddEventMessageHandler<T>()` / `AddCommandMessageHandler<T>()`.
- `SuppressContinuousPolling()` + manual pumping with `TryHandleNext()` (each attempt gets a short token — on RabbitMQ `TryHandleNext` only completes when a message was handled successfully).
- `IMessageConsumer.Initialize(...)` before pumping.

## Run

From the repo root:

```bash
dotnet run --project samples/01-minimal-rabbitmq/Sample01.csproj
```

Running with no arguments starts a throwaway RabbitMQ container, runs the demo, and removes the container. The samples test suite passes a shared fixture connection instead of starting a container per run.

## Expected output

```
Sending event OrderCreated(123) to RabbitMQ
Handler received event: OrderCreated(123)
Sending command PlaceOrder(123, qty=2) to RabbitMQ
Handler received command: PlaceOrder(123, qty=2)
```
