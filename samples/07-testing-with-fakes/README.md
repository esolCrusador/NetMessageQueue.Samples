# 07 — Testing with fakes

The sample itself is a minimal RabbitMQ program (like sample 01) so the handler can be shown in its natural habitat. The point of this sample is the companion test in the samples test project:

- `tests/MessageQueue.Samples.Tests` references the **`NetMessageQueue.Testing`** package.
- The `Sample07_FakeTest` fact drives this sample's exact `OrderCreatedHandler` through the in-memory `FakeMessageQueue` — no broker, no Docker — and asserts the handled output.
- The `Sample07_RabbitMq` fact runs the same handler against a real broker container.

Use `FakeMessageQueue` (or `AddFakeMessageQueue()` in DI) to unit-test handlers and consumer logic; use Testcontainers when you need broker-level behavior (topology, redelivery, dead letters).

## Run

From the repo root (starts its own RabbitMQ container; Docker required):

```bash
dotnet run --project samples/07-testing-with-fakes/Sample07.csproj
```

## Expected output

```
Sending event OrderCreated(123) to RabbitMQ
Handler received event: OrderCreated(123)
```

## Run the fake-based test

```bash
dotnet test tests/MessageQueue.Samples.Tests/MessageQueue.Samples.Tests.csproj -c Release --filter "FullyQualifiedName~Sample07_FakeTest"
```
