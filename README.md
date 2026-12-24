# NetMessageQueue.Samples

Runnable samples for [NetMessageQueue](https://github.com/esolCrusador/NetMessageQueue) — a .NET messaging library (events, commands, broadcast, aggregated-event sessions) with a RabbitMQ provider and an in-memory testing fake.

Every sample is a self-contained program: running it with no arguments executes the whole demo and prints its output (sample 08 instead hosts a web shop and serves until Ctrl+C; `--demo` runs its scripted flow). Broker-backed samples start their own RabbitMQ container via Testcontainers, so the only prerequisites are the .NET 10 SDK and Docker.

> **Current state:** samples reference the published NuGet packages pinned to version 2.2.5 (`NetMessageQueue.RabbitMQ` for the samples, `NetMessageQueue.Testing` additionally for the tests project), so this repo builds standalone. Library changes are made and published in the [library repo](https://github.com/esolCrusador/NetMessageQueue) first; this repo then bumps the pinned version.

## Samples

| Sample | What it shows |
|---|---|
| [01-minimal-rabbitmq](samples/01-minimal-rabbitmq) | Send/handle an event and a command on a real broker |
| [02-handler-dispatch](samples/02-handler-dispatch) | Event fan-out to multiple handlers vs single-handler commands, `[Subscription]` naming |
| [03-failure-retry-deadletter](samples/03-failure-retry-deadletter) | Handler failure, redelivery after `AckTimeout`, dead-lettering |
| [04-broadcast](samples/04-broadcast) | `[Broadcast]` commands reaching every instance |
| [05-aggregated-session](samples/05-aggregated-session) | `IMessageQueueSession`: accumulate, aggregate, flush once |
| [06-session-flush-on-persist](samples/06-session-flush-on-persist) | Flush-on-commit: publish atomically with persistence, nothing on abort |
| [07-testing-with-fakes](samples/07-testing-with-fakes) | Testing the same handler through the in-memory fake (`NetMessageQueue.Testing`) |
| [08-webshop-reporting](samples/08-webshop-reporting) | ASP.NET Core shop: orders publish events, a reporting service aggregates them with a session into a report |

Each sample folder has its own README with the expected output.

## Run all samples

```bash
dotnet run --project samples/01-minimal-rabbitmq/Sample01.csproj
dotnet run --project samples/02-handler-dispatch/Sample02.csproj
# ... and so on
```

## Run the tests

```bash
dotnet test tests/MessageQueue.Samples.Tests/MessageQueue.Samples.Tests.csproj -c Release --filter "Category=Fast"
dotnet test tests/MessageQueue.Samples.Tests/MessageQueue.Samples.Tests.csproj -c Release --filter "Category=Slow"
```

The Slow tests run every sample against a shared RabbitMQ container and assert the exact output lines; the Fast tests exercise samples 01, 02, 05, 06 and 07 against the in-memory testing fake, no broker needed.

## License

Apache-2.0 — see [LICENSE](LICENSE). Created by Boris Sotsky ([esolCrusador](https://github.com/esolCrusador)).
