# NetMessageQueue.Samples — agent notes

Runnable samples for the NetMessageQueue library (sibling repo: `D:\Public\MessageQueue`).

## Current phase

Samples reference the published NuGet packages, pinned to an exact version:
`NetMessageQueue.RabbitMQ` 2.2.7 for the samples, `NetMessageQueue.Testing`
2.2.7 for the tests project (Testing depends on the bundle, so all assemblies
flow transitively). **Publish first, then bump**: never commit a samples change
that references a version not yet on nuget.org — versioning and history are
owned by the library repo, and a published version can never be replaced, only
unlisted. This repo builds standalone; no sibling clone of the library is
needed.

Published packages are exactly two: `NetMessageQueue.RabbitMQ` (bundle containing
the Abstractions, Core and RabbitMQ assemblies) and `NetMessageQueue.Testing`
(depends on the bundle). The Azure Service Bus provider is published since 2.2.5 as `NetMessageQueue.AzureServiceBus` (the samples don't use it yet).

## Commands

- Build everything: `dotnet build samples.slnx -c Release`
- Run fast tests (testing fake, no Docker):
  `dotnet test tests\MessageQueue.Samples.Tests\MessageQueue.Samples.Tests.csproj -c Release --filter "Category=Fast"`
- Run all sample tests (Slow tier, includes Testcontainers RabbitMQ):
  `dotnet test tests\MessageQueue.Samples.Tests\MessageQueue.Samples.Tests.csproj -c Release --filter "Category=Slow"`
- Run one sample: `dotnet run --project samples\01-minimal-rabbitmq\Sample01.csproj`

## Sample contract

- Each sample is a self-contained net10.0 console (`SampleNN.csproj` + `Program.cs` + `README.md`).
- `public static Task<int> Main(string[] args)`; running with no arguments executes the whole demo and never blocks on input. Sample 08 (ASP.NET Core) is the exception: no arguments hosts the shop and serves until Ctrl+C; `--demo` runs the scripted demo and exits. Its `RunDemo` still returns the tested lines.
- Demo logic lives in `RunDemo(RabbitMqConnectionInfo? connection = null)` returning `IReadOnlyList<string>` lines; `Main` prints them. Tests assert these lines exactly — keep output deterministic (collect per-handler lines in sinks and assemble in a fixed order; publish one step at a time and confirm each expected delivery with `(await consumer.TryHandleNext()) == true` before publishing the next message — one drain per subscription queue, never timing-based pumping).
- Standalone runs (`connection == null`) start their own RabbitMQ container via Testcontainers and parse the connection string for host/port — do not use `container.Hostname` directly (unresolvable on Windows Docker Desktop).
- Handlers record into `List<string>` sinks or an `Action<string>` registered in DI.

## Notes

- Do not use host ports 5672/15672 from local Docker — Testcontainers picks free ports.
- RabbitMQ redelivery semantics differ from the fake/Azure: whole message redelivered after `AckTimeout` (all handlers re-run), dead-lettered after `MaxDeliveryCount`.
