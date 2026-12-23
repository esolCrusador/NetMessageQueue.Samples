# MessageQueue.Samples — agent notes

Runnable samples for the NetMessageQueue library (sibling repo: `D:\Public\MessageQueue`).

## Current phase

Samples reference the library by **ProjectReference** to the sibling repo
(`..\..\..\MessageQueue\NetMessageQueue.<X>\...`): the RabbitMQ bundle sources
(Abstractions + Core + RabbitMQ projects) for the samples, plus
`NetMessageQueue.Testing` for the tests project. They switch to pinned NuGet
`PackageReference` (`NetMessageQueue.RabbitMQ` 2.2.1 for samples,
`NetMessageQueue.Testing` 2.2.1 for tests) only after the library is published —
never commit a samples version that is not published yet. The library repo owns
history and versioning.

Published packages are exactly two: `NetMessageQueue.RabbitMQ` (bundle containing
the Abstractions, Core and RabbitMQ assemblies) and `NetMessageQueue.Testing`
(depends on the bundle). The Azure Service Bus provider is source-only in 2.2.1.

## Commands

- Build everything: `dotnet build samples.slnx -c Release`
- Run all sample tests (Slow tier, includes Testcontainers RabbitMQ):
  `dotnet test tests\MessageQueue.Samples.Tests\MessageQueue.Samples.Tests.csproj -c Release --filter "Category=Slow"`
- Run one sample: `dotnet run --project samples\01-minimal-rabbitmq\Sample01.csproj`

## Sample contract

- Each sample is a self-contained net10.0 console (`SampleNN.csproj` + `Program.cs` + `README.md`).
- `public static Task<int> Main(string[] args)`; running with no arguments executes the whole demo and never blocks on input.
- Demo logic lives in `RunDemo(RabbitMqConnectionInfo? connection = null)` returning `IReadOnlyList<string>` lines; `Main` prints them. Tests assert these lines exactly — keep output deterministic (collect per-handler lines in sinks and assemble in a fixed order; pump with short per-attempt `TryHandleNext` tokens until handler flags are set).
- Standalone runs (`connection == null`) start their own RabbitMQ container via Testcontainers and parse the connection string for host/port — do not use `container.Hostname` directly (unresolvable on Windows Docker Desktop).
- Handlers record into `List<string>` sinks or an `Action<string>` registered in DI.

## Notes

- Do not use host ports 5672/15672 from local Docker — Testcontainers picks free ports.
- RabbitMQ redelivery semantics differ from the fake/Azure: whole message redelivered after `AckTimeout` (all handlers re-run), dead-lettered after `MaxDeliveryCount`.
