# 04 — Broadcast

`[Broadcast]` on a command handler gives every instance its own queue, so a command reaches **all** instances instead of just one (the default competing-consumption behavior). The per-instance queue suffix comes from `RabbitMQConfiguration.InstanceId` (random per process when unset — this sample sets explicit `instance-a` / `instance-b` ids).

This sample runs two instances (two DI providers) in one process against the same broker to show the fan-out: one published command, both instances handle it.

## Run

From the repo root (starts its own RabbitMQ container; Docker required):

```bash
dotnet run --project samples/04-broadcast/Sample04.csproj
```

## Expected output

```
Sending broadcast command RefreshPrice(ACME, 12.50) to RabbitMQ
Instance A handled RefreshPrice(ACME, 12.50)
Instance B handled RefreshPrice(ACME, 12.50)
```
