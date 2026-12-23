# 03 — Failure, retry, and dead letters

What happens when a handler throws, on RabbitMQ:

- The failed message is **republished to the same queue** with an incremented `x-redelivery-count` header, after a delay equal to the remaining `AckTimeout` (30s by default — this sample sets `AckTimeout` to 1s so the retry is quick).
- The **whole message is redelivered**, so *all* handlers for the type run again — including ones that already succeeded (the Azure provider and the testing fake instead retry only the handlers that failed). Handlers must therefore be idempotent.
- After `MaxDeliveryCount` attempts (20 by default) the message is published to a dead-letter queue (`<subscription>-deadletter`) instead of being republished. Broadcast messages are dropped after the final attempt.
- `TryHandleNext()` only completes successfully when a message was handled without faults; a failed delivery burns that call's token, hence the short per-attempt tokens in the pump helper.

Republish dead-lettered messages verbatim with `RepublishErrorQueues(filter, cancellationToken)` on the RabbitMQ queue (see the library README).

## Run

From the repo root (starts its own RabbitMQ container; Docker required):

```bash
dotnet run --project samples/03-failure-retry-deadletter/Sample03.csproj
```

## Expected output

```
Sending event PaymentProcessed(pay-1) to RabbitMQ
Recording handler saw PaymentProcessed(pay-1)
Flaky handler failed on attempt 1; message will be redelivered
Recording handler saw PaymentProcessed(pay-1)
Flaky handler processed PaymentProcessed(pay-1) on attempt 2
On redelivery all handlers ran again: RabbitMQ republishes the whole message
```
