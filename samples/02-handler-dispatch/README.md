# 02 — Handler dispatch

How messages reach handlers on a real broker:

- **Events fan out** — every handler registered for the event type receives its own copy (each handler gets its own subscription queue).
- **Commands go to a single handler** — multiple instances of a command handler across processes are competing consumers sharing one queue (see sample 04 for the broadcast alternative, where every instance gets a copy).

One handler carries a `[Subscription(Name = "stock-audit")]` attribute, which pins the subscription/queue name instead of the service-derived default (`<topic>-<subscription>` for events).

## Run

From the repo root (starts its own RabbitMQ container; Docker required):

```bash
dotnet run --project samples/02-handler-dispatch/Sample02.csproj
```

## Expected output

```
Sending event StockReserved(SKU-1, qty=3) to RabbitMQ
Audit: StockReserved(SKU-1, qty=3)
Notification: StockReserved(SKU-1, qty=3)
Sending command ReserveStock(SKU-1, qty=3) to RabbitMQ
Reserved: ReserveStock(SKU-1, qty=3)
```
