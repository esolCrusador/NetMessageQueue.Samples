# 06 — Session flush-on-persist

The session pattern production code uses: accumulate events during a unit of work, and flush from the **persist/commit callback** — so events are published atomically with the state change, and not at all when the unit of work aborts (clear the session instead of flushing).

This sample distills that shape without a database: a "persist" step between accumulation and flush on the commit path, and a validation failure + `ClearEvents(...)` on the abort path. The handler receives exactly one aggregated batch from the committed unit of work, and nothing from the aborted one.

## Run

From the repo root (starts its own RabbitMQ container; Docker required):

```bash
dotnet run --project samples/06-session-flush-on-persist/Sample06.csproj
```

## Expected output

```
Accumulated 2 events; persisting
Persisting unit of work
Flushing the session to RabbitMQ
Handler received batch: started, answered-q1
Accumulating 1 event in a new session
Validation failed; clearing the session instead of flushing
Nothing persisted and nothing published for the aborted unit of work
Handler still has 1 batch
```
