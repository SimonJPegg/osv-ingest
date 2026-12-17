# messaging

The Kafka and Avro plumbing that `ingestion` and `stages` share. It's a plain package with no models and no app config. It reads Django settings and imports neither app, so neither side depends on the other.

## Publishing a message

`produce()` queues, `DeliveryTracker` waits for Kafka's answer. 

```mermaid
sequenceDiagram
    participant S as Stage or job
    participant F as send_and_flush
    participant T as DeliveryTracker
    participant P as Producer

    S->>F: Outbound messages
    F->>T: delivery_tracker()
    loop each message
        F->>P: produce(topic, key, value, on_delivery)
    end
    F->>P: flush()
    P-->>T: on_delivery(error or none), once per message
    P-->>F: how many are still queued
    F->>T: report(still queued)
    T-->>S: DeliveryReport
    Note over S: commit input offsets only if failed = 0 and undelivered = 0
```

An `Outbound` is one encoded message: topic, key and value. A batch can span topics and we write in one flush.

`delivery_tracker()` creates a counter and an error list inside the function and returns a `DeliveryTracker`. A frozen model with two closures that share them. `on_delivery` is passed to every `produce()` call. `report` reads what the callback saw and returns a frozen `DeliveryReport`.

`flush()` returns the count of messages still queued when it times out. No callback ever fires for those, so `report()` takes that count as an argument.

`publish_records` does the same for the fetch jobs and returns a `PublishOutcome`. It wraps the `DeliveryReport` and adds how many records were fetched and the newest `modified`. `complete_run` in `ingestion` sets the run's cursor from it, and only when the outcome is complete.

## Errors

| Error | Category | What happens |
|---|---|---|
| `MessageSerialisationError`, `MessageDeserialisationError` | `RecordError` | The record is dead-lettered |
| `PublishIncompleteError`, `MissingMessagePositionError` | `InfrastructureError` | The stage stops and the batch replays |
| `SchemaNotFoundError` | `StateError` | Your problem|

