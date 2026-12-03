# How a reservation becomes durable

Each implementation has its own startup command, publisher, Broadway consumer and acknowledgement policy. Pick an entry point before opening the transport code.

- [RabbitMQ reservations](broadway-rabbitmq.md)
- [Kafka reservations](broadway-kafka.md)

## Event contract

A publisher sends a versioned JSON envelope. The wire fields use Portuguese domain terms. In this example, event `demo-7` requests two units for order `order-42`.

```json
{"v":1,"tipo":"reserva.criada","id":"demo-7","pedido":"order-42","unidades":2}
```

The [decoder](../lib/backend_atlas/ingestion/reservation.ex) accepts positive integer quantities up to 100, identifiers up to 96 ASCII characters matching its identifier grammar, and payloads up to 16 KiB. It returns an Elixir value that can be examined without starting a worker.

```elixir
alias BackendAtlas.Ingestion.{Processor, Reservation}

body = ~s({"v":1,"tipo":"reserva.criada","id":"demo-7","pedido":"order-42","unidades":2})
{^body, {:valid, %{id: "demo-7", order: "order-42", units: 2}}} =
  Processor.prepare(body, &Reservation.decode/1)
```

[Processor](../lib/backend_atlas/ingestion/processor.ex) collects one decision per entry, passes the batch and its diagnostic context to a writer, and returns durable outcomes in input order. Each consumer translates those outcomes into its own settlement protocol.

## Business identity and delivery identity

| What the store sees | Outcome | Durable evidence |
| --- | --- | --- |
| New valid event ID for a source | `:applied` | A row in `atlas_reservations` |
| Same source, ID, order and units | `:duplicate` | The existing reservation and a duplicate count in the batch receipt |
| Same source and ID, different order or units | `{:rejected, :event_id_conflict}` | A quarantine record and the original reservation |
| Malformed or invalid event | `{:rejected, reason}` | The reason, delivery key, byte count, SHA-256 digest and up to 16 KiB of the body |

The [store](../lib/backend_atlas/ingestion/store.ex) inserts the effects, rejections and receipt in one PostgreSQL transaction. A unique key scopes business identity to `(source, event_id)`. Quarantine uses `(source, delivery_key, reason)` so the durable evidence follows the rejected delivery. The panel's reservation count belongs to the current order. The recent batch and quarantine lists belong to the selected source across orders. [SQL schema](../priv/ingestion/schema.sql)

A batch can commit immediately before its worker exits. When the delivery comes back, its business identity guards the previously committed SQL effect. An external effect such as charging a card requires a separate design. One option is to record an outbox entry in the same transaction and carry an idempotency key to the destination.

## Observe a batch

The worker terminal emits `ingestion.batch_committed` with the trigger, batch size, elapsed milliseconds and outcome counts. `ingestion.quarantined` identifies the rejected delivery and the reason. The [retry loop](../lib/backend_atlas/ingestion/retry.ex) keeps a batch pending while storage is unavailable. It uses exponential backoff with jitter, capped at five seconds. A sustained SQL error needs investigation even while the worker continues retrying.

The Telemetry events `[:backend_atlas, :ingestion, :batch]` and `[:backend_atlas, :ingestion, :retry]` expose batch outcomes, duration and retry delays to an observer. Group metrics by low-cardinality fields such as source and reason. Keep delivery identifiers in logs.

## Exercise the commit boundary

For a single implementation, use the isolation test at the end of its guide. For the combined failure suite, stop any Atlas worker processes first. The suite needs exclusive use of the local study queues and consumer group and starts its own workers.

```sh
bin/brokers up all
ATLAS_BROADWAY=all bin/mix run qa/broadway.exs
```

The [integration suite](../qa/broadway.exs) publishes duplicates and conflicting IDs, holds a SQL lock, observes pending deliveries and then releases it. Its [crash fixture](../qa/broadway_crash.exs) exits a disposable BEAM VM after the SQL commit and before settlement. The restarted worker must recover and preserve one business effect. To stop the lab containers while retaining the data volumes, run `bin/brokers stop`.
