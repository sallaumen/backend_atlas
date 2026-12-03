# Backend Atlas

An interactive Elixir lab for studying what happens to a message between publication and a durable business effect. Follow one event through a real Broadway consumer, inspect its database receipt, then replay its business ID to see whether the reservation count changes.

![Backend Atlas home and entry points to its messaging labs](docs/images/atlas-home.png)

[Start the simulator](#run-the-simulator) · [RabbitMQ lab](docs/broadway-rabbitmq.md) · [Kafka lab](docs/broadway-kafka.md) · [Test suite](qa/README.md)

## Choose an experiment

| What you want to find out | Where to start | What runs |
| --- | --- | --- |
| Why does a message come back after the consumer writes to the database? | [RabbitMQ delivery and ACK](docs/broadway-rabbitmq.md) | RabbitMQ, PostgreSQL and a dedicated Broadway consumer |
| Which offset can a consumer commit when one record is still pending? | [Kafka partitions and commits](docs/broadway-kafka.md) | Apache Kafka, PostgreSQL and a dedicated Broadway consumer |
| How does the same failure behave across five delivery models? | [Delivery semantics](docs/semantica.md) | An in-memory Elixir model of SNS + SQS, RabbitMQ, Kafka, MongoDB Change Streams and Redis Pub/Sub |
| Why does adding a reader sometimes leave throughput unchanged? | [Throughput and capacity](docs/vazao.md) | A virtual traffic source with configurable reader capacity, partitioning and fan-out |

The real labs accept local traffic and expose the broker’s own management interface. The simulator uses a virtual clock, so you can pause a delivery, change one assumption and replay the same sequence. Its throughput figures describe the model.

## Run the simulator

Install the Erlang/OTP and Elixir versions pinned in [.tool-versions](.tool-versions). The native dependency build requires CMake 3.16+ and a C/C++ toolchain. On macOS, the Xcode Command Line Tools provide the compiler.

From the repository root, run the following commands. If Hex and Rebar are already installed, start at `deps.get`.

```sh
bin/mix local.hex --force
bin/mix local.rebar --force
bin/mix deps.get
bin/mix phx.server
```

Open [Backend Atlas on localhost](http://127.0.0.1:4127). The simulator requires no external services. Phoenix serves the frontend assets directly. Set `PORT` to choose another local port.

![Throughput simulator with its shared traffic source and per-service measurements](docs/images/throughput-lab.png)

For a first experiment, open [the throughput bench](http://127.0.0.1:4127/labs/mensageria/capacidade). Offer 10 events per virtual second to a balanced two-partition stream and two readers capable of 2 events/s each. Four IDs finish and six remain pending after the first second. Set the source to zero and watch the readers drain the backlog. [Model assumptions](docs/vazao.md)

## Run a real broker

Install Docker with the Compose plugin and complete the dependency setup above. Choose one of the guides. Each starts its own infrastructure, publisher and Broadway consumer, and walks through a real reservation from publish to commit.

- **[RabbitMQ on port 4128](docs/broadway-rabbitmq.md)** — watch ready and unacknowledged deliveries, publisher confirms and rejected messages in RabbitMQ Management.
- **[Kafka on port 4129](docs/broadway-kafka.md)** — follow a keyed record to its partition, inspect the consumer group's progress in Kafbat UI and replay a business ID at a new offset.

In either study, publish the sample, replay the same IDs, then repair the invalid event. Ten initial publications produce **eight reservations**, one duplicate and one quarantined event. Replaying preserves the eight reservations. Correcting the invalid event produces **nine**. The page shows the actual consumer source and its recent batch receipts.

## Reproduce a duplicate in IEx

With the dependencies installed, run `iex -S mix` from the project root. This experiment uses the in-memory SQS model. The worker applies an effect, disconnects before acknowledgement, then receives the same business ID again after the visibility window.

```elixir
alias BackendAtlas.Messaging.Engine

commands = [
  {:publish, "order.created"}, :receive, :effect, :disconnect,
  :connect, :tick, :tick, :receive, :effect, :ack
]

commands
|> Enum.reduce(Engine.new(:sqs), fn command, state -> Engine.step(state, command) end)
|> Engine.view()
|> Map.take([:deliveries, :effects, :duplicates, :redeliveries])
# %{deliveries: 2, effects: 2, duplicates: 1, redeliveries: 1}
```

The real reservation lab takes a different business decision for a repeated ID. Its transaction has a unique key on `(source, event_id)`. An identical redelivery produces a duplicate receipt and leaves the SQL effect at one. [Read the transaction](lib/backend_atlas/ingestion/store.ex)

## Find your way around the code

| Area | Entry point |
| --- | --- |
| Virtual delivery, retention, acknowledgements and side effects | [Messaging engine](lib/backend_atlas/messaging/engine.ex) |
| Virtual throughput, per-tab clocks and distribution | [Capacity model](lib/backend_atlas/capacity/model.ex) · [Room process](lib/backend_atlas/capacity/room.ex) |
| Real consumers and broker-specific acknowledgements | [RabbitMQ consumer](lib/backend_atlas/ingestion/rabbitmq/consumer.ex) · [Kafka consumer](lib/backend_atlas/ingestion/kafka/consumer.ex) |
| Shared business contract, persistence and recovery | [Reservation study](docs/broadway.md) · [SQL schema](priv/ingestion/schema.sql) |
| Screens, routes and interaction patterns | [Phoenix router](lib/backend_atlas_web/router.ex) · [Interface design](DESIGN.md) |

## Study notes

Choose a topic and open the experiment beside its guide. The deeper interactive walkthroughs include Portuguese explanations.

| Topic | Guides |
| --- | --- |
| Delivery and recovery | [Delivery contracts](docs/semantica.md) · [Continuous traffic](docs/fluxo.md) · [Failure destinations](docs/destinos-de-falha.md) |
| Protocols | [RabbitMQ deliveries](docs/rabbitmq.md) · [RabbitMQ routing](docs/roteamento-rabbitmq.md) · [SQS receipts](docs/recibos-sqs.md) · [MongoDB change streams](docs/change-streams.md) |
| Capacity and ordering | [Throughput model](docs/vazao.md) · [Partition assignment](docs/distribuicao.md) · [Capacity acceptance example](docs/plano-vazao.md) |
| Guided experiments | [Protocol comparisons](docs/protocolos-ao-vivo.md) · [Study walkthroughs](docs/rodada-de-estudo.md) · [Per-tab state](docs/conexao-da-aba.md) |
| Engineering notes | [Workbench review](docs/revisao-da-mesa.md) · [Validation record](docs/validacao.md) · [Browser tests](qa/README.md) |

## Verify a change

```sh
bin/mix quality
```

This checks formatting, compiles with warnings as errors, runs ExUnit, applies strict Credo checks and runs Dialyzer. The first run builds its PLTs. The [browser suite](qa/README.md) exercises Chromium and WebKit, including narrow screens. The [real-broker failure tests](docs/broadway.md#exercise-the-commit-boundary) hold a SQL lock and terminate a worker VM between database commit and acknowledgement.

## License

The project is distributed under the [MIT License](LICENSE). The bundled Atkinson Hyperlegible Next font has its own [SIL Open Font License](priv/static/assets/fonts/OFL.txt).
