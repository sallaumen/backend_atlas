# Backend Atlas

[![Build and real-broker tests](https://github.com/sallaumen/backend_atlas/actions/workflows/quality.yml/badge.svg?branch=main)](https://github.com/sallaumen/backend_atlas/actions/workflows/quality.yml)
[![Elixir and Erlang/OTP](https://img.shields.io/badge/Elixir-OTP-574461?logo=elixir&logoColor=white)](.tool-versions)
[![Broadway with RabbitMQ](https://img.shields.io/badge/Broadway-RabbitMQ-B4460F?logo=rabbitmq&logoColor=white)](lib/backend_atlas/ingestion/rabbitmq/consumer.ex)
[![Broadway with Kafka](https://img.shields.io/badge/Broadway-Kafka-283D4B)](lib/backend_atlas/ingestion/kafka/consumer.ex)
[![Docker Compose](https://img.shields.io/badge/Docker-Compose-18669B?logo=docker&logoColor=white)](compose.yaml)
[![MIT License](https://img.shields.io/badge/License-MIT-38524a)](LICENSE)

What happens when a consumer writes to PostgreSQL and crashes before acknowledging the message? Backend Atlas lets you publish, interrupt and replay real deliveries in Elixir. A separate throughput simulator lets you vary partitions, readers and broker capacity and see where the backlog forms.

[Local setup](#local-setup) · [RabbitMQ lab](#rabbitmq-lab) · [Kafka lab](#kafka-lab) · [Throughput lab](#throughput-lab) · [Code map](#code-map)

## Broker Labs

The **manual delivery bench** sends the same order ID to both brokers. In this capture, RabbitMQ has delivered the order again and is waiting for an ACK. Kafka has returned the record while the group's next offset still points to it. You can decide when each consumer makes progress.

[![Manual bench showing the same order redelivered on RabbitMQ and read without committing on Kafka](docs/images/broker-delivery-bench.png)](lib/backend_atlas_web/live/broker_live.ex)

[Read the RabbitMQ receive and ACK code](lib/backend_atlas/brokers/rabbit.ex) · [Read the Kafka group consumer](lib/backend_atlas/brokers/kafka_consumer.ex) · [Run this bench](#manual-delivery-bench)

## Local setup

**Docker runs the infrastructure. Elixir runs the application on your machine.** Compose starts PostgreSQL and the broker you select. The setup script waits for healthy containers, applies the SQL schema and declares the queues or topics. Phoenix serves the UI, and the Broadway worker writes each batch to PostgreSQL. The terminals and broker consoles all connect to localhost. [Setup script](bin/brokers) · [Compose services](compose.yaml) · [SQL schema](priv/ingestion/schema.sql)

1. Install **Elixir 1.20.5 on Erlang/OTP 29.1.3**, CMake 3.16+ and a C/C++ compiler. The pinned versions are in the repository. [Elixir installation](https://elixir-lang.org/install.html) · [Version file](.tool-versions)
2. For a real broker lab, start Docker Engine or Docker Desktop. Run `docker compose version` and check for **2.20.3 or later** so Compose can load the broker-specific files. The virtual throughput lab runs with Elixir alone. [Docker installation](https://docs.docker.com/get-started/get-docker/) · [Compose include](https://docs.docker.com/compose/how-tos/multiple-compose-files/include/)
3. Clone the repository and install its dependencies once.

```sh
git clone https://github.com/sallaumen/backend_atlas.git
cd backend_atlas
bin/mix local.hex --force
bin/mix local.rebar --force
bin/mix deps.get --check-locked
```

Choose a lab below. Run its commands from the repository root and leave the Phoenix terminal open while using the local links.

### RabbitMQ lab

```sh
bin/brokers up rabbitmq
bin/brokers workers rabbitmq
```

Open the consumer on port **4128**. **Publish 10 deliveries** produces eight reservations, one duplicate and one rejected event. Inspect `atlas.reservas.erros` in RabbitMQ Management to find the rejected delivery. The default local login is `atlas` / `atlas-local`. [Open the local lab](http://127.0.0.1:4128/labs/mensageria/brokers/broadway/rabbitmq) · [Open RabbitMQ Management](http://127.0.0.1:15672/#/queues/atlas/atlas.reservas.erros)

**Follow the delivery in Elixir** · [Publisher](lib/backend_atlas/ingestion/rabbitmq/publisher.ex) → [Broadway consumer and ACK policy](lib/backend_atlas/ingestion/rabbitmq/consumer.ex) → [Database transaction](lib/backend_atlas/ingestion/store.ex)

<details>
<summary>See the RabbitMQ consumer and its batch receipts</summary>

[![RabbitMQ Broadway worker showing eight committed reservations and its batch receipts](docs/images/rabbitmq-study.png)](lib/backend_atlas/ingestion/rabbitmq/consumer.ex)

[Walk through prefetch, confirms and dead-lettering](docs/broadway-rabbitmq.md)

</details>

### Kafka lab

```sh
bin/brokers up kafka
bin/brokers workers kafka
```

Open the consumer on port **4129**. After **Publish 10 deliveries**, choose **Replay IDs**. The log gains new offsets and the reservation count stays at eight. Choose **Repair & resend** to reach nine. Inspect the group `atlas-reservas-v1` in Kafbat UI, or run `bin/brokers progress` in a second terminal. [Open the local lab](http://127.0.0.1:4129/labs/mensageria/brokers/broadway/kafka) · [Open the consumer group](http://127.0.0.1:18080/ui/clusters/atlas/consumer-groups/atlas-reservas-v1)

**Follow the record in Elixir** · [Keyed publisher](lib/backend_atlas/ingestion/kafka/publisher.ex) → [Broadway consumer](lib/backend_atlas/ingestion/kafka/consumer.ex) → [Offset acknowledger](lib/backend_atlas/ingestion/kafka/acknowledger.ex)

<details>
<summary>See the Kafka consumer and its per-partition batch receipts</summary>

[![Kafka Broadway worker showing eight committed reservations and the partition on each receipt](docs/images/kafka-study.png)](lib/backend_atlas/ingestion/kafka/consumer.ex)

[Walk through partitioning, commits and replay](docs/broadway-kafka.md)

</details>

### Manual delivery bench

To reproduce the opening screenshot, start both brokers and the web application. This bench uses its own order queue, topic and consumer group. You control consumption from the browser.

```sh
bin/brokers up all
bin/mix phx.server
```

Publish an order, receive it on RabbitMQ, close its channel without an ACK and receive it again. On Kafka, read without committing and inspect the offset. [Open the manual bench on port 4127](http://127.0.0.1:4127/labs/mensageria/brokers) · [Read the LiveView](lib/backend_atlas_web/live/broker_live.ex)

**Stopping a lab.** Stop the Phoenix process with Ctrl+C. Use `bin/brokers status` to inspect the containers and `bin/brokers stop` to stop all Atlas containers. Their named volumes retain the broker and database data. For an occupied Phoenix port, set `PORT` on the server command and open the same path on that port.

## Throughput lab

**Why can a group with three brokers and four readers fall behind?** In this virtual experiment, 12 one-KiB records arrive per second across four partitions. B1 leads two partitions, receives six records and can serve four. B2 and B3 serve three each. The group reads ten records per second while two accumulate on B1's partitions.

[![Throughput simulator mapping four Kafka partitions to three brokers and four readers](docs/images/throughput-topology.png)](lib/backend_atlas_web/live/capacity_wiring.ex)

[See the observed per-broker rates](docs/images/throughput-brokers.png) · [Read the fetch allocation](lib/backend_atlas/capacity/kafka_fetch.ex) · [Read the experiment configuration](lib/backend_atlas/capacity/recipes.ex)

### Run the simulator

After the dependency setup, start Phoenix with `bin/mix phx.server`. Open the three-broker experiment and change the broker count or key distribution. The figures are records per **virtual second**. The home page also links to simulations of RabbitMQ, SNS + SQS, MongoDB Change Streams and Redis Pub/Sub. The interactive walkthroughs include Portuguese explanations. [Open the throughput experiment on port 4127](http://127.0.0.1:4127/labs/mensageria/capacidade?servico=kafka&ensaio=tres-brokers#cap-kafka-map) · [Throughput guide](docs/vazao.md)

## Code map

| Question | Open the implementation |
| --- | --- |
| Which events are valid, and how is a batch processed? | [Reservation decoder](lib/backend_atlas/ingestion/reservation.ex) · [Batch processor](lib/backend_atlas/ingestion/processor.ex) |
| What protects the business effect during redelivery? | [Transactional store](lib/backend_atlas/ingestion/store.ex) · [Schema and uniqueness constraints](priv/ingestion/schema.sql) |
| What happens while storage is unavailable? | [Storage retry](lib/backend_atlas/ingestion/retry.ex) · [Commit-boundary experiments](docs/broadway.md#exercise-the-commit-boundary) |
| How are throughput, time and virtual deliveries modeled? | [Capacity model](lib/backend_atlas/capacity/model.ex) · [Room clock](lib/backend_atlas/capacity/room.ex) · [Messaging engine](lib/backend_atlas/messaging/engine.ex) |
| Where are the web entry points? | [Phoenix routes](lib/backend_atlas_web/router.ex) · [Interface design](DESIGN.md) |

## Verify a change

```sh
bin/mix quality
```

The quality task checks formatting, compilation, ExUnit, Credo and Dialyzer. GitHub Actions also starts each broker and exercises its consumer in isolation. [Workflow](.github/workflows/quality.yml) · [Browser and integration tests](qa/README.md)

<details>
<summary>Reproduce a duplicate in IEx</summary>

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

</details>

<details>
<summary>Browse the study guides</summary>

| Topic | Guides |
| --- | --- |
| Delivery and recovery | [Delivery contracts](docs/semantica.md) · [Continuous traffic](docs/fluxo.md) · [Failure destinations](docs/destinos-de-falha.md) |
| Protocols | [RabbitMQ deliveries](docs/rabbitmq.md) · [RabbitMQ routing](docs/roteamento-rabbitmq.md) · [SQS receipts](docs/recibos-sqs.md) · [MongoDB change streams](docs/change-streams.md) |
| Capacity and ordering | [Throughput model](docs/vazao.md) · [Partition assignment](docs/distribuicao.md) · [Capacity acceptance example](docs/plano-vazao.md) |
| Guided experiments | [Protocol comparisons](docs/protocolos-ao-vivo.md) · [Study walkthroughs](docs/rodada-de-estudo.md) · [Per-tab state](docs/conexao-da-aba.md) |
| Engineering notes | [Workbench review](docs/revisao-da-mesa.md) · [Validation record](docs/validacao.md) · [Browser tests](qa/README.md) |

</details>

## License

[MIT](LICENSE). The bundled Atkinson Hyperlegible Next font has its own [SIL Open Font License](priv/static/assets/fonts/OFL.txt).
