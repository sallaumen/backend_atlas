# Testing Backend Atlas

The default Playwright suite drives the simulator through a real browser. Broker integration tests are opt-in and use the local Docker services. Run the commands below from the repository root unless a command changes directories.

## Browser regression suite

Start Phoenix in one terminal.

```sh
bin/mix deps.get
bin/mix phx.server
```

In a second terminal, install the test dependencies and the two browser engines. Use Node.js 20 or later.

```sh
cd qa
npm ci
npm run browsers
npm test
```

The default origin is `http://127.0.0.1:4127`. Set `ATLAS_URL` when using another port. On Linux, `npx playwright install --with-deps chromium webkit` can install the system dependencies alongside the browsers.

Chromium and WebKit run serially. Each test gets an independent browser context. Navigating or reloading inside a test preserves the same tab and its virtual clock. The controls in the simulator use Portuguese teaching labels, which also appear in some test names.

| Area | What the browser verifies |
| --- | --- |
| Throughput | A producer offering 10 IDs/s and two readers serving 2/s each add six pending IDs/s under balanced routing. Cases also cover zero arrivals, 100 arrivals/s, copies under fan-out and leader distribution. |
| Bursts and draining | Kafka accepts 40 records in the first burst, reads four and retains 36. At four reads/s, the model takes nine more virtual seconds to drain. Stopping arrivals preserves the reader settings and clock. |
| Tab continuity | Pausing, switching rooms, reloading and resuming preserve counts. The embedded handbook monitor controls the same room. |
| Failure handling | Reader disconnects, dead lettering, handler repair and delayed confirmation with seed 28 produce distinct traces. |
| Distribution and A/B | Tests inspect a duplicated effect, per-key partition and offset, independent groups and shared-group assignment. The service benches cover AMQP channels, Redis subscribers, MongoDB cursors and SQS receipts. |
| Navigation and accessibility | Keyboard navigation retains the selected experiment. A narrow viewport exposes the selected service and its ID trace. Other cases check horizontal overflow, ultrawide layout, focus, reduced motion and primary control size. |

List cases with `npm test -- --list`. To run one area or inspect a failure, use the commands below from `qa/`. The runner writes a trace only on failure. Supply the path printed in its report.

```sh
npm test -- redis.spec.js --project=Chromium
npm test -- --grep 'retransmitir' --project=WebKit
npx playwright show-trace path/to/trace.zip
```

## Broadway integrations

Start both broker services from the repository root. Run each worker in its own terminal.

```sh
bin/brokers up all
bin/brokers workers rabbitmq
```

```sh
bin/brokers workers kafka
```

From `qa/`, point each study at its own Phoenix instance.

```sh
ATLAS_BROADWAY_QA=1 \
ATLAS_RABBITMQ_URL=http://127.0.0.1:4128 \
ATLAS_KAFKA_URL=http://127.0.0.1:4129 \
npm test -- broadway.spec.js
```

Each study publishes its sample, repeats it, repairs the rejected event and reloads the durable receipt. The same run ID on the other host must show zero effects. The tests also check that the mobile source panel shows the selected Broadway adapter. To run both pipelines in a single Phoenix process for QA, use `bin/brokers workers all` and set only `ATLAS_BROADWAY_QA=1 ATLAS_URL=http://127.0.0.1:4128`.

The [combined failure suite](../docs/broadway.md#exercise-the-commit-boundary) takes an SQL lock and stops a disposable worker VM after the database commit. It needs exclusive use of the study queue and consumer group. The [RabbitMQ guide](../docs/broadway-rabbitmq.md) and [Kafka guide](../docs/broadway-kafka.md) also include a single-worker integration test.

## Manual broker bench

Start the real services with `bin/brokers up all` and open Phoenix. Use the lab queue and consumer group with no pending deliveries or lag. The suite publishes its own order, observes an unacknowledged delivery in RabbitMQ Management and verifies redelivery. In Kafka it observes a committed offset and replays the same record.

```sh
cd qa
ATLAS_BROKER_QA=1 ATLAS_URL=http://127.0.0.1:4128 npm test -- brokers.spec.js
```

Use the origin of your running Phoenix process. The default simulator uses port 4127 and the RabbitMQ worker uses 4128. When the runner lives in a container, supply a reachable RabbitMQ Management origin in `ATLAS_RABBIT_HTTP`. Set `ATLAS_RABBIT_PASSWORD` if you changed the local demo password.

## Longer runs

From the repository root, advance the model by 7,200 virtual seconds and check conservation of messages, bounded history and dead-letter counts. This runs without Phoenix or Docker.

```sh
bin/mix run --no-start qa/carga_virtual.exs
```

From `qa/`, run a live Chromium tab against Phoenix for a chosen duration. It samples every 45 seconds, changes room every five minutes and compares the virtual clock with the number of IDs published at 10/s. Each observation is written as a JSON line.

```sh
ATLAS_URL=http://127.0.0.1:4127 ATLAS_SOAK_MINUTES=120 node soak.mjs
```
