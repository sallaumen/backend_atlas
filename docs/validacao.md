# Validation notes for the messaging simulator

This is the historical acceptance record for the simulated labs. Counts below belong to the indicated development runs. For commands and prerequisites, including the separate suites that exercise real RabbitMQ, Kafka and PostgreSQL, use the [QA guide](../qa/README.md).

## Integrated simulator run, December 2–3, 2026

| Check | Result recorded in that run |
| --- | --- |
| Domain and code quality | `bin/mix quality` passed formatting, compilation with warnings as errors, 196 ExUnit tests, strict Credo and Dialyzer. |
| Phoenix browser journeys | A separate Phoenix instance started from an extracted source package on its own port and with independent state. 106 Playwright cases passed across Chromium and WebKit, one worker at a time. After a FIFO anchor adjustment, six targeted cases passed on a fresh extraction. |
| Accelerated load | 7,200 virtual seconds at 100 IDs/s produced 720,000 IDs. Count conservation was checked for every closed window during reader and broker outages. [Load script](../qa/carga_virtual.exs) |
| Responsive layout | WebKit opened seven pages at 320, 390, 731, 768, 920, 1024, 1440 and 3440 px. All 56 page/width pairs completed without document-level horizontal overflow or page errors. |
| Automated accessibility | Axe examined seven pages at 390 and 1366 px and six open instruments. It reported no violations of the rules checked in that pass. Keyboard navigation at 320 px and clearance below the fixed transport controls were also inspected. |
| Direct experiment links | WebKit opened 15 recipes at 390, 990 and 1366 px. All target instruments were visible at their anchors. Both browsers reproduced RabbitMQ N1 failure and FIFO redelivery of M001 from the initial recipe state. |

The source runs used the dependencies from `mix.lock`. Input rates and resource costs in simulation are model parameters. [Experiment log](rodada-de-estudo.md)

## Layout and navigation checks

Older review passes exercised running traffic, a paused source and recorded frames in guided A/B. In WebKit, the seven-page matrix covered the eight widths above. At 3440 px the instrument occupied a centered 1392 px. At 990 × 1069 the service chart began around 443 px below the top beside the matrix. At 959 px and narrower, service selection moved focus to the inspector with a route back to the matrix. [Design notes](../DESIGN.md)

- After 757 windows one Kafka run had 4,542 pending IDs. Their balance grew by 138 from the first to the last of 24 samples. Another draining run showed −92 and a plateau showed zero. Changing chart scale preserved the measurements.
- Two independent SQS subscribers each received all IDs. Two competing readers of a shared queue recorded 50% each in the selected schedule. Two consumers in a single-partition Kafka group read 100% and 0%.
- An earlier Chromium Axe pass covered seven pages at 390 and 1440 px with reduced motion enabled. It reported no violations under the A/AA rules exercised. Keyboard paths included rooms, scale, service, partitions and a single-ID trace.
- LiveView navigation preserved document identity and source counts while switching from A/B to guide and notebook with the source paused. The offline notebook loaded its local font and used local-port lab links without JavaScript errors.
- This earlier layout pass recorded 30 browser cases and a quality run of 73 ExUnit tests. These are historical counts from a different revision.

## Runtime used for the recorded results

The simulator ran on Apple Silicon, bound to loopback HTTP, with a LiveView WebSocket connection. The runtime was Elixir 1.20.5 and Erlang/OTP 29.1.3. Dependencies included Phoenix 1.8.17, LiveView 1.2.15 and Bandit 1.15.0. [Elixir documentation](https://elixir-lang.org/docs/) · [OTP release](https://www.erlang.org/patches/otp-29.1.3) · [Phoenix releases](https://hex.pm/packages/phoenix/versions) · [LiveView releases](https://hex.pm/packages/phoenix_live_view/versions)

## Burst and drain regression

An earlier run checked 73 ExUnit tests, formatting, warning-free compilation, Credo and Dialyzer. Its 26 browser cases covered constant and burst input, keyboard selection, opening the same service in failures, returning to the same tab and reading successive samples while traffic continued.

| Investigation | Recorded evidence |
| --- | --- |
| Input and accounting | All 101 slider settings were exercised. At a mean of 10/s the first burst cycle offered 40 IDs, read 16 and left 24 pending in balanced Kafka. No window at 100/s exceeded 100 offers. |
| Time to drain | The forecast matched execution with input zero across five services, balanced and hot-key input, one to four partitions and one to three readers. The test included clearing a Redis buffer between windows. |
| Partition map and trace | Last-window reader and current assignment were stored separately. Links between partitions and readers were exercised at six widths from 320 to 3440 px. At 100/s the M001 trace still retained admission, delivery, effect and confirm after 300 offers. |
| Room restart | Stopping the room process through its supervisor caused the page to report the restart, regain its clock and accept the next pause command. |
| Recording | The archived 21-second browser recording follows a burst through inspection of a Redis ID. Its UI and subtitles are in Portuguese. [Burst and drain recording](rajada-e-drenagem.mp4) |

## Earlier reference runs

The initial capacity integration passed 61 ExUnit tests and 20 cases in Chromium and WebKit. The default Kafka workload completed 4 IDs/s and accumulated 6/s. With independent subscriptions the same two handlers completed four copies and two logical IDs/s. A longer domain run checked conservation across 2,000 windows and 99,600 offers. An inspector saturated at 96 admissions with five excess offers out of 101. The instrument reported the excess independently of service losses.

The A/B and distribution revision passed 47 ExUnit tests, strict Credo and Dialyzer. Seven recipes ran with five profiles for 35 combinations. Chromium and WebKit tested the offline scenario, profile switch, undo, reload, comparison, effect deduplication, 2× playback, reviewing recorded frames and resuming. A new manual intervention replaced only the future of a reviewed sequence. Highlights included:

- Two SQS destinations each received M001 twice after a crash. A applied the effect twice, while idempotent B applied it once.
- SQS and RabbitMQ quarantined M001 according to their policies. SQS redrive produced `sqs-M001.2` with the same business ID.
- Four IDs produced eight independent delivery paths. A shared queue animated only the selected worker. Topology changes cleared stale animations. Reduced motion preserved static readings.
- Restoring a RabbitMQ binding and reopening a MongoDB stream after oplog rotation allowed the next ID, M002, to be observed in their respective experiments.
- After 96 publications of 120 characters, the next intervention signaled the session bound. Undo freed one position. The journal stayed out of the WebSocket URL.
- At 1366 × 768 and 2560 × 1080 the two benches aligned horizontally. At 390 × 844 they stacked. Both browsers checked document overflow.

## Continuous failure room

The first integration ran four Chromium/WebKit journeys on port 4127, including seed 28. At first admission, SQS and RabbitMQ workers took different IDs. One partition gave only one Kafka reader an assignment. MongoDB and Redis had independent destinations.

With two IDs and two offline Redis subscribers, the source lost four copies. Seed 28 caused a delay on cycle 3 while the readers remained connected. The RabbitMQ ACK arrived on cycle 4 and the SQS client detected expiry. A poison message reached both configured DLQs and cost each Redis subscriber its copy. After repair and redrive M001 produced an effect on the SQS destination.

Reloading or returning from distribution preserved counts and a paused session. WebKit checked movement, reduced motion and the origin of a missed push. Nine widths from 320 to 2560 px produced no horizontal overflow. A longer 30,000-cycle seeded run admitted 4,750 IDs, recorded 2,759 retransmission windows and retained 6,929 offers at the source. Limits of 192 live work items per profile and 24 recent observations per row held. Review corrected a removed-subscription display issue, the location of Redis local discard and a premature delivery highlight. [Reproducing the room checks](revisao-da-mesa.md)

## What these results measure

These historical checks validate the documented simulator contracts. They are not vendor-cluster conformance tests. The distribution exercise has two failure-free readers, the continuous room admits up to four readers under a bounded inspector, and A/B controls one handler per profile. The one-tick retransmission represents an observable delay and does not model physical latency or TCP congestion. [Messaging contracts](semantica.md)

To repeat the domain load check:

```sh
MIX_ENV=test bin/mix run --no-start qa/carga_virtual.exs
```

The script advances 7,200 virtual seconds with 100 offers/s, four protocol panels open and six Kafka partitions. It alternates outages and returns for two brokers and the readers. Each window checks Kafka read + refused + pending against offered IDs, DLX transfer balances and bounded histories. Its per-minute size samples measure serialized domain states. Total VM memory and wall time depend on the host.
