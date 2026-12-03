# Throughput lab acceptance cases

The first exercise asks how much work accumulates when the source produces faster than consumers finish. Its unit is a **logical event per virtual second**. One event can produce several deliveries, attempts or effects. The domain and screen labels track those units independently.

## Reproduce ten offers and four completions

[Open the local throughput room](http://127.0.0.1:4127/labs/mensageria/capacidade) and choose **Repetir exemplo 10 → 4**. The producer offers ten IDs/s to a balanced two-partition Kafka topic. Two assigned readers process two IDs/s each.

| Elapsed time | Offered | Group completed | Waiting to read | P0 / P1 lag |
| --- | ---: | ---: | ---: | ---: |
| 1 s | 10 | 4 | 6 | 3 / 3 |
| 5 s | 50 | 20 | 30 | 15 / 15 |
| 10 s | 100 | 40 | 60 | 30 / 30 |

With one partition from the start, one reader is assigned. Consumption falls to 2/s and lag grows by 8/s. With three brokers and two partitions at least one broker has no leadership for this topic. With two MongoDB observers, four handler completions can mean two logical IDs have reached all destinations.

## Scope of the simulator

| Area | Implementation | Acceptance check |
| --- | --- | --- |
| Continuous source | One OTP room per tab closes one-second windows at 0–100 offers/s. | Pause freezes time. Setting production to zero drains while the clock runs. Navigation preserves counts. |
| Parallelism | Queues, assigned partitions and independent subscriptions maintain their own accounting. | A second reader affects queue, single-partition group and fan-out differently. |
| Assignment and bottleneck | Kafka map shows partitions, leaders, readers, offsets and lag. The matrix includes structural ceiling, sustainability and last-window consumption. | Send all new records to P0 to expose its bottleneck. A fetch quota per broker can make redistributing leaders increase throughput. |
| Detailed studies | The failures inspector admits source IDs while active. Distribution reconstructs hypothetical routes from the first publication. A/B and timeline share a bench. The guide and notebook monitor the same source. | Navigate without losing the run. Excess arrivals at the bounded failure inspector are counted there. |
| Local acceptance | The simulator uses loopback Phoenix and in-memory state. The independent real-broker studies use external services. | Run `bin/mix quality` and the browser suites. Inspect laptop and ultrawide rendering. |

The source can spread arrivals evenly or burst over four seconds at the same mean. The service inspector displays offers, completions, changes in backlog and time to drain with production zero. The Kafka map links each partition to its owner and last reader. The failures trace follows one ID from admission to confirmation, isolation or loss. [Repeatable throughput experiments](vazao.md)

## Compare interventions on the same load

**Vazão → Estado dos protocolos** watches all five services in one window. **Comparar A/B → Protocolos ao vivo** gives independent controls to two services sharing a source. Read the unit on each panel, such as Kafka IDs read or RabbitMQ deliveries awaiting ACK. [Open the paired protocol study](http://127.0.0.1:4127/labs/mensageria/comparar?tab=protocolos&a=rabbitmq&b=kafka)

For the broker-budget experiment, fix four partitions, four readers at 4/s, 1 KiB records and 4 KiB/s per broker. Sustainable balanced input is 4, 8 or 8 IDs/s with one, two or three brokers. In the three-broker arrangement B1 owns two partitions. At 12 offers/s, B1 receives six and reads four. B2 and B3 each receive and read three. The group reads ten while backlog grows by two. **Iniciar medição** records the next eight windows for comparison. [Reproduce leadership distribution](http://127.0.0.1:4127/labs/mensageria/capacidade?servico=kafka&ensaio=tres-brokers#cap-kafka-budget)

## What is implemented?

| Question | Status | How to assess it |
| --- | --- | --- |
| How long does an ID wait during a burst? | Oldest pending ID and P50/P95 for IDs completed in the window are implemented for constant and burst traffic. | Compare loads with the same mean. Their drained final balance can agree while peak wait differs. Observe the sampling policy. |
| What do failure paths cost? | Protocol-specific studies expose handler durations, retries, expiry, ACKs and quarantine. | Start from 10 → 4, then interrupt between effect and acknowledgement. Follow the same ID through redelivery and compare useful work with attempts. |
| How close is the model to measured hardware? | Eight-second simulator samples can be exported as CSV. Importing calibrated hardware measurements remains a proposal. | A future calibration needs payload size, batching, ACK policy, topology, hardware and duration, plus a held-out sample for validating error. |

The model includes individual broker outages, replication factor, minimum ISR, clean election, admission refusals, per-broker read budgets and replica catch-up rates. Real disk-write latency and contention between clients require deployment measurements. [Availability experiment](vazao.md#availability-experiment)

[Continuous failure inspector](fluxo.md) · [Failure destinations](destinos-de-falha.md) · [Architecture notebook](../priv/static/caderno.html)
