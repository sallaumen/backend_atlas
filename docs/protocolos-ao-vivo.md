# Watching live protocol simulations

Open **Comparar A/B → Protocolos ao vivo**. Both panels receive the source batch for the same virtual second. Pausing stops the common clock. Changing the source rate affects both panels. Each panel has independent protocol controls. **Vazão ao vivo** offers a single-service view.

## Two-minute experiment

1. Start with RabbitMQ and Kafka, two consumers, two RabbitMQ channels, three Kafka brokers and two copies per partition.
2. Wait for a positive RabbitMQ **Sem ACK de consumo** count. Pause and note the ID range above the panels.
3. Close **Canal C1**. Its unacknowledged deliveries return to the queue. Resume the source and check **Reentregas** for the last second. Closing a channel with no outstanding deliveries can produce zero redeliveries.
4. Stop **Broker B1**. Observe the partitions that elect leaders, the writable partition count and the offsets read. The full lab lets you repeat with another replication factor and minimum ISR.
5. Reopen C1 and restart B1. A lagging replica must catch up before it rejoins the ISR. Open **Bancada completa** on the Kafka side to inspect each copy.

## Reading the instruments

| Service | Scope and units |
| --- | --- |
| RabbitMQ | Ready and unacknowledged copies are current balances. Redeliveries are included in last second’s deliveries. |
| Kafka | Leader and write availability describe current partitions. Admitted records and read offsets cover the last second. Lag sums records still due to the group. |
| SNS + SQS | Receives, effects and deletes concern one sampled ID. Each DLQ counter includes only samples that reached that destination. |
| MongoDB | Each cursor owns its checkpoint. Maximum lag is the distance in IDs from the furthest-behind cursor to the stream head. |
| Redis Pub/Sub | One publication can produce multiple notifications. A miss counts an ID and subscriber pair among current subscribers. |

Cumulative study counters start when the panel first opens. The common clock and batch identify a comparable window. A dash indicates that a reading is still pending. Choosing the service visible in the opposite panel swaps positions and preserves resources. Returning to **Roteiro** restores the guided history. [RabbitMQ delivery](rabbitmq.md) · [Kafka and throughput](vazao.md)

## All five services at once

In **Vazão → Estado dos protocolos**, the room opens all five studies on the same clock and restores the history of studies already opened. Select a service name to reach its controls. A RabbitMQ outage stays visible in the table while you stop a Kafka broker. **Comparar capacidade** returns to throughput with pause and configuration preserved.
