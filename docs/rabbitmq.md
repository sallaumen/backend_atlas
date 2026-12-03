# RabbitMQ between delivery and acknowledgement

Open **Vazão ao vivo → RabbitMQ → Testar fila, prefetch e ACK**. This simulated queue starts observing when the panel opens, follows the tab’s source, and survives navigation. Resetting the measurement clears its counters. The [Broadway study](broadway-rabbitmq.md) runs against an actual broker.

## Track one delivery

In Kafka, follow the group’s position in P0. In RabbitMQ, ask which channel still owes the queue an acknowledgement for M001. A commit gives a group a recovery position. A manual ACK settles a delivery. Stop the consumer after applying the effect and inspect the surviving record of progress. [Open the protocol comparison](http://127.0.0.1:4127/labs/mensageria/comparar?tab=protocolos&a=rabbitmq&b=kafka) · [RabbitMQ confirmations](https://www.rabbitmq.com/docs/confirms) · [Kafka consumer offsets](https://kafka.apache.org/43/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html)

| Observation | What to inspect | Experiment |
| --- | --- | --- |
| M001 arrived twice | Check the producer confirm and the redelivery flag on each envelope. Both may be first deliveries for the same business ID. | [Lose a confirm after the write](http://127.0.0.1:4127/labs/mensageria/capacidade?servico=rabbitmq&ensaio=confirm-perdido#live-rabbitmq) |
| One consumer is idle while work remains | Inspect IDs already reserved on the slow channel and its outstanding credit. | [Give readers different rates](http://127.0.0.1:4127/labs/mensageria/capacidade?servico=rabbitmq&ensaio=leitor-lento#rb-channel-controls) |
| Stopping a node stopped only one queue | Locate the classic queue’s host and the quorum queue’s elected leader. | [Start with N1 offline](http://127.0.0.1:4127/labs/mensageria/capacidade?servico=rabbitmq&ensaio=queda-do-no#live-rabbitmq) |
| M001 was rejected but the DLQ is empty | Identify who owns the copy while the target is unavailable. Count copies when the target recovers. | [Stop the DLX target](http://127.0.0.1:4127/labs/mensageria/capacidade?servico=rabbitmq&ensaio=dlx-indisponivel#live-rabbitmq) |

## Redelivery after the effect

1. Select one consumer, manual ACK, prefetch 4 and **Reter ACKs**.
2. Wait until the tracked source ID has been processed by C1 and awaits its ACK. Pause.
3. Close C1. Its unacknowledged deliveries return to the queue, including the one that produced the effect.
4. Reopen C1, release ACKs and resume. The trace shows redelivery, a repeated effect and `basic.ack`.
5. Repeat with **Efeito idempotente** enabled. The consumer finds the business ID in the shared effects ledger and suppresses the second execution. It still owes an ACK.

**Sem ACK** covers both deliveries waiting for the handler and processed work awaiting confirmation. With automatic acknowledgement, the broker settles the delivery on send and a client failure can lose local work. The effects counter includes repeats. The confirmed-delivery counter includes every delivery settled, even when one ACK settles several.

## Prefetch and work pinned to a channel

With ten offers/s, two consumers at two effects/s and prefetch 2, four deliveries enter in the first window. Four effects occur, six IDs remain ready and four await ACK. In the next second the manual ACKs release the four credits before redistribution. In this model prefetch 1 admits one delivery per channel per window. Handler time, ACK latency and batching influence throughput on a real broker. Changing acknowledgement mode reopens the channels. Reducing prefetch keeps outstanding deliveries and limits future deliveries. [Consumer prefetch](https://www.rabbitmq.com/docs/consumer-prefetch)

For the slow-reader exercise, find **Um leitor parado, outro a 8/s**. Start at eight offers/s with ACKs released and prefetch 1. C1 keeps its delivery unprocessed, C2 handles one per window and the ready queue grows. After two seconds, raise prefetch to 8. C1 can hold eight deliveries before the effect and C2 can hold eight after the effect. Their identical unacknowledged counts hide different work.

For a bounded sample, pause, use two consumers and prefetch 8, and set C1 to 0/s and C2 to 8/s. Leave an empty override to follow the shared rate. Offer eight IDs for one second, then set production to zero. Four go to each channel. C2 processes its four. One window later the queue has zero ready items and C2 has free credit, yet four items remain in C1. Closing C1 returns them to the queue. At prefetch 1, C1 reserves one and C2 handles the remaining seven over seven windows.

Measured throughput counts processing in the previous window, including retries. The indicated ceiling assumes sustained offers under this simulation’s once-per-second manual credit release.

## Publisher confirms and a majority

The quorum queue has three replicas. Stop one and inspect producer confirms. Stop the second and the queue can no longer admit or confirm new offers. The producer keeps unsent offers locally until a majority returns. Handlers may still process previously received deliveries. Losing the confirm for a write already accepted leaves the producer uncertain about that write. **Perder o próximo confirm** injects exactly this case. [Quorum queue data safety](https://www.rabbitmq.com/docs/quorum-queues) · [Publisher confirms](https://www.rabbitmq.com/docs/confirms)

### One node failure, two queues

**Classic × quorum** declares two distinct durable queues. Each producer sends the same ID in a persistent message over its own channel to its own queue. One producer can receive a confirm while the other waits. A single publication routed to multiple queues requires acceptance by all destinations. [Queue types and durability](https://www.rabbitmq.com/docs/queues)

| Intervention | Durable classic queue on N1 | Quorum queue on N1, N2 and N3 |
| --- | --- | --- |
| Stop N1 | Its only copy is unavailable. Offers accumulate in the application. | N2 and N3 form a majority and elect a leader. |
| Keep only N1 online | The predeclared queue and intact N1 disk can serve the exercise. | A single member cannot confirm new writes. |
| Restore another member | Buffered offers for the classic queue reach its host when available. | Two members can resume confirming. The returning copy catches up. |

**Até M004** is the last write observed by a member. **Pendentes na fila** also reflects consumer ACKs. A stopped member can display a stale write position. Restarting during a pause preserves that distance until the next majority window. The model prefers the furthest-ahead candidate and breaks ties by node number. RabbitMQ uses Raft and recovery takes time. The experiment starts with declared topology and intact disks. It models persistent sends with manual consumer ACK after processing in the same window. Metadata changes, authentication, permanent disk loss and network partitions require other experiments. [Quorum queue leader election](https://www.rabbitmq.com/docs/quorum-queues#leader-election) · [Classic queues](https://www.rabbitmq.com/docs/classic-queues) · [Cluster metadata](https://www.rabbitmq.com/docs/metadata-store)

### Two envelopes for one ID

Pause, arm **Perder o próximo confirm**, then resume. The broker records the first envelope. The producer sees no confirm and republishes in the next majority window. Each envelope carries the same business ID, and each may reach a different channel with its redelivery flag clear. **Republicações** counts the second write. The idempotency check lets either consumer recognize the other’s completed effect. The lab injects one uncertain publication at a time and releases the control when both envelopes finish. [Publisher recovery and duplicate messages](https://www.rabbitmq.com/docs/reliability#data-safety-on-the-publisher-side)

## Accounting and trace

- Source offers = confirms observed + offers retained by the producer + uncertain offers awaiting republication.
- Envelopes written = ready copies + manual deliveries awaiting ACK + acknowledged manual deliveries + automatically settled deliveries.
- Redeliveries are included in deliveries. Repeated effects are included in applied effects.
- The engine keeps three counts per buffer for fresh deliveries, returns before the effect and returns after the effect. Markers track the sample ID and the two envelopes in a lost-confirm experiment. The trace retains its first observation and the last nine, with omission counts.

The simulated scheduler gives redelivered cohorts priority and settles completed manual work in the next window. Arrows run from the queue to the consumer for delivery and back for a consumer ACK. The effect is local to the handler. Closing a channel makes the broker requeue its outstanding deliveries. Automatic delivery settlement produces no consumer ACK arrow. Events preserve their order within a shared virtual second.

### Business ID and delivery tag

In **Canais e ACK**, use one reader, hold ACKs and wait for an effect. Close C1, reopen it and release ACKs. M001 can appear first as C1/G1 tag 1 and then as C1/G2 tag 1. A new channel starts a new delivery-tag sequence. Another channel may also have a tag 1 for another ID. The consumer must acknowledge on the delivery’s channel. An idempotency key that survives channels and envelopes belongs to the application. [Delivery tags](https://www.rabbitmq.com/docs/confirms#delivery-identifiers-delivery-tags)

The displayed tag identifies the tracked delivery covered by an ACK. The trace abstracts how many frames settle a batch. With `multiple=true`, a real AMQP frame can carry the final tag of the covered sequence. Producer confirms have their own producer-channel sequence.
