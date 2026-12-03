# Delivery failures under continuous traffic

**Falhas** observes the same source as the capacity page. Each active virtual second offers 0–100 IDs to five service profiles. Opening this inspector starts observation at the next window. If the source has already emitted M001–M040, its next offer is M041. **IDs admitidos** counts what this inspector admitted. Each row tracks handler deliveries, effects, retained copies and losses per destination.

## One ID, five contracts

| Configuration | Ownership and delivery | Incompatible M001 |
| --- | --- | --- |
| SNS Standard → one SQS Standard queue | Up to four workers compete for one queued envelope. Each receive hides it for three ticks. | `maxReceiveCount=2` permits two receives. The next eligible poll transfers to the DLQ. A crash before the handler also uses a receive. [SNS to SQS](https://docs.aws.amazon.com/sns/latest/dg/sns-sqs-as-subscriber.html) · [Visibility](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-visibility-timeout.html) · [DLQs](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html) |
| RabbitMQ direct exchange → classic queue | Each worker has prefetch 1 and manual ACK on its channel. | On two recorded handler failures the worker issues `basic.reject(requeue=false)`. A DLX routes the copy to the failure queue. A channel outage requeues outstanding deliveries without incrementing this application counter. [ACKs](https://www.rabbitmq.com/docs/confirms) · [DLX](https://www.rabbitmq.com/docs/dlx) |
| Kafka classic group | A partition has one owner. With four members and one partition three remain unassigned. A member with multiple partitions can still handle another healthy partition. | This consumer retries from committed progress and holds later work on the affected partition. A different policy could write to an error topic and coordinate that write with the source commit. [KafkaConsumer](https://kafka.apache.org/43/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html) |
| MongoDB change streams | Each observer has its own cursor and resume token over the same changes. | It reopens from the last saved token. This exercise retains enough history. Parking a change elsewhere requires an application policy for both its contents and progress. [Change streams](https://www.mongodb.com/docs/manual/changestreams/) |
| Redis Pub/Sub | Each connected subscriber receives a push and processes its local buffer one item at a time. | A failure before the effect abandons that subscriber’s copy. A subscriber offline at publication misses its copy at the channel. There is no subscription replay. [Redis Pub/Sub](https://redis.io/docs/latest/develop/pubsub/) |

## Follow one ID across the five rows

Expand a row to trace the first ID the inspector admitted. Switching rows keeps the same selected ID. For MongoDB and Redis, L1 or L2 identifies the copy. Recent activity for the whole service appears alongside the trace. Opening `/labs/mensageria?servico=sqs` selects the SQS row directly.

Choose **Acompanhar próximo ID** to select the next admitted ID. Until then the existing trace remains readable even if the inspector is full. **Envenenar próximo ID** also focuses the incompatible ID at admission. A trace contains only phases observed while this inspector was active.

The compact trace shows up to six ordered milestones, preserving the most recent available failure or redrive. A `+N` gap counts omitted stages. **Registro** shows the first and last fifteen observations for this ID. Activity on other IDs does not evict them.

## Reproduce a failure

1. At two IDs/s, two readers and one Kafka partition, run one window and pause. SQS and RabbitMQ distribute different IDs to C1 and C2. Kafka C2 has no assignment. MongoDB and Redis can produce one legitimate effect at each independent destination for M001.
2. Reset both source and inspector. Use two readers, one partition, 1 ID/s, no random failures and **Envenenar próximo ID**. Resume until M001 enters, pause, and advance phases through phase eight. RabbitMQ isolates after its second handler failure. SQS must wait for two visibility windows and another eligible receive. M002 waits behind M001 in the single Kafka partition. MongoDB observers retry M001. Later Redis pushes can still reach subscribers.
3. Repair the handler for the published IDs. MongoDB and Kafka can progress on their next attempts. Redrive the queues. SQS creates a new envelope with the same business key. The RabbitMQ administrative consumer republishes to the source, verifies routing and confirm, then acknowledges the failure-queue copy. This exercise assumes those operations succeed. Redriving without repairing the handler preserves the fault. [SQS redrive](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-configure-dead-letter-queue-redrive.html)
4. Disconnect the readers, produce a window and reconnect. In Redis, observe loss at the channel. To lose a local copy, publish while connected and disconnect before its effect. In a checkpointed destination, crashing after the effect can repeat it.
5. Enable network and application faults. Repeating the seed, commands and intervention times produces the same result. Random faults can delay the link, interrupt readers, fail before the effect or crash after the effect. The upstream path from producer to service remains available.

## Reader-link retransmission

With random faults on, a one-tick transport delay can occur while the connection remains open. TCP sequence numbers, acknowledgements and retransmission provide an ordered byte stream. The lab represents a delay as a shared window. Its counter counts delayed virtual windows and makes no prediction about RTT, packet size or real retransmission timers. [TCP, RFC 9293](https://www.rfc-editor.org/rfc/rfc9293)

| During the delay | Outcome |
| --- | --- |
| Read from queue, partition or cursor | Wait for the link. The attempt count starts when the handler receives the ID. |
| Apply an effect already in the handler | Local work can continue or fail independently. |
| Confirm SQS, RabbitMQ or Kafka progress | Wait until the next tick. The already-applied effect remains. RabbitMQ rejection also waits. |
| Save a MongoDB resume token | This profile stores the checkpoint beside the observer. That local write can proceed. |
| Redis push | New notifications remain in transit. Previously received buffer entries can feed the handler. A later outage can lose the in-transit copy at the channel. |

When transmission resumes, this SQS client checks whether visibility has expired. It abandons the expired receipt and allows another receive. A real old handle may fail to remove the message, even if the API call succeeds. [DeleteMessage and receipt handles](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_DeleteMessage.html)

To reproduce the race, pause and reset both source and inspector. Select seed **28**, enable random faults and use two events/s. Run one window, pause, and advance to phase 3. M001 has produced its effect and SQS and RabbitMQ confirmations are waiting. Advance once. The RabbitMQ ACK arrives and the SQS client abandons its expired receipt. Turning random faults off stops future injections. A manual outage persists until reconnection.

## Clock and accounting

- Each one-second window updates connectivity, offers the current IDs and advances each reader by **one phase** of delivery, effect or confirmation. Redis completes at the effect. Production zero drains admitted work. Pause freezes both source and inspector. **Avançar fase** advances handlers and the simulated link while keeping the shared source clock still.
- **Entregas** counts handler attempts, **Efeitos** counts applications at destinations and **Repetições de efeito** counts additional applications of the same ID at the same logical destination. **Reentregas** counts new receptions. A retry trace entry announces a scheduled attempt. The DLQ column is a current balance.
- Changing reader count revokes and redistributes classic group assignments across one to six Kafka partitions. The source supplies each ID’s partition, including hot-key routing. Adding a MongoDB or Redis subscription starts with future publications. Removing one cancels its pending copies. Cancellations are separate from transport losses.
- Changing partition count starts a distinct experiment with a fixed topic size. Expanding an existing real topic requires accounting for its previous keys and offsets.
- Each row admits at most 192 pending, in-flight or quarantined work items and keeps 24 recent observations. It reserves space for every copy before admission. If a profile is full, excess offers are counted as `blocked` at the inspector entrance. The global source keeps its IDs and numbering. Its animation samples up to two recent IDs per route.
- Upstream publication and failure-queue routing succeed. Retention is sufficient here. Use the detailed A/B lab to exhaust history. The inspection cadence is chosen to expose timing relationships.

## Implementation

`Flow.window/2` accepts a closed window’s IDs and partitions. A run/second pair prevents duplicate ingestion of an already-observed frame. `Flow.step/1` maintains one offer every three ticks in standalone domain exercises. `Traffic` derives failure signals from seed and run IDs. `Lane` owns work, recent history and failure queues. `Delivery` selects eligible copies. `Consumer` applies handler phases and checkpoints. `KafkaRouting` determines assignments and polling order. `Membership` handles revocation on reader or connectivity changes. `Projection` exposes UI-ready values. These domain modules operate on supplied state and virtual time.

The continuous inspector models multiple readers and in-flight work. The A/B exercise uses one handler per profile and a reversible journal. Both use the same business identity and boundaries between delivery, effect and checkpoint.
