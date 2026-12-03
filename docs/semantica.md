# What survives when a consumer stops?

Publish `pedido.pago` while the consumer is offline. Whether it can process the payment later depends on where a copy survived, what progress was saved and when the failure occurred. This guide describes the **simulated A/B bench**. Its clock and failure policies are explicit inputs to a repeatable experiment.

## Reading the bench

Publishing the same text twice creates two business IDs. Receiving one ID again is another delivery attempt. Applying its effect a second time at the same destination is a duplicate effect. Imagine that each effect credits a customer’s balance by R$10.

| Stage | Question | Observable evidence |
| --- | --- | --- |
| Publish | Who accepted the event? | A queue, a partition, collection history or a push to connected subscribers. |
| Receive | Does the handler have a local copy? | An attempt can end before the balance changes. A Redis push already occurred at publication. |
| Apply effect | Did the balance change? | A successful external write survives a later consumer crash. |
| Confirm | Who recorded progress? | SQS delete, AMQP channel ACK, Kafka group commit or a MongoDB application checkpoint. Redis Pub/Sub has no consumer confirmation. |
| Disconnect | What survives loss of the consumer process? | Service data, persisted checkpoints and completed effects survive. The volatile local copy disappears in this model. |

One tick is a logical unit. SQS visibility is two ticks. Eight ticks compress the time until SQS retention expiry, Kafka log cleanup eligibility or MongoDB oplog rotation under ambient writes. Advancing to expiry deliberately crosses the boundary. These values belong to this experiment.

A delivery counts an attempt. An effect counts a completed application. A duplicate is an additional effect for the same ID. A gap is an ID lacking an effect whose normal recovery path was lost by this consumer. The physical record may still exist behind this Kafka group’s position. SQS **invisíveis** counts unexpired receipts. The queue can make a copy available while an earlier handler still holds it. RabbitMQ **sem ACK** counts channel deliveries requiring settlement. **No handler** counts local work on the log, stream and channel profiles.

## Five topologies at the same failure point

| Profile | Publish while the consumer is offline | Crash after effect and before checkpoint | Recovery limit |
| --- | --- | --- | --- |
| SNS Standard → SQS Standard | Existing subscription forwards to its queue. | Copy stays hidden until visibility expires. Receiving it again can repeat the effect. | Queue retention can expire. |
| RabbitMQ direct exchange → bound queue | Matching binding keeps routing to the queue. | Broker detects channel closure and requeues the unacknowledged delivery. | This queue has no TTL, so advancing the clock preserves pending work. |
| Kafka, one partition and one classic group | Partition appends regardless of group activity. | Group restarts at its committed offset. A completed effect can repeat. | Cleanup can remove the segment holding the desired offset. |
| MongoDB change stream | Replica set records the collection write. The observer already has a resume point. | Application reopens from its persisted token. Later changes can reappear. | The oplog must retain enough history to locate the token. |
| Redis Pub/Sub, one channel and one subscription | The offline subscriber misses the push. | It can receive future publications on reconnection. | The channel keeps no replay sequence. |

### Amazon SNS and SQS

The experiment assumes an authorized Standard subscription and successful forwarding to SQS. An unavailable or unauthorized endpoint fails at a different boundary. The disconnect here stops the **worker** reading the queue. [SNS to SQS fan-out](https://docs.aws.amazon.com/sns/latest/dg/sns-sqs-as-subscriber.html)

A receive makes the message temporarily invisible. A worker crash does not instruct SQS to release it. Reconnect and try reading immediately, advance two ticks, then try again. The lab chooses the path where deleting with an expired handle leaves the copy. Standard queues can also duplicate deliveries during visibility or redeliver a replica unavailable during deletion. Each real receive issues a new handle. FIFO, producer failures, replica coordination and SNS forwarding failures have separate concerns. [Visibility](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-visibility-timeout.html) · [At-least-once delivery](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/standard-queues-at-least-once-delivery.html) · [Queue retention](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_SetQueueAttributes.html) · [DeleteMessage](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_DeleteMessage.html)

### RabbitMQ

One durable queue has a matching direct binding and uses manual ACK. In the lab, disconnecting represents detection of channel closure. A real network can delay detection. Closing returns outstanding deliveries for further processing. Producer confirms cover acceptance of a publication. [Exchanges](https://www.rabbitmq.com/docs/exchanges) · [Consumer ACKs, publisher confirms and requeue](https://www.rabbitmq.com/docs/confirms)

The queue has neither TTL nor a length limit in this exercise. Queue durability supports recovery after broker restart. Message persistence also matters when the message must survive that restart. Here only the consumer is stopped. The injected handler fault requests requeue. Removing the binding makes future publications unroutable in this exchange, with `mandatory=false` and no alternate exchange. The distribution lab explores overlapping bindings and competing consumers. **Classic × quorum** isolates temporary node outages with intact disks. [Queue durability](https://www.rabbitmq.com/docs/queues) · [Message TTL](https://www.rabbitmq.com/docs/ttl)

### Apache Kafka

A group commits the **next offset to read**. After processing record 0, committing 1 continues at record 1 on restart and leaves record 0 in the log. If the group commits 1 and crashes before applying record 0’s credit, its normal restart skips the effect. If it credits before the crash and loses the commit, the effect can repeat. This lab uses one classic consumer, stable assignment, manual successful commits and an external effect. [Position and committed offsets](https://kafka.apache.org/43/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html) · [Processing semantics](https://kafka.apache.org/43/design/design/)

The topic uses `cleanup.policy=delete`. Real deletion works on segments under time or size limits and cleanup scheduling. If the desired offset is gone, this lab uses `auto.offset.reset=earliest` and resumes from the earliest remaining offset. `latest` and `none` lead to other outcomes. Replication, rebalance, compaction and Kafka transactions belong to other experiments. [Topic configuration](https://kafka.apache.org/43/configuration/topic-configs/) · [Consumer configuration](https://kafka.apache.org/43/configuration/consumer-configs/)

### MongoDB change streams

Publishing means a majority-committed collection write. The observer starts on a replica set with a valid initial point. It can save an event’s token and later reopen with the original pipeline and options. Confirming in this lab is an application write of that token and survives the consumer crash. [Change streams](https://www.mongodb.com/docs/manual/changestreams/) · [Watch and resume conditions](https://www.mongodb.com/docs/manual/reference/method/db.watch/)

If the token is older than available history, reopening from the current position observes future changes while leaving an earlier gap. A derived projection may need rebuilding and a coordinated handoff back to the stream. Oplog capacity and write rate determine the history available. The throughput lab also lets you drop and recreate the collection, observe `invalidate` and reopen with `startAfter`. [Collection recreation experiment](change-streams.md) · [Oplog history](https://www.mongodb.com/docs/manual/core/replica-set-oplog/) · [Resuming a change stream](https://www.mongodb.com/docs/manual/changestreams/#resume-a-change-stream)

### Redis Pub/Sub

Publishing sends a push to online subscribers. The handler receives a local copy and must still apply its effect. This simulated consumer drops its local copy if it crashes before the effect. Reconnection does not replay a publication missed while offline. The return value of `PUBLISH` counts reached subscribers and cannot establish handler completion. The A/B profile uses an exact subscription on one channel. [Pub/Sub delivery](https://redis.io/docs/latest/develop/pubsub/) · [PUBLISH](https://redis.io/docs/latest/commands/publish/)

In **Quem estava escutando?**, A1 and A2 can subscribe to an exact channel, a pattern or both. A publication on `pedido.pago` matching both yields a `message` and a `pmessage` for one business ID. The sample records channel, virtual second and subscriber generation at publication. Removing a reader closes the connection, counts its discarded buffer and preserves its logical filter and counters. Re-adding it creates a fresh generation. Disconnecting while it remains a group member preserves the generation and counts matching IDs missed in its absence. [Simultaneous channel and pattern subscriptions](https://redis.io/docs/latest/develop/pubsub/#messages-matching-both-a-pattern-and-a-channel-subscription)

## Interpret a run

1. **Offline consumer.** Compare SQS and Redis. Locate a surviving copy before reconnection. Publish a second ID online to distinguish an earlier miss from a continuing outage.
2. **Crash after the effect.** Compare RabbitMQ and SQS. Credit once, disconnect before confirming, reconnect and try immediately and again after visibility expiry. Record timing and effect count.
3. **Handler failure.** Fail after receive and before effect. SQS waits for expiry. RabbitMQ uses `basic.nack` with requeue. This Kafka handler seeks to retry. This MongoDB observer reopens from its token. This Redis handler discards the local copy and stays subscribed. These are application recovery policies.
4. **History runs out.** Compare Kafka and MongoDB. Publish offline and advance through retention. Inspect the first remaining Kafka offset and whether MongoDB can still resolve the saved token.
5. **Early confirmation.** Compare Kafka and RabbitMQ. Confirm before the effect and crash. A missing credit can come from removal of a queued delivery or a group that has committed past a surviving record.
6. **No-fault control.** In both panels process one publication to completion. Observe delivery and credit as separate steps. Attempting to confirm a Redis push produces no protocol ACK.

## Make the domain invariant explicit

“Order 42 receives exactly one R$10 credit” is testable. Updating the balance and separately marking the ID leaves a crash window between the writes. Recording the unique business ID and balance change atomically closes that local window. For an external API, recoverability depends on the destination’s idempotency contract.

In **Queda após o efeito**, select SQS on both sides. Enable idempotency only for B before the first write. Recover the same ID after crashing both. The extra delivery attempt remains visible on both sides. B’s stable key and atomic effect suppress the second credit. [Idempotent consumers](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/standard-queues-at-least-once-delivery.html) · [Coordinating offsets with external output](https://kafka.apache.org/43/design/design/)

## Poison messages and redrive

The **Mensagem venenosa** recipe publishes one ID, fails twice before the effect and attempts another receive. With SQS and RabbitMQ, both studies end with a quarantined copy. In manual mode, redrive, receive, apply the effect and confirm to model a repaired handler. Choosing **Falhar processamento** again models a persistent fault. Resending preserves payload.

| Stage | SNS Standard → SQS Standard | RabbitMQ classic queue |
| --- | --- | --- |
| Policy | Source points to a Standard DLQ and `maxReceiveCount=2`. A crash before handler execution also uses a receive. | Source uses a DLX with a failure queue binding. The worker retains its error count per envelope over restarts. Closing a channel before recording an error leaves that count intact. |
| First error | No delete. Wait for visibility expiry. | Consumer requests `basic.nack(requeue=true)`. |
| Second error | After the second unacknowledged receive and expiry, an eligible poll moves the envelope to the DLQ without a third handler delivery in this scenario. | Second handler failure issues `basic.reject(requeue=false)`. The broker republishes through the DLX to the failure queue. |
| While isolated | DLQ retention is 16 logical units from original enqueue, compared with eight at the source. Expiry can end this recovery path. | The failure queue has no TTL. Removing the diversion policy leaves already isolated copies there. |
| Redrive | The completed redrive task creates a new message ID, enqueue age and receive count. For example, `sqs-M001.2` still carries business key M001. | Administrative consumer republishes with `mandatory=true`, checks returns and confirm, then acknowledges the failure-queue delivery only after routed, confirmed republish. Removing the source binding leaves the copy isolated. |

The exercise assumes valid permissions, available bindings and successful administrative transfer. The DLX routes the copy and its destination queue retains it. The threshold of two errors is the worker’s policy, separate from quorum queue delivery limits. A real crash between republish and settlement can duplicate the event. A real SQS redrive task runs asynchronously. Both operations here advance in a bounded simulation step. SQS redrive returns to the source queue without going through SNS. Kafka and MongoDB retry a third time with the handler open for the next manual action. Redis drops the first failed local copy. [SQS DLQ retention](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html) · [Redrive identity](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-configure-dead-letter-queue-redrive.html) · [Dead-letter routing](https://www.rabbitmq.com/docs/dlx) · [Unroutable returns and confirms](https://www.rabbitmq.com/docs/confirms#when-publishes-are-confirmed)

## One publication and two consumers

In **Distribuição**, publish four items and change the consumer topology. All consumers stay online and all settlements succeed.

| Service | Independent destinations | Shared work |
| --- | --- | --- |
| SNS + SQS | Two subscribed queues each receive M001–M004. | On one queue the chosen schedule gives A M001/M003 and B M002/M004. |
| RabbitMQ | Two queues bound for the same key each get four copies. | On one queue each worker acknowledges two different IDs in this run. Prefetch and availability can change the distribution. [Work queues in Elixir](https://www.rabbitmq.com/tutorials/tutorial-two-elixir) |
| Kafka | Two groups independently read the full partition. | With one partition in a classic group, A reads all four and B awaits assignment. |
| MongoDB | Each observer owns a cursor and sees all four changes. | Sharing work requires an application policy. |
| Redis Pub/Sub | Each connected subscriber receives all four pushes. | Channel subscriptions deliver separately to each subscribed client. |

### Redis output buffer

**Onde a conexão acumula trabalho?** gives a separate connection a pattern subscription on `pedido.*`. Each source publication adds a 1 KiB notification. The window first grants socket read credits. Transferred bytes remain in client memory until processed. The simulated connection closes when output reaches 16 KiB. With a stopped socket, a burst of 100 discards sixteen notifications on the server and misses the next 84 because the subscriber is absent. With a free socket and slow handler, the client buffer can grow without reaching the server output limit.

This probe keeps the handler alive to finish copies already received. Reconnect with production zero to distinguish local drain from replay. Kernel buffering, notification sizes and network timing affect a deployment. [Per-connection output buffer limits](https://redis.io/docs/latest/develop/reference/clients/#output-buffer-limits) · [Pub/Sub delivery semantics](https://redis.io/docs/latest/develop/pubsub/#delivery-semantics)
