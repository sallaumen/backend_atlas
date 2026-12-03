# Where does a failed message go?

Follow one business ID and one logical destination. Two independent MongoDB observers applying the same ID each produce an expected effect. A second effect for that ID **at the same destination** is the duplicate to investigate. A delivery, a handler attempt and acknowledgement of progress are distinct observations.

## Five poison-message policies

| Lab profile | Who holds a copy? | Persistent handler failure | Recovery in this lab |
| --- | --- | --- | --- |
| SNS → SQS Standard | The work queue retains the envelope during visibility. | The source policy permits two receives. When an undeleted envelope becomes eligible again the lab moves it to the consumption DLQ. A crash before the handler also uses a receive. | Repair the handler and redrive to the source. The new envelope has its own ID and enqueue time. Its body keeps the business key. [SQS DLQ policy](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html) · [Redrive](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-configure-dead-letter-queue-redrive.html) |
| RabbitMQ classic queue with manual ACK | The queue holds the outstanding delivery. Closing its channel returns it to the queue. | First handler failure requeues. On the second failure the **worker policy** rejects without requeue. A DLX routes to the failure queue. | Repair the handler. An administrative consumer republishes to the source and acknowledges the failure-queue delivery. This profile assumes an available DLX destination. [Dead lettering](https://www.rabbitmq.com/docs/dlx) · [Automatic requeue](https://www.rabbitmq.com/docs/confirms#automatic-requeueing) |
| Kafka classic group | The record stays in a partition and the group tracks its recovery position there. | This consumer retries while holding its progress. Later work on that partition waits. | Repairing the handler permits the effect and commit. An application using an error topic must coordinate its write and source offset. Kafka Connect has distinct error policies for connectors. [KafkaConsumer](https://kafka.apache.org/43/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html) · [Kafka Connect settings](https://kafka.apache.org/43/configuration/kafka-connect-configs/) |
| MongoDB change streams | The change belongs to database history. Each observer owns a cursor and the application saves the token. | The observer retries the change without advancing its success checkpoint. Another observer independently reads the stream. | Repair the handler. Token-based recovery requires retained oplog history. **Retenção esgotada** in the A/B lab tests that limit. [Resuming a stream](https://www.mongodb.com/docs/manual/changestreams/#resume-a-change-stream) |
| Redis Pub/Sub | Each connected subscriber receives its own push. | The handler discards its local copy on failure. A disconnected subscriber misses the original publication. | Reconnection enables future pushes. Rebuilding the missing effect requires a separate durable record. [Pub/Sub delivery semantics](https://redis.io/docs/latest/develop/pubsub/#delivery-semantics) |

## A controlled test

1. In **Ajustes**, use two readers and one Kafka partition. Reset and disable **Falhas aleatórias** to isolate the injected failure.
2. Choose **Mensagem venenosa**. Expand RabbitMQ and SQS in turn. Record which component isolated the ID, when it did so and which other IDs could keep moving.
3. In Kafka one reader owns the partition and the other has no assignment. In MongoDB each observer needs its own recovery. In Redis two subscriber failures count as two lost copies for one publication.
4. Pause, repair the handler using **Corrigir handler**, and check the DLQs. Already quarantined entries remain there. Choose **Reenviar isoladas**, resume and follow the business ID. Kafka and MongoDB can advance on their next attempts. Redis receives future publications.

## Diagnose the failing boundary

**SNS delivery.** The basic exercise assumes successful forwarding from the topic to SQS. The live study lets you block that hop. A permission error at the subscription endpoint can send an event to a separate SQS queue configured as the subscription DLQ, before the worker has any opportunity to receive it. [SNS subscription DLQs](https://docs.aws.amazon.com/sns/latest/dg/sns-dead-letter-queues.html)

**Effect and checkpoint.** A validation failure before writing leaves the destination waiting for its first effect. A crash after the write and before confirmation may repeat that effect. In **Queda após o efeito**, enable idempotency for one destination and follow the same ID. Even a live visibility window in SQS Standard cannot guarantee exclusive delivery of every copy. [SQS visibility](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-visibility-timeout.html) · [RabbitMQ confirms](https://www.rabbitmq.com/docs/confirms)

**Retention.** The A/B experiment lets you advance time manually, inspect the SQS envelope generation and remove a RabbitMQ binding. A Standard message moved to the DLQ retains its original enqueue time for expiration. Subsequent redrive starts a new age. [DLQ retention](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html#setting-up-dead-letter-queue-retention) · [Contracts and virtual clocks](semantica.md)

**Dead-letter transfer.** The A/B and failures labs assume successful DLX routing. The dedicated DLX study can interrupt that transfer. Quorum queues can offer at-least-once dead lettering when the required policies and destinations are present. [Dead-lettering safety](https://www.rabbitmq.com/docs/dlx#safety)

## Stop the DLX destination

Open **O destino do DLX caiu**. The consumer rejects one sample on each of two independent quorum queues with separate DLXs. Leave the destination down for three samples. Set production to zero and restore the destination with the clock running.

| Path | During the outage | After recovery |
| --- | --- | --- |
| Default at-most-once | The source releases its copy at the republish attempt. Three samples can be lost. | Those IDs remain missing. |
| Protected at-least-once | An internal consumer retains all three rejected copies at the source. | The destination receives and confirms them, permitting their removal from the source. |

Arm **Perder o próximo confirm interno** and resume production. On the protected path the target receives the copy before the internal confirm is lost. The next attempt creates another target copy with the same ID. Compare distinct confirmed IDs to extra copies. Accumulated rejected items can also exert pressure on source capacity. This experiment allows sufficient queue space and uses one virtual second for retry. [Quorum queue dead-lettering](https://www.rabbitmq.com/docs/quorum-queues#dead-lettering)
