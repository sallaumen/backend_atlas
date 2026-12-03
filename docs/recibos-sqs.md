# SQS visibility, receipts and FIFO group heads

Open **Vazão → SNS + SQS → Testar visibilidade e recibos**. The source continues producing while the probe follows one ID at a time. Its final outcome remains visible for three seconds before the probe picks a new ID. The counters describe these samples.

## A handler outlives its visibility timeout

Use two readers, a four-second handler and a two-second visibility timeout.

| Time after the sample begins | Event |
| --- | --- |
| t+1 | L1 receives receipt R1 and starts work. The copy is invisible until t+3. |
| t+3 | R1 expires. L2 can receive R2 while L1 is still processing. |
| t+5 | L1 applies the effect and attempts to delete using the stale receipt. In this run the copy remains. Another receive returns another handle. |
| Heartbeat enabled before the sample | The client checks once per second and renews current visibility while the work would outlast the deadline and there is sufficient time to renew it. With the two-second setting, one handler applies the effect and deletes with R1. |

SQS issues a new receipt handle for every receive. A delete using an old handle can report success while leaving the copy in the queue. This exercise selects that outcome and uses deterministic timing. The heartbeat models `ChangeMessageVisibility`. Other sources of duplicate delivery in Standard queues are outside this scenario. [Visibility timeout](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-visibility-timeout.html) · [DeleteMessage](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_DeleteMessage.html) · [ChangeMessageVisibility](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_ChangeMessageVisibility.html)

## Two dead-letter paths

Deny delivery from the SNS subscription to the main queue. The sample never enters the queue and no consumer gets a receipt. A configured subscription DLQ can receive the event at this first boundary. Restore permission, then fail the handler until the queue reaches its receive threshold. At the next eligible receive, the queue moves the envelope to its own DLQ under the selected policy. Both experiments assume reachable DLQ destinations. **Falhas** lets you repair the handler and redrive a particular quarantined copy. The business ID survives retries. The transport envelope and receipt handle have separate purposes. [SNS subscription DLQ](https://docs.aws.amazon.com/sns/latest/dg/sns-dead-letter-queues.html) · [SQS queue DLQ](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html)

## Which FIFO group can advance?

Open **Quem avança quando A para?**. Two producers each send once successfully to independent simulated FIFO configurations. In one, all IDs have the same `MessageGroupId`. In the other, odd IDs use A and even IDs use B within the same queue. Both configurations advance even while only one is inspected. Producer deduplication is outside the exercise.

Each `ReceiveMessage` requests one item so that you can see a group’s head. A real batch receive can return several items from the same group. After delivering from a group, the service waits for deletion or visibility expiry before its next receive from that group. One consumer can serve different groups on separate calls. [FIFO batch and ordering behavior](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/FIFO-queues-understanding-logic.html) · [Interleaving message groups](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/interleaving-multiple-ordered-message-groups.html)

At ten arrivals/s with two readers at two IDs/s, the one-key configuration processes two per second and accumulates eight. Two keys allow four completions per second and accumulate six. Each slot includes receive, processing and delete, taking `1/r` virtual seconds at a positive rate of `r` IDs/s. With one reader the scheduler alternates between eligible groups.

Click **Cortar próxima leitura de A** to abandon the next head before deletion. After the first second at ten arrivals/s the one-key configuration targets M003 while the two-key configuration targets M005. If the group is empty, the prediction waits for a publication. The head stays in front until the three-second visibility timeout expires. Group B can continue while A is blocked. A second interruption after expiry yields two receives and one redelivery before any delete. A successful delete settles the original ID using its current receipt. A global reader outage suspends both configurations.

The engine stores the first ID, spacing, offer and delete counts, invisible head and last interruption per group. Its memory use stays bounded as backlog grows. The Standard receipt probe and DLQ exercises have independent state.
