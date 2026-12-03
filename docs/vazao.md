# Throughput and lag in virtual time

At ten events/s and two consumers capable of two events/s each, a queue with sufficient work completes four IDs/s and accumulates six. In a classic Kafka group with two evenly loaded partitions and one reader per partition, the arithmetic is identical.

| Second | New IDs | Completed this second | Remaining | P0 / P1 backlog |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 10 | 4 | 6 | 3 / 3 |
| 2 | 10 | 4 | 12 | 6 / 6 |
| 3 | 10 | 4 | 18 | 9 / 9 |

P0 first receives M001, M003, M005, M007 and M009, and completes the first two. The next offset is 2 and three records remain. P1 sees the even IDs. Set production to zero after second three. The next five windows end with 14, 10, 6, 2 and zero pending IDs.

## Reading the instrument

| Reading | Unit and scope |
| --- | --- |
| Input | Logical IDs offered by the common source in the virtual second. Kafka admission depends on the target partition and ISR. |
| Consumption ceiling | Most IDs the connected readers could complete in a second given sufficient work in the right places. |
| Sustainable input | Highest mean input rate the selected distribution can sustain without ever-growing lag. The busiest owner or partition can determine it. |
| Observed consumption | IDs actually completed in the last closed window. Draining earlier work can exceed current arrivals. |
| Processed deliveries | Individual handler completions. Fan-out can require several copies per logical ID. |
| Pending | IDs with outstanding work. Pending **copies** sum the remaining deliveries at all subscriptions. |
| Change | Current pending minus the preceding window. A fall can mean drain or loss. Inspect the loss counter. |

Each second the source offers IDs, services admit eligible work and readers spend their quota. Unused credits expire. The rate controls cover 0–100 events/s, up to four readers, one to six partitions and up to three brokers. These are input assumptions. To estimate a physical system, measure payloads, handler cost, network, storage, batching and confirmation behavior under its workload.

The throughput table uses a common reference workload. Kafka’s reference includes its configured replication and write availability. Other services show live protocol readings above their reference. An outage remains visible after you select another row. RabbitMQ reports quorum, local producer backlog and unacknowledged copies. SQS tracks receives, effects and deletes for one sample. MongoDB tracks active cursors, checkpoint lag and repeats. Redis tracks per-subscriber notifications and local buffers. Kafka reports leader and write availability plus last-window refusals. **Comparar A/B → Protocolos ao vivo** shows two studies with the same input. [Comparing protocol instruments](protocolos-ao-vivo.md)

## Competing workers

For SNS → one SQS Standard queue and RabbitMQ → one shared queue, `w` readers at rate `r` give an ideal capacity of `w × r`. For `q` pending and `a` new arrivals the lab completes `min(q + a, w × r)`. The reference assumes successful delivery, immediate settlement, available service and sufficient retention. A Standard queue permits repeated deliveries. RabbitMQ prefetch and ACK timing affect in-flight work. The failure labs expose those effects. [SNS–SQS subscriptions](https://docs.aws.amazon.com/sns/latest/dg/sns-sqs-as-subscriber.html) · [SQS Standard delivery](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/standard-queues-at-least-once-delivery.html) · [RabbitMQ consumers](https://www.rabbitmq.com/docs/consumers)

## Kafka partitions and brokers

This model uses a **classic consumer group**. Each partition has one owner within the group. The lab assigns partitions round-robin to members, which share their budget across their assigned nonempty partitions. A real assignor and client poll strategy may differ. Share groups use another partition-sharing contract. [Group assignment](https://kafka.apache.org/43/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html) · [Kafka design](https://kafka.apache.org/43/design/design/)

- With `p` partitions, `w` readers and per-reader capacity `r`, the group’s gross ceiling is `min(p, w) × r`. Four readers with one partition leave three unassigned.
- With steady, evenly distributed input, the busiest member owns `ceil(p / w)` partitions. Sustainable input is `p × r / ceil(p / w)`. Three partitions and two readers at 2/s produce a gross ceiling of 4/s and sustainable input of 3/s.
- With a hot key, all new IDs enter P0. Its owner alone drains that input, so sustainability is limited to `r`. Other readers can still drain historical work.
- Replication factor counts the leader. In the starting three-broker, two-partition cluster with two copies per partition, P0 is on B1/B2 and P1 on B2/B3. B3 can host a replica without leading a partition. The group still has one recovery position per partition. [Replication](https://kafka.apache.org/44/design/design/#replication)
- The partition selector compares hypothetical topics tracked from their first offer. Returning to an earlier topic restores its positions. Changing the broker count or replication factor relocates confirmed replicas in one step while the cluster is online. Adding partitions to a real topic keeps existing records in their original logs, and replica reassignment can copy asynchronously. [Topic operations](https://kafka.apache.org/44/operations/basic-kafka-operations/)

## Availability experiment

In **Vazão**, choose Kafka, ten IDs/s and two balanced partitions with two readers at two IDs/s. Configure replication and minimum ISR while all brokers are online. Assume B1 leads P0, all replicas are current, and backlog exists. Stop B1 and run another window.

| Configuration | P0 after the outage | Accepted per second on the topic | P0 consumption |
| --- | --- | ---: | --- |
| RF 1, minimum ISR 1 | No leader. Five offers to P0 are refused. | 5 | Offset stays still until B1 returns. |
| RF 2, minimum ISR 1 | B2 takes over P0 and remains in its ISR. | 10 | Up to two IDs/s. |
| RF 2, minimum ISR 2 | B2 takes over P0. The required second in-sync copy is absent. | 5 | Up to two IDs/s while confirmed backlog remains. |

The simulated producer uses `acks=all` and attempts each ID once at its assigned partition. Missing leader or insufficient ISR rejects before append. Refused IDs retain their source identity, but only admitted records enter Kafka waiting-time measurements. Per topic, **offered = refused + completed + pending**. Balanced input can be accepted in full only when all target partitions are writable. A hot key targets P0 alone. [Minimum in-sync replicas](https://kafka.apache.org/44/configuration/topic-configs/#topicconfigs_min.insync.replicas)

A clean election requires an eligible member of the last known ISR with confirmed data intact. Without a candidate the existing backlog is preserved. A returning lagging copy needs a leader from which to fetch missing records. The basic experiment synchronizes it at the end of an eligible window. The replica-recovery study below exposes a bounded catch-up rate. The availability map describes the next window, while published/read figures describe the last closed window. The lab assumes available controllers, leader reads, ELR disabled, preserved disks and synchronous writes to current ISR members. [Election and replication](https://kafka.apache.org/44/design/design/#replication) · [Eligible leader replicas](https://kafka.apache.org/44/operations/eligible-leader-replicas/)

## Independent destinations and disconnects

With ten source IDs and two independent observers each processing two IDs/s, the first window completes **two IDs at all destinations**, records **four handler completions** and leaves **eight IDs**, or **sixteen copies**, outstanding. Adding subscribers increases the work per publication.

| Intervention | Result |
| --- | --- |
| Disconnect a MongoDB observer | Its cursor stops and later resumes from the saved position. This reference assumes the required history is always available. [Change streams](https://www.mongodb.com/docs/manual/changeStreams/) |
| Slow a connected Redis subscriber | Its client-side work buffer grows according to the difference between notification and handler rates. This case assumes enough client memory. |
| Disconnect a Redis subscriber | It misses new publications. The reference also discards unprocessed volatile client copies on disconnect. The first closed window after the outage records those losses. [Redis Pub/Sub](https://redis.io/docs/latest/develop/pubsub/) |
| Change subscriber count | New subscriptions start with future publications. Removing a recently added subscription retires its outstanding copies and tracks them separately. |

The first subscriber stays subscribed across the run. Under equal quotas, FIFO processing and common connectivity, its outstanding balance covers all IDs still due to at least one subscriber. An ID completes when its remaining destinations finish. Losing a required copy makes that ID incomplete. Lost copies and incomplete IDs have separate counters. Clearing buffered copies can produce more losses in a window than new IDs.

## Clock, reconfiguration and conservation

Pausing freezes virtual time. Setting production to zero with the clock running drains existing work. Setting consumption to zero accumulates it. Changes to rates, readers and routing apply to the next window. The ceiling reflects current configuration while observed consumption refers to the last closed window. Reset clears clock, history, positions and counters and preserves the selected parameters.

Each series holds up to 24 backlog samples, per-position totals and the current window’s at most 100 IDs. At a window boundary, published IDs are accounted for by completed, lost and pending IDs. For Kafka refusals use its offer equation above. Fan-out copies use a different unit and may exceed publication count.

## Bursts with the same mean

At a constant rate the selected value is each second’s input. In burst mode a cycle offers four times that value over four seconds, with at most 100 per window. At a mean of 10/s the sequence is 40, 0, 0, 0. At 70/s it is 100, 100, 80, 0. At 100/s all four windows are full. Changing rate mid-cycle preserves its phase and already-assigned IDs.

| Mean | Arrival pattern | Backlog after seconds 1, 2, 3 and 4 at balanced capacity 4/s |
| --- | --- | --- |
| 10/s | Constant | 6, 12, 18, 24 |
| 10/s | Burst | 36, 32, 28, 24 |
| 4/s | Constant | 0, 0, 0, 0 |
| 4/s | Burst | 12, 8, 4, 0 |

At 4/s the group absorbs a complete burst cycle and IDs still wait during three windows. The chart retains 24 samples of logical offers and completions, also available as exact table values. A zero point represents the initial state.

## Predicting time to drain

Assume future input zero, unchanged assignments, capacity and connectivity. For a shared queue, divide backlog by total quota and round up. For Kafka, add the backlog of each reader’s partitions, divide by its rate, then take the longest time. A partition with pending work and no leader must recover first. For independent subscriptions, the slowest remaining destination controls the finish. Redis buffer losses are counted separately. A drain estimate is a future duration in virtual seconds. An individual ID’s wait requires its arrival and service timestamps.

## When can another Kafka broker increase throughput?

Open **Experimentar 1 × 2 brokers**. Start with four partitions, four readers at 4/s, 12 offers/s and a single broker allowing 4 KiB/s of reads. Each record is 1 KiB. The readers use one quota principal. In Kafka a user, client ID or configured combination identifies a quota. The consumer group assigns partitions. [Network bandwidth quotas](https://kafka.apache.org/43/design/design/#network-bandwidth-quotas)

| Change | Observation after the next window |
| --- | --- |
| One broker leads all four partitions | It serves four IDs/s and adds eight pending/s. |
| Select two brokers with four partitions | Each physical leader supplies 4 KiB/s. Consumption reaches eight IDs/s and backlog grows by four/s. |
| Route all new keys to P0 | Other partitions may first drain old work. Afterwards one leader serves new input at four/s. |
| Increase only replication factor | Another copy can preserve availability on outage. Normal reads in this profile still go to leaders. |
| Stop a broker | The closed window’s counter names the broker that actually served it. Later windows follow the election. |

With stable round-robin keys each partition receives an equal input fraction. A reader handling three partitions at 2/s can reserve two-thirds of a record/s for each. A broker similarly divides read quota across its led partitions. The smallest resulting share multiplied by the partition count limits sustainable balanced input.

The lab schedules integer record reads across up to six virtual seconds. Each window respects reader and broker credits. Slots for empty partitions can be reused for other pending work. For five partitions, four readers at 1/s and a physical leader serving 2 KiB/s, balanced arrivals of 2/s keep backlog bounded. This calendar is a simulator policy. Real quotas apply to actual bytes and timing. The ceiling assumes enough work in the partitions reachable by the readers. The drain bound with limited bandwidth follows the most loaded reader or broker. Compression, mixed sizes, I/O latency and follower fetches require additional inputs.

## Recovering a lagging replica

Open **O broker voltou. Quando ele pode assumir?**. P0 starts with leader B1, follower B2, 4 offers/s, RF 2 and minimum ISR 1. Stop B2 and let B1 accept writes. Restart B2 and inspect both log ends. Catching up at 2 positions/s while accepting 4/s leaves B2 increasingly far behind. Set production to zero to let it reach the leader. In this profile only then does it rejoin the ISR and become eligible for a clean election.

Consumer lag measures group position against the log. Replica lag measures what has reached the follower’s disk relative to the leader. The catch-up limit applies only to lagging copies. Newly admitted records reach all current ISR members within the window. Real replication is asynchronous and fetch timing influences ISR membership. [Replication design](https://kafka.apache.org/43/design/design/#replication) · [Replica lag settings](https://kafka.apache.org/43/configuration/broker-configs/#brokerconfigs_replica.lag.time.max.ms)

**Histórico do cluster** retains the last twelve changes of leader, ISR, replica state or write availability. Stopping and restarting while paused creates two interventions at one virtual second. Switching topics captures the newly selected topic, which keeps independent consumption history.

## Two measurements on the same scale

Record eight full virtual seconds, change one condition and repeat. Both intervals use the same chart scale. The CSV gives three protocol-specific counters for each second. Kafka exports accepted, read and refused IDs.

With three brokers, four partitions and 12 balanced offers/s, B1 receives six/s across P0 and P3. B2 and B3 each receive three/s. At 4 KiB/s per broker and 1 KiB per record, the group reads 4 + 3 + 3 = 10 IDs/s. B1’s partitions gain two pending/s. Balanced input can remain stable only up to 8/s because B1 receives half. Unused bandwidth at B2 and B3 is unavailable to B1.

| Brokers | Read during 100 virtual seconds | Pending after 1,200 offers | Sustainable balanced input |
| ---: | ---: | ---: | ---: |
| 1 | 400 | 800 | 4 IDs/s |
| 2 | 800 | 400 | 8 IDs/s |
| 3 | 1,000 | 200 | 8 IDs/s |
