# Reviewing the messaging simulator

The traffic room starts with five service profiles, two readers and two Kafka partitions. A reader is an application process. SQS and RabbitMQ distribute queued work among workers. MongoDB and Redis deliver copies to independent destinations. The capacity column shows available parallelism and the diagram identifies the readers currently occupied.

## Fifteen product checks

| Question | How to reproduce it |
| --- | --- |
| Where did the source batch go? | Start a fresh run at 2/s. M001 and M002 appear with the same IDs in all five rows. |
| When is the next batch admitted? | Run the clock. The offered batch uses the configured rate once per virtual second. |
| Which stage is complete? | Pause and choose **Avançar fase**. Compare handler delivery, effect and confirmation. |
| Did another reader increase throughput? | Compare two workers getting distinct SQS IDs with the idle member of a one-partition Kafka group. |
| Are two effects a duplicate? | MongoDB observers can each legitimately apply an effect for one ID. A duplicate requires a repeat at the same logical destination. |
| What survives a disconnect? | Disconnect readers and let a batch arrive. Redis misses one copy per absent subscriber. Queues retain admitted work. |
| Is a fault repeatable? | Reset with the same topology, seed and intervention times. Disable random failures to isolate manual interventions. |
| What happens to an incompatible ID? | Choose **Envenenar próximo ID**. Track the ID into a failure queue, through retries or to a lost subscriber copy. |
| What triggers dead lettering? | Compare the second explicit RabbitMQ handler rejection with SQS receive count and visibility expiry. |
| Does fixing the handler recover quarantined entries? | Repair the handler after isolation. Consumers with retry can progress. Already quarantined copies await redrive. |
| What identity returns from a DLQ? | Choose **Reenviar isoladas**. Track the business ID back to the source and inspect the new SQS envelope generation. |
| How does an independent group behave? | In **Distribuição**, switch the same Kafka batch between independent groups and one shared group. |
| Where does ordering hold? | With three partitions, inspect four automatic publications. Compare repeated keys and their offsets within a partition. |
| Which command changed this ID? | In A/B, inspect a message, select a stage and review the associated action. This also works when several events occur on one tick. |
| Does leaving the lab lose a paused run? | Pause, open the guide or distribution and return. The same tab restores the in-memory transition and paused clock. |

## Interface and motion

The capacity room displays consumption and outstanding work. The failure room displays its path, parallelism, processing and failure destination. **Contratos** changes the row details to guarantees, limits and failure destinations. Expanding a row shows its activity by ID, reader and cycle, with source references. Playback and producer rate use a common control strip. Failure interventions sit with readers, and settings contain the seed, Kafka topology and reset. The layouts adapt at 390 px and wrap navigation at intermediate widths.

The animation samples IDs while counters account for the entire batch. A delivery travels to the reader selected by the domain. Kafka also shows its source partition. Effects, confirmations and failures highlight the reader that performed the transition. With reduced motion, counters and labels expose the same outcomes. Quarantine moves the ID to the failure queue and redrive sends it back. A missed push starts at the channel, while loss of an already-received local copy starts at the reader.

## Domain and presentation boundaries

- The five rows share a virtual clock and source IDs. A deterministic seed schedules outages, retransmission delays and processing failures. Local work can continue while confirmation is delayed. Manual interruption and poison injection also work with randomness disabled.
- Each reader owns a unit of work. Kafka assigns classic-group partitions, and membership changes settle or revoke interrupted work. The inspector bounds live work and recent activity, with a separate count for offers excluded at capacity.
- The engine distinguishes an applied effect, retry at the same destination, lost copy, quarantined item and retired subscription. A post-effect crash can duplicate the effect without minting a new business ID.
- `Observatory.Flow`, `Traffic`, `Delivery`, `Consumer`, `Lane` and `Membership` separate coordination, failure generation, delivery, processing, copy ownership and reader changes. `Projection` prepares board values. The OTP room schedules windows. Controls, rows and diagrams have separate presentation components.
- Distribution separates keyed routing and consumer assignment from presentation. The LiveView handles UI events and URL changes. The message trace is derived in the study context, and the command index connects an observation to its reviewable frame.
- The supervised in-memory cache keeps session state. Public routes share the navigation catalog. Browser tests have their own package manifest and lockfile under `qa/`.

[Validation scope](validacao.md) · [Reproduce the browser tests](../qa/README.md) · [Failure-destination matrix](destinos-de-falha.md)
