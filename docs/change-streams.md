# MongoDB change streams and resume tokens

Open **Vazão ao vivo → MongoDB Change Streams → Testar cursor e retomada** in the simulator. The expandable MongoDB row on the delivery failures page opens the same experiment and preserves the cursors for this browser session.

## Reading a cursor

Every source event represents a majority-committed collection write on a replica set. Each observer has a separate cursor. With ten writes per second and two observers that process two changes per second each, each observer falls eight changes further behind every second. Both have to process a change for both destinations to be current. [MongoDB change streams](https://www.mongodb.com/docs/manual/changestreams/)

The application saves its **checkpoint** after applying the effect. It also saves an invalidate token when the stream closes without applying a business effect. In the diagram, T023 denotes the token for M023. Actual tokens are opaque and appear in the event’s `_id`. A cursor added during a run starts at the current end. **Início** marks the initial position before the first write. [Resume tokens](https://www.mongodb.com/docs/manual/changestreams/#resume-tokens)

**Histórico disponível** shows the part of the oplog the simulator retains. Pick a window of 12, 60 or 240 writes. Increasing it preserves more future changes. In a deployment, the write rate, oplog size and configured minimum retention determine how far back an observer can resume. [Oplog retention](https://www.mongodb.com/docs/manual/core/replica-set-oplog/)

## Four experiments

| Scenario | Action | Expected observation |
| --- | --- | --- |
| Independent observers | Use two cursors, one write/s and two reads/s. Disconnect only the first cursor. | The second advances. The first holds its checkpoint and catches up from that token while the necessary history is available. |
| Crash after writing | Choose **Cair após o efeito** on cursor 1. After the crash, choose **Retomar do token**. | The effect was applied before the checkpoint advanced. Reading again adds one effect and one repeat at that destination. |
| Idempotent destination | Enable **Deduplicar por ID** only for cursor 2 before the next change. Crash both after the effect and resume both. | Both reread. Cursor 1 repeats the effect. Cursor 2 finds the ID recorded atomically with its first effect and counts one prevented repeat. |
| Expired history | Select 12 writes. Leave one cursor offline until its token falls out of the window. Try to resume. | **Histórico insuficiente** appears. **Reabrir no fim** starts a new subscription at the current end and counts positions skipped. |

A successful `resumeAfter` requires enough history to locate the operation identified by the token. Opening at the end is an explicit operator decision. Skipped positions measure missing checkpoints. Restoring application state may require reconciliation. [Resuming after a change](https://www.mongodb.com/docs/manual/changestreams/#resumeafter-for-change-streams)

## Recreating a collection with the same name

Open **Mesmo nome, outra coleção** in the guide or notebook. Two observers watch `estudo.pedidos`. Before the first new write, the lab drops and recreates the collection. The old stream observes `drop` and `invalidate`, then closes. A lagging observer may first read retained writes from the original collection. The diagram shows G1 and G2 for the two distinct collection UUIDs. Only data writes contribute to the effects counter. [Invalidate events](https://www.mongodb.com/docs/manual/reference/change-events/invalidate/) · [Collection identifiers](https://www.mongodb.com/docs/manual/core/databases-and-collections/#unique-identifiers)

| Saved token | Action | Result |
| --- | --- | --- |
| Retained invalidate token I001 | Choose **Testar resumeAfter** on cursor 1. | The history exists, but invalidation closed G1. This attempt is refused. |
| Same I001 | Choose **Abrir com startAfter**. | A new stream sees later writes to G2. After the first completed write its saved token changes to a data token T. |
| Expired I001 | Leave cursor 2 closed, select the 12-write window and wait for 12 new writes after the drop. Choose **Abrir com startAfter**. | Resumption lacks the required history. Reopening at the end observes future writes and records skipped positions. |

The lab positions invalidation between the final old write and the first new write. The retention window is expressed in data writes and also bounds DDL markers. Reuse the original pipeline and options when resuming. This experiment watches a single collection. Database- and deployment-wide streams have different invalidation scopes. [Resuming a stream](https://www.mongodb.com/docs/manual/changestreams/#resume-a-change-stream)

## Time and retention

The simulator interleaves reads and writes within a virtual second. An observer reading 100/s keeps up with a 100/s source even with a 12-write window. A disconnected observer can lose the required history during that same second. To drain while the source is idle, set production to zero and keep the clock running.
