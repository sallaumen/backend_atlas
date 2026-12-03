# Routing a RabbitMQ publication

Open **Distribuição → RabbitMQ**. The source cycles through five routing keys. Change the exchange, bindings or number of queues to project the route of any ID in this run, including an ID that has left the recent sample.

For a topic exchange, the example binds A to `pedido.*` and B to `pedido.#`. **Duas filas** gives each binding a separate queue. **Uma fila · dois consumidores** points both bindings to the same queue. In this simulation two connected, equally eligible consumers alternate. Priorities, outstanding deliveries and prefetch affect distribution on a broker. [Exchanges and bindings](https://www.rabbitmq.com/docs/exchanges) · [Consumers](https://www.rabbitmq.com/docs/consumers)

| ID | Routing key | Matching bindings | Two queues | One shared queue |
| --- | --- | --- | --- | --- |
| M001 | pedido.criado | A and B | A and B | Consumer A |
| M002 | pedido.pago | A and B | A and B | Consumer B |
| M003 | pedido.pago.br | B | B | Consumer A |
| M004 | estoque.baixo | None | Unroutable | Unroutable |
| M005 | pedido | B | B | Consumer B |

Four publications have a route. They create six copies across the two separate queues or four in the shared queue. A publication that matches two bindings to the same queue reaches that queue once. [One copy per destination queue](https://www.rabbitmq.com/docs/e2e)

## Three exchanges

- A **direct** exchange uses an exact routing key. Here `pedido.*` would match those literal characters. **Usar exemplo direct** selects `pedido.criado` and `pedido.pago`.
- A **topic** exchange splits keys on dots. `*` matches one segment and `#` matches zero or more. The key `pedido` matches `pedido.#`. The key `pedido.pago.br` matches `#.pago.#`.
- A **fanout** exchange routes to every bound queue. Clearing a binding field removes that binding. Clear both fields and the exchange has no destinations.

The editor accepts up to 12 segments and 120 bytes per binding. Changing the layout replays the projection from the first ID under the selected configuration. Each routing key is a deterministic function of its ID.

## Why can the producer receive an ACK for M004?

Use the topic example and select M004 under **Acompanhar ID**. Assume an existing exchange, an available channel, successful broker processing and no alternate exchange.

| mandatory | Publisher confirms | Signals received for an unroutable publication |
| --- | --- | --- |
| On | On | `basic.return` with NO_ROUTE, then `basic.ack` |
| On | Off | `basic.return` with NO_ROUTE |
| Off | On | `basic.ack`. The exchange discarded the publication. |
| Off | Off | No signal |

The confirm reports that the broker handled the publication. For a routed publication this includes acceptance by every destination queue. A consumer ACK acknowledges a specific delivery on the consumer’s channel. The diagram shows producer signals in order and the projected consumer assignments. Disk durability, confirmation latency and handler failure are separate experiments. [Publisher and consumer acknowledgements](https://www.rabbitmq.com/docs/confirms) · [Unroutable publications](https://www.rabbitmq.com/docs/publishers)
