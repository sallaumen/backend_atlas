# When a browser tab loses its connection

When a LiveView loses contact with its room, the **Conexão com a sala interrompida** banner appears and the screen keeps its last readings. The room can keep advancing. A second connected tab can observe the next readings while the first one is offline. The notebook monitor shows the same warning.

The client reconnects automatically. Returning to a room that still exists restores its current clock and settings. Pausing the simulated source, stopping a broker or interrupting a consumer leaves the browser connected so you can observe that intervention. [Phoenix LiveView lifecycle events](https://hexdocs.pm/phoenix_live_view/bindings.html#lifecycle-events)

The browser test closes the Phoenix WebSocket in one tab and watches the room from a second tab. It checks that the first screen stops updating independently and catches up after reconnection. [Playwright WebSocketRoute](https://playwright.dev/docs/api/class-websocketroute)
