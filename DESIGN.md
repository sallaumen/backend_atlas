# Designing the lab

A study starts with a system-wide question, then narrows to the evidence for one delivery. The interface keeps the source clock, selected service and units visible as a reader moves between those views. The real ingestion labs give each protocol an independent workspace.

## What each view explains

| View | Question it answers |
| --- | --- |
| Throughput | Which services accumulate pending work, and where does it accumulate? |
| Failure inspector | Where did this business ID go, and which action could recover it? |
| Distribution | Which destination receives a key? How much work reaches each destination? |
| A/B replay and timeline | At which command did two delivery models diverge? |
| Broadway study | What counts as a durable effect, and when may this consumer acknowledge it? |
| Notebook and guides | Which assumptions explain the observation, and where are they implemented? |

## Reading the instruments

Every time series names its event, unit and observation window. An incoming publication, a finished business ID and a delivered fan-out copy are distinct counts. A configured reader ceiling is a reference. A closed one-second window contains an observation.

The throughput matrix uses a common scale. **Total** starts at zero pending IDs. **Change** uses the first available observation in the window as its baseline. The one-second delta is the most recent change. The inspector also exposes the numeric series so a reader can check a graph against its underlying values. [Capacity model and units](docs/vazao.md)

The reservation studies expose three separate readings. A publication confirm is feedback from the broker. The reservation count measures effects for the current order. Batch receipts and quarantine show recent activity for the selected source. An unavailable database reading stays distinguishable from an observed zero. [Reservation studies](docs/broadway.md)

## Color, type and motion

| Meaning in the throughput model | Additional visual evidence |
| --- | --- |
| Publications, blue | Bars and an IDs/s unit |
| Completions, green | Line and the number of finished IDs |
| Backlog, ochre | Pending count and signed change |
| Failure or loss, red | An action or state label at the point of failure |

Atkinson Hyperlegible Next is bundled locally. IDs, offsets and other position-sensitive values use monospace type. Rapidly changing counts use tabular digits. Charts retain numeric readings, route direction and named destinations under reduced motion. Keyboard focus has a visible state, and interactive controls keep their native semantics. [Font license](priv/static/assets/fonts/OFL.txt)

The virtual source clock and the guided replay control different things. Pausing the source freezes the entire tab's traffic. Pausing a scenario lets a reader examine the command journal while the source continues. A scenario with a different initial condition opens a separate room. [Per-tab clock and navigation](docs/conexao-da-aba.md)

## Implementing a new instrument

- Define the event and its unit in the model first. Label whether a value is cumulative, per window or a configured limit.
- Keep the selected service and configuration stable across LiveView patches. Bound historical windows so a long-running room remains readable.
- Provide a numeric or textual representation for charts. Pair state color with labels, shapes or explicit counts.
- Test each control with the keyboard, with reduced motion and at a narrow viewport. Test dense tables and attribution maps on a wide screen.
- Keep broker-specific protocol controls and source code inside the corresponding study. Business validation and storage outcomes can be reused.

The shared [foundation stylesheet](priv/static/assets/foundation.css) handles layout, type and focus. [Studio](lib/backend_atlas_web/live/studio.ex) supplies the lab navigation and playback controls. [TrafficStrip](lib/backend_atlas_web/live/traffic_strip.ex) displays the same room clock across the simulation views. [Browser regression tests](qa/README.md) cover navigation, mobile width, playback and protocol interactions.
