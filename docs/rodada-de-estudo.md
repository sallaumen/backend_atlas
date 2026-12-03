# Simulator study log

This record covers the integrated simulator study on December 2–3, 2026. The times below follow the original two-hour run. Results describe that revision of the simulator. Current reproduction commands are in the [QA guide](../qa/README.md).

| Time | Study | Change and observed result |
| --- | --- | --- |
| 23:36 | Guide and notebook | The guide opened RabbitMQ/Kafka at the post-effect crash. The notebook opened SQS/Redis offline. Both browsers preserved the original tab’s pause and restored the position after reload. |
| 23:37 | Failure trace | Per-ID cost included deliveries and returns. For one poison ID, WebKit observed 2 deliveries/1 return in RabbitMQ and 6/6 in Kafka. Six domain cases included a 75-phase trace. |
| 23:38 | Wait-time index | Bounded state tracked oldest pending age and completion percentiles. At virtual second 1,001, M4005 had waited 600 seconds. A per-ID reference model checked six topic sizes. |
| 23:40 | Kafka distribution | Search and selection pinned an earlier ID outside the last six rows. M001 kept its key and offset when switching between shared and independent groups in both browsers. |
| 23:41 | Quarantine | Redriving one selected item preserved the others. WebKit checked focus and removal after repair at 320, 390 and 1440 px. Envelope generation guarded against repeated redrive. |
| 23:42 | Wait-time inspector | Oldest pending ID and completion P50/P95 reflected different Kafka and MongoDB waits. WebKit exercised keyboard reading and six widths. |
| 23:46 | Tracing one ID | The comparison preserved the selected ID in the URL while showing deliveries, returns and outstanding copies in all five rows. WebKit checked two IDs at nine widths. |
| 23:52 | Direct selection | Initial HTML selected the queried profile before the WebSocket connected. Throughput opened the selected instrument and the failure row exposed its service controls. |
| 23:55 | Kafka availability | Both browsers exercised RF, minimum ISR and per-broker outages. RF 1 lost a leader. RF 2 elected a new one. Reads could continue even while writes were blocked. |
| 23:56 | RabbitMQ and MongoDB | The browsers exercised post-effect crash, redelivery and deduplication. In MongoDB one disconnected cursor lost its resume history while another stayed current. |
| 23:59 | SQS and Redis | Browser journeys distinguished the SNS subscription DLQ from the SQS work-queue DLQ. Redis delivered the same ID for overlapping channel and pattern subscriptions. Reconnection saw only new publications. |
| 00:00 | Room recovery | A longer run found a source restart during code changes. The room saved a confirmed in-memory copy without PIDs or timers. A restart test recovered the same clock, publication, pause and SQS configuration. |
| 00:05 | Kafka read budgets | At four partitions/readers and 4 KiB/s per broker, one physical leader read four IDs/s and two distributed leaders read eight. An exhaustive check covered 144 configurations, per-reader limits, per-broker limits and backlog conservation. |
| 00:06 | RabbitMQ routing | Two editable bindings worked for direct, topic and fanout exchanges. Both browsers tested the three exchanges, four mandatory/confirm combinations and six widths. |
| 00:08 | A/B diagnosis | The first divergence linked to the original ID and action. In WebKit the crash before ACK led to frame 9 with two effects in one destination and one in the other. |
| 00:11 | Study recipes | Seven repeatable initial conditions included a lost confirm and an election under minimum ISR. Six browser journeys covered independent opening, resumption and recipe conditions. |
| 00:14 | Timeline | Filters by ID and category identified the same event, preserved position and allowed keyboard jumps. Review removed a 50 px clipping issue at a 320 px viewport. |
| 00:16 | Throughput inspector | Each protocol exposed its own counts and units alongside the reference capacity. A quorum outage remained visible on switching service. Review included six widths and Axe. |
| 00:18 | SQS receipt race | For the same ID, R1 and R2 expired, handlers produced effects at t+5 and t+7, and R3 deleted at t+9. |
| 00:23 | Measuring a change | An eight-second measurement survived pause and navigation. Chromium and WebKit recorded four and eight reads/s before and after distributing Kafka leaders. |
| 00:25 | Classic and quorum | Independent channels sent the same load to two queues. Six browser cases covered loss of the classic queue’s host, quorum election and return with intact disks. |
| 00:29 | Kafka scheduler and Redis membership | A reference examined a configuration advertised as sustainable that actually gained backlog. The corrected calendar held one pending item to t+2000 and passed 900 configurations of 400 seconds. Redis preserved logical subscriber counts and filters across removal and re-addition, with a new connection generation. |
| 00:32 | Replica recovery and SQS heartbeat | Restarting a lagging broker preserved its log distance until catch-up. Heartbeat renewed a receipt during a long handler and produced one effect. Both browsers exercised the studies. |
| 00:40 | CSV | The chart and export exposed eight per-second samples per recording and marked configuration changes. Both browsers read all sixteen exported Kafka samples in the 4/s and 8/s recordings. |
| 00:42 | Kafka history | Twelve recent changes covered leaders, ISR, copies and writability. Two interventions in the same virtual second survived reload. Two domain cases checked order and history bounds. |
| 00:44 | Protocol pairing | Two simulated services accepted independent interventions from the same source. Both browsers covered five profiles, six widths from 320 to 3440 px, four intervention journeys and a return to the guided recipe. |
| 00:46 | DLX target | Stopping the target, removing a binding or losing the internal confirm produced distinct outcomes. Browser cases checked default loss, quorum-source retention and duplicate protected delivery. Three tests checked counts over 6,000 transitions. |
| 00:48 | Panel selection | Switching RabbitMQ → MongoDB → RabbitMQ with the source paused restored the DLX subpanel and its configuration in both browsers. |
| 00:52 | Delivery trace | Arrows identified producer, queue and consumer, distinguished local operations from network signals and preserved ordering within the same second. Equivalent trace text was available to assistive technology. |
| 00:55 | Projections and load | A test compared 288 sustainability projections and 576 limits against the reconfigured model. A 7,200-second load run checked all 720,000 publications during broker and reader outages. |
| 00:58 | Redis output buffer | A dedicated connection separated server output from client notifications. Both browsers observed a disconnect with 18 KiB pending, another active subscriber and subsequent client backlog on a free network. |
| 01:00 | Accessibility | Review corrected accessible names and definition lists in the guide, RabbitMQ and Redis instruments. Axe exercised six open panels at 390 px. |
| 01:04 | Notebook and Redis burst | New diagnoses covered instantaneous versus sustainable throughput and DLX rejects, copies and confirms. With the socket stopped, M016 hit the cutoff. Sixteen server notifications were discarded and 84 subsequent offers found the subscriber offline. |
| 01:07 | Channel generations | M001 arrived as C1/G1 tag 1 and again as C1/G2 tag 1. It could also arrive as C2/G1 tag 3 after two earlier deliveries on C2. The trace named the delivery covered by the ACK. |
| 01:10 | Protocol overview | The five-row overview kept each protocol’s units. Both browsers retained simultaneous RabbitMQ and Kafka outages across navigation and reload, then restored the paused capacity view. |
| 01:11 | Recipe navigation | WebKit opened 13 notebook recipes at 390, 990 and 1366 px. In all 39 cases the expected instrument was visible below the fixed header without overflow. |
| 01:15 | Broker map | The selected Kafka broker’s detail now controlled power. Both browsers stopped B2 and observed P1 elect B3, with the affected write status alongside the leadership change. |
| 01:19 | Keyboard overview | Switching to the five protocols retained focus on the matching control. Chromium and WebKit used keyboard only at 320 px. |
| 01:25 | Two repeatable outages | The guide and notebook started classic/quorum with N1 down and SQS FIFO with a cut targeting M001 before the first offer. Quorum confirms continued and FIFO redelivered M001 at t=4 s in both browsers. |
| 01:27 | Anchor clearance | The FIFO target had landed 77 px behind fixed controls at a 990 px viewport. After adjustment, WebKit opened all 15 recipes at three widths with every target visible. |
| 01:30 | Kafka service capacity | Three empty clusters each took 12 offers/s across four partitions for 100 seconds. One, two and three brokers read 400, 800 and 1,000 records, with 800, 400 and 200 still pending. [Inputs and workload math](vazao.md) |
| 01:32 | Source distribution | A second Phoenix instance started from the extracted sources. 106 Chromium/WebKit cases passed. Six targeted cases covered the repaired anchor and new recipes in a new extraction. 196 ExUnit tests, formatting, compile checks, Credo and Dialyzer passed on that revision. |

## Continuous browser observation

One Chromium tab visited seven pages for 114 minutes, from 23:37 to 01:31. Across 150 source readings it recorded four alerts while the code was being edited. At 23:47 the observed clock went from 523 seconds to 0, and at 23:53 it went from 261 to 34. Connection waits exceeded 12 seconds at 23:47 and 00:12. There were no further alerts after 00:12. The final reading was 5,465 virtual seconds and 54,650 publications.

The recovery test deliberately terminates an OTP room and verifies its clock, pause and configuration after restart. A separate browser test cuts one tab’s WebSocket while another observes the source, then reconnects to the same room. The long observation included the faults that motivated those checks.
