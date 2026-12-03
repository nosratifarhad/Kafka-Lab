# Kafka Visual Lab

**An interactive Kafka sandbox that runs offline in your browser.**

Follow a batch from producer to partition leader, watch followers replicate it, and see consumer lag change as offsets are committed. Stop a broker or slow replication, then trace the effects through the topology, partition data, and event journal.

![Kafka Visual Lab dashboard with a selected partition and its producer, replica, and consumer links highlighted](docs/kafka-lab.png)

## Quick start

1. Download or clone this branch and open [`index.html`](index.html) from your local copy in Chrome or Firefox.
2. Select **Run** to start the simulation or **Step +1s** to advance one simulated second at a time.
3. Select a producer, partition replica, or consumer in **Live topology** to highlight its connections. Select a broker header to stop or recover that broker.
4. Drag a producer, broker header, or consumer to rearrange the graph. You can also focus one of these nodes and use **Shift + arrow keys**. Drag empty space to pan a zoomed graph, or select **Reset layout** to restore the original positions.

The lab uses plain HTML, CSS, and JavaScript and runs directly from the file. To serve it over HTTP instead, run this from the project directory and open [http://localhost:8080](http://localhost:8080).

```sh
python3 -m http.server 8080
```

## Experiments to try

| Experiment | What to do | What to watch |
| --- | --- | --- |
| Grow lag, then catch up | Apply **Lag growing**, select **Run**, and let the simulation advance through a few commit intervals. Then apply **Catch up**. | **Consumer lag** rises when producers outpace consumers. It falls as consumers drain the backlog and commit their progress. |
| Follow a leader election | Start with the default cluster. Apply **Leader failure** and open **Kafka data → Replication / ISR**. | A broker goes offline. Partitions it led elect an available in-sync replica when controller quorum is present. Search **Event journal** for `Leader elected`. |
| Put pressure on acknowledgments | With the default cluster configuration, select **Recover all** and set **Produce / producer / sec** to 30. Apply **ACK blocked by ISR** and advance the simulation. | With `acks=all`, a write can be rejected when the in-sync replica count falls below `min.insync.replicas`. Compare **Rejected**, the journal, and the replica state. |
| Lose a leader without controller quorum | From a fresh page, apply **Leader failure without quorum**. Inspect **Kafka data → Replication / ISR**, then select **Restore quorum** in **Internal systems lab → KRaft**. | Affected partitions show **NONE** until quorum is restored. With a live ISR replica, they elect a leader while the stopped broker is still offline. |
| Consume without committing | From a fresh page, apply **Lag awaiting commit** and advance at least five seconds. Select **Commit** in **Settings → Traffic settings**. | Consumer positions advance while committed offsets stay put. The **Awaiting commit** portion of **Consumer lag** grows and clears on a manual commit. |
| Build and drain a broker queue | From a fresh page, apply **Broker backpressure** and step several times. Then set **Produce / producer / sec** to zero and keep stepping. | **Internal systems lab → Broker → Request queue** grows as 50 records arrive per tick and the I/O handler processes up to 10. The queue drains after production stops. |

## Run scenario checks

1. Open **Live topology → Scenario checks** and choose a case. The menu groups the checks by Kafka feature and labels normal, edge, and combined cases.
2. Select **Run on a fresh cluster**. This replaces the current simulation state with the case's initial settings, runs its steps, and reports each pass or failure with its simulated time.
3. Use the selected data and internals views, **Consumer lag**, and **Event journal** to inspect the resulting state. Select **Step +1s** to continue from there, or rerun the case to start again.

The 56 cases cover routing, queue capacity, ACK and retry behavior, replication and quorum, consumer groups, offsets, lag, transaction isolation, retention, and compaction.

### Combined regression checks

Select **Combined regressions** in the case menu to test interactions across the simulation.

| Case | Expected result |
| --- | --- |
| **ISR drops between append and ACK** | The producer's ACK fails, and the appended record remains in the log. |
| **Recover a leader by restoring quorum** | Restoring controller quorum elects an in-sync replica while the old leader remains offline. |
| **Rebalance one group during another group’s reads** | The other group continues reading. The new owner in the rebalancing group starts from the committed offset. |
| **Transactional commit waits for the slow partition** | The commit stays pending until the writes on both partitions reach their high watermarks. |
| **Restart after retention overtakes the checkpoint** | The next fetch resets to the earliest retained offset. Committing clears the expired part of lag. |
| **Aborted tombstone preserves the previous value** | Compaction preserves the previous value, which remains visible to read-committed consumers. |
| **Replication backlog moves through consumption and commit** | Lag moves from replication to ready to read to awaiting commit, then clears. |

## Follow a record

1. Open **Kafka data → Trace a record**, choose a topic, and enter a value with an optional key.
2. Select **Send record** to submit one write directly to the simulated leader with the current `acks` setting. A repeated key stays on the same partition within its topic. An empty key uses round robin within that topic.
3. Use **Step +1s** or **Run** to see when replication acknowledges the write and which consumer in each group reads it. The partition log marks the record's offset with its trace ID.
4. Use **Show in topology** to highlight the partition's connections, or **Filter event journal** to see only that record's events.

## Compare transaction isolation

1. In **Internal systems lab → Delivery semantics**, select **Begin transaction** and **Write test batch**. The test batch goes to T0 / P0. To trace a custom record, use **Add to transaction** in **Kafka data → Trace a record**.
2. Select **Read committed** and step the simulation. In **Partition logs**, compare **HW** (high watermark) with **LSO** (last stable offset). Replication can advance HW while the open transaction holds LSO at its first offset.
3. Switch to **Read uncommitted**, select **Replay in group 0**, and step again to read the open records. Then abort and replay with **Read committed** to see those offsets skipped. Try committing a new transaction to see its records become readable in both modes.

The lab publishes a commit or abort decision when all participating writes reach their high watermarks. It represents Kafka's transaction markers as metadata on the affected offsets.

## Watch a consumer group rebalance

1. Advance until the group is **Stable**, then select a consumer in **Live topology** and note its assigned partitions.
2. Select **Stop consumer** and step through the rebalance delay. Only that group pauses. The topology reconnects each partition to its new owner when the next generation starts.
3. Check **Kafka data → Consumer groups** for owners, positions, and committed offsets. A partition that moves to a new owner resumes from its committed offset, so it can replay uncommitted work. Select **Resume consumer** to bring the member back.

The lab uses round-robin assignment across the online members in each group.

Under **Scenario checks → Consumer groups and offsets**, run the membership cases to verify group generations, partition ownership, and progress.

| Case | Expected result |
| --- | --- |
| **New member takes a partition** | The next generation assigns a partition to the new member. |
| **More consumers than partitions** | Extra members remain online without an assignment. |
| **Empty group, then member returns** | Reads stop when the last member leaves and resume when it returns. |
| **Zero-delay rebalance** | Ownership changes without advancing the simulation clock. |
| **Membership changes during rebalance** | A new membership change restarts the delay. The next generation assigns partitions to the members online when it completes. |

Use **Combined regressions → Rebalance one group during another group’s reads** to check group isolation and replay from the committed offset together.

## Compare retention and compaction

1. In **Kafka data → Trace a record**, send two different values with the same key and topic. Step to replicate them.
2. In **Internal systems lab → Storage**, select **Run compaction**. **Partition logs** mark the older version's offset as a gap and show the latest value. The surviving offsets keep their original numbers.
3. Select **Tombstone (null value)**, send the same key again, and step to replicate it. Run compaction to remove the previous value. Advance through **Tombstone grace** and run compaction again to remove the tombstone.
4. Use **Run retention** to remove records from the start of each partition log. Compare the **Start** offset with the interior gaps left by compaction.

Compaction works on keyed records sent from **Trace a record**. The simulation measures tombstone grace from append time and compacts records below the last stable offset. Consumer lag still measures the distance between offsets, while **Records retained** counts the surviving records.

## Diagnose consumer lag

The **Consumer lag** panel keeps the total trend and shows its breakdown for the latest sample. Hover over the chart or use the arrow keys to see the breakdown at an earlier time.

| Component | What it counts |
| --- | --- |
| Replication | Offsets above the high watermark |
| Ready to read | Readable offsets the consumer position has yet to reach |
| Awaiting commit | Available offsets between the committed offset and the consumer position |
| Waiting for transaction | Replicated offsets held behind the last stable offset in **Read committed** mode |
| Skipped or expired | Offsets before log start, gaps from compaction, and aborted offsets skipped in **Read committed** mode |

The components add up to committed lag for the selected group. Try **Slow replication**, then lower the consumer rate or turn off **Auto commit** to see which component grows.

## Where to look

| Panel | What you can inspect or change |
| --- | --- |
| **Settings** | Build a cluster with different broker, topic, partition, and replication counts. Tune acknowledgments, retention, consumer groups, and commit timing. |
| **Live topology** | Follow produce, replica, and consumer data paths. Highlight connections by selecting a node, zoom into dense graphs, and run experiment presets alongside the graph. |
| **Kafka data** | Inspect partition logs, consumer positions and committed offsets, leader assignments, replica offsets, and the in-sync replica set (ISR). |
| **Internal systems lab** | Inspect producer batching and compression, broker queues and cache, log storage, consumer polling, KRaft quorum, and transaction behavior. |
| **Event journal** | Search messages or sources, filter by severity, and pause the feed to inspect events while the simulation runs. |
| **Consumer lag** | Explore committed lag across all groups or a single group. Pick a 1-, 5-, or 15-minute simulation window and compare the latest, average, and peak values. Hover over the chart or use the arrow keys to inspect a sample. |

## How the pieces connect

```mermaid
flowchart LR
    Producer["Producer"] -->|Append records| Leader["Partition leader"]
    Leader -->|Replicate records| Followers["Follower replicas"]
    Leader -->|Serve records below the high watermark| Consumers["Consumer group"]
    Consumers -->|Commit progress| Offsets["Committed offsets"]
    Leader -->|Log end offset| Lag["Committed lag"]
    Offsets -->|Group checkpoint| Lag
```

The **log end offset (LEO)** is the next write offset. Consumers can read records at offsets below the **high watermark (HW)**. The **committed offset** is the group's checkpoint. For each partition, the lab calculates committed lag as `max(0, LEO − committed offset)` and sums it across the selected group's partitions. **All groups** sums those totals.

Kafka Visual Lab uses a simplified, discrete model of Kafka behavior. Counters and timestamps describe the simulation, and timing is illustrative.

## Project files

| File | Responsibility |
| --- | --- |
| [`index.html`](index.html) | Dashboard markup and entry point |
| [`dashboard.css`](dashboard.css) | Responsive dashboard and monitoring styles |
| [`core.js`](core.js) | Simulation clock, cluster state, records, replication, offsets, and topology |
| [`lab.js`](lab.js) | Internal pipelines, transaction experiments, and interactive controls |
| [`monitoring.js`](monitoring.js) | Lag sampling, chart interaction, and event journal |
| [`record-trace.js`](record-trace.js) | Single-record routing, lifecycle timeline, and trace controls |
| [`transactions.js`](transactions.js) | Transaction lifecycle, last stable offsets, and consumer isolation |
| [`consumer-groups.js`](consumer-groups.js) | Group membership, rebalance timing, and partition ownership |
| [`log-storage.js`](log-storage.js) | Keyed record storage, compaction gaps, and retention |
| [`scenario-checks.js`](scenario-checks.js) | Repeatable scenario setup, simulation steps, and pass/fail results |
