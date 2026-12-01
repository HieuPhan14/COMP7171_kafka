# Live Wikipedia edits with Kafka: streaming + consumer-scaling experiment

```
Wikimedia EventStreams (SSE, ~20-30 edits/s)
        │  producer.py   (key = wiki)
        ▼
Kafka topic `wiki-edits`  (1 broker, KRaft, 3 partitions)
        │  consumer group `wiki-dashboard` (consumer.py x N)
        ▼
SQLite (data/wiki.db)  ──►  dashboard.py (Streamlit, refreshes every 3 s)
```

## Setup (once)

```powershell
docker compose up -d
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic wiki-edits --partitions 3 --replication-factor 1
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic wiki-edits
python -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements.txt
```

## Run the demo (one terminal each)

```powershell
.\.venv\Scripts\python producer.py                    # 1. live edits into Kafka
.\.venv\Scripts\python consumer.py --name c1          # 2. consumer in group wiki-dashboard
.\.venv\Scripts\streamlit run dashboard.py            # 3. http://localhost:8501
```

Live rebalance on stage: open another terminal and run `consumer.py --name c2`, then `--name c3`.
Each terminal prints `REBALANCE -> ASSIGNED [...]`, and the dashboard's "Partition assignment" table updates.
Stop one with Ctrl+C and its partitions move back to the others.

See the raw messages and the group from Kafka's own tools:

```powershell
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic wiki-edits --property print.key=true --property print.partition=true
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group wiki-dashboard
```

**If the Wi-Fi dies during the presentation:** `producer.py --replay data\edits.jsonl` replays a recording
(make one beforehand with `producer.py --record data\edits.jsonl`).

## The experiment

```powershell
.\.venv\Scripts\python run_experiment.py --phase-seconds 120 --delay 0.1
```

It uses a new consumer group, adds 1 → 2 → 3 consumers (each one is slowed to 100 ms per message, so at most ~10 msg/s each),
measures lag every 2 s, and writes `results/<group>_summary.md`, `_samples.csv` and `_lag.png`.
Compare with an evenly spread topic by restarting the producer with `--key none` and running it again.

### First result (test run, 45 s phases, 30 Nov 2026 ~20:37)

| Consumers | Produce rate (msg/s) | Consume rate (msg/s) | Lag growth (msg/s) | Partitions per consumer |
|---|---|---|---|---|
| 1 | 30.2 | 9.9 | +20.2 | c1: p0 p1 p2 |
| 2 | 25.8 | 17.7 | +8.1 | c1: p0 p1, c2: p2 |
| 3 | 27.3 | 24.9 | +2.4 | one partition each |

Findings:
1. **Throughput scales almost linearly with consumers** (9.9 → 17.7 → 24.9 msg/s) because partitions are processed in parallel.
2. **But the key causes skew.** Keying by `wiki` puts every Wikidata/Commons edit in the same partition (p1 got ~58% of messages).
   With 3 consumers, p2 drops to 0 lag but p1 keeps growing: one consumer cannot go faster than its one partition.
   Adding a 4th consumer would not help either. **Partitions cap parallelism: max useful consumers = number of partitions.**
3. Rebalancing pauses consumption for a few seconds (see the small bump at each dashed line).
4. Trade-off: the `wiki` key keeps per-wiki ordering; `--key none` balances load but loses that ordering.

## Files

| File | Role |
|---|---|
| `docker-compose.yml` | single Kafka 3.9 broker in KRaft mode |
| `producer.py` | Wikimedia SSE → Kafka, with key choice, record/replay |
| `consumer.py` | group member; logs rebalances, slow-mode `--delay`, writes to SQLite |
| `dashboard.py` | Streamlit live charts, lag per partition, assignment table, rebalance log |
| `run_experiment.py` | automated 1→2→3 consumer scaling experiment |
| `common.py` | config, SQLite schema, lag reader (log-end offset − committed offset) |
