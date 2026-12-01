"""Shared settings and helpers for the producer, consumers, dashboard and experiment."""
import sqlite3
import time
from pathlib import Path

from confluent_kafka import Consumer, KafkaException, TopicPartition

BOOTSTRAP = "localhost:9092"
TOPIC = "wiki-edits"
ROOT = Path(__file__).resolve().parent
DB_PATH = ROOT / "data" / "wiki.db"


def log(who: str, msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] [{who}] {msg}", flush=True)


def connect_db() -> sqlite3.Connection:
    DB_PATH.parent.mkdir(exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.execute("PRAGMA journal_mode=WAL")   # lets several consumers write while the dashboard reads
    conn.execute("PRAGMA busy_timeout=10000")
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS edits (
            event_ts INTEGER, consumed_ts REAL, grp TEXT, consumer TEXT,
            partition INTEGER, wiki TEXT, bot INTEGER, type TEXT, title TEXT);
        CREATE INDEX IF NOT EXISTS idx_edits_grp_ts ON edits(grp, event_ts);

        -- one row per live consumer, refreshed every second (heartbeat)
        CREATE TABLE IF NOT EXISTS consumers (
            name TEXT PRIMARY KEY, grp TEXT, partitions TEXT,
            processed INTEGER, last_seen REAL);

        -- every partition assignment / revocation (the rebalance log)
        CREATE TABLE IF NOT EXISTS rebalances (
            ts REAL, grp TEXT, consumer TEXT, action TEXT, partitions TEXT);

        -- consumer-lag samples per partition
        CREATE TABLE IF NOT EXISTS lag (
            ts REAL, grp TEXT, partition INTEGER,
            end_offset INTEGER, committed INTEGER, lag INTEGER);
        CREATE INDEX IF NOT EXISTS idx_lag_grp_ts ON lag(grp, ts);
        """
    )
    return conn


class LagReader:
    """Reads committed offsets of a consumer group and the log-end offsets of each partition.

    lag(partition) = log-end offset - committed offset of the group
    (the number of messages written to Kafka that the group has not processed yet).
    This client never subscribes, so it does not join the group or trigger a rebalance.
    """

    def __init__(self, group: str):
        self.group = group
        self.c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": group,
                           "enable.auto.commit": False})
        md = self.c.list_topics(TOPIC, timeout=10)
        self.partitions = sorted(md.topics[TOPIC].partitions)

    def sample(self):
        tps = [TopicPartition(TOPIC, p) for p in self.partitions]
        for attempt in range(5):  # the group coordinator can be briefly unavailable right after a group is created
            try:
                committed = {tp.partition: tp.offset for tp in self.c.committed(tps, timeout=10)}
                break
            except KafkaException:
                if attempt == 4:
                    raise
                time.sleep(1)
        rows = []
        for p in self.partitions:
            _, end = self.c.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=10, cached=False)
            off = committed.get(p, -1)
            off = off if off is not None and off >= 0 else None  # None = group has not committed yet
            rows.append({"partition": p, "end_offset": end, "committed": off,
                         "lag": (end - off) if off is not None else None})
        return rows

    def close(self):
        self.c.close()
