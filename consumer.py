"""Consumer: reads `wiki-edits` as part of a consumer group and stores each edit in SQLite.

Run several copies with the same --group and Kafka splits the 3 partitions between them.
Every assignment change (rebalance) is printed and logged in the database.

    python consumer.py --name c1
    python consumer.py --name c2 --delay 0.05    # pretend each message takes 50 ms to process
"""
import argparse
import json
import os
import time

from confluent_kafka import Consumer, KafkaError

from common import BOOTSTRAP, TOPIC, connect_db, log


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--group", default="wiki-dashboard")
    ap.add_argument("--name", default=f"consumer-{os.getpid()}")
    ap.add_argument("--delay", type=float, default=0.0,
                    help="artificial processing time per message in seconds (makes lag visible)")
    ap.add_argument("--offset-reset", choices=["latest", "earliest"], default="latest")
    a = ap.parse_args()

    db = connect_db()
    assigned: list[int] = []
    processed = 0

    def record(action, parts):
        db.execute("INSERT INTO rebalances VALUES (?,?,?,?,?)",
                   (time.time(), a.group, a.name, action, json.dumps(parts)))
        db.commit()

    def on_assign(consumer, partitions):
        nonlocal assigned
        assigned = sorted(set(assigned) | {p.partition for p in partitions})
        log(a.name, f"REBALANCE -> ASSIGNED {[p.partition for p in partitions]}  (now owns {assigned})")
        record("assigned", [p.partition for p in partitions])

    def on_revoke(consumer, partitions):
        nonlocal assigned
        assigned = sorted(set(assigned) - {p.partition for p in partitions})
        log(a.name, f"REBALANCE -> REVOKED  {[p.partition for p in partitions]}")
        record("revoked", [p.partition for p in partitions])

    c = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": a.group,
        "client.id": a.name,
        "auto.offset.reset": a.offset_reset,
        "enable.auto.commit": True,         # offsets committed every second in the background
        "auto.commit.interval.ms": 1000,
        "session.timeout.ms": 10000,        # a crashed consumer is detected within 10 s
        "heartbeat.interval.ms": 3000,
    })
    c.subscribe([TOPIC], on_assign=on_assign, on_revoke=on_revoke)
    log(a.name, f"joined group '{a.group}' (delay={a.delay}s/msg)")

    batch = []
    last_flush = time.time()
    try:
        while True:
            msg = c.poll(0.5)
            if msg is not None:
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        log(a.name, f"error: {msg.error()}")
                else:
                    ev = json.loads(msg.value())
                    if a.delay:
                        time.sleep(a.delay)  # simulated slow processing
                    batch.append((ev.get("timestamp"), time.time(), a.group, a.name, msg.partition(),
                                  ev.get("wiki"), int(bool(ev.get("bot"))), ev.get("type"), ev.get("title")))
                    processed += 1

            now = time.time()
            if now - last_flush >= 1.0:  # write in batches once a second
                if batch:
                    db.executemany("INSERT INTO edits VALUES (?,?,?,?,?,?,?,?,?)", batch)
                    batch.clear()
                db.execute("INSERT OR REPLACE INTO consumers VALUES (?,?,?,?,?)",
                           (a.name, a.group, json.dumps(assigned), processed, now))
                db.commit()
                last_flush = now
    except KeyboardInterrupt:
        pass
    finally:
        log(a.name, f"leaving group after {processed} messages")
        c.close()  # leave the group cleanly -> immediate rebalance for the others
        db.execute("DELETE FROM consumers WHERE name=?", (a.name,))
        db.commit()


if __name__ == "__main__":
    main()
