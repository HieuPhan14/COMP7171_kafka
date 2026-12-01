"""Producer: Wikimedia EventStreams (live Wikipedia edits, Server-Sent Events) -> Kafka topic `wiki-edits`.

    python producer.py                          # live stream, key = wiki
    python producer.py --key none               # no key -> edits spread evenly over partitions
    python producer.py --record data/edits.jsonl     # also save events (backup for the demo)
    python producer.py --replay data/edits.jsonl     # replay saved events if the Wi-Fi dies
"""
import argparse
import json
import time
from collections import Counter
from pathlib import Path

import requests
from confluent_kafka import Producer

from common import BOOTSTRAP, TOPIC, log

STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
# Wikimedia asks clients to identify themselves. Add your contact info here if you like.
USER_AGENT = "COMP7171-KafkaWikiDemo/1.0 (university course project; python-requests)"


def slim(ev: dict) -> dict:
    """Keep only the fields the consumers need."""
    return {
        "wiki": ev.get("wiki"),
        "title": ev.get("title"),
        "user": ev.get("user"),
        "bot": bool(ev.get("bot")),
        "type": ev.get("type"),
        "timestamp": ev.get("timestamp") or int(time.time()),
    }


def live_events():
    """Yield parsed events from the SSE stream, reconnecting if the connection drops."""
    last_id = None
    while True:
        headers = {"User-Agent": USER_AGENT, "Accept": "text/event-stream"}
        if last_id:
            headers["Last-Event-ID"] = last_id  # resume where we left off
        try:
            with requests.get(STREAM_URL, headers=headers, stream=True, timeout=(10, 60)) as r:
                r.raise_for_status()
                r.encoding = "utf-8"
                log("producer", "connected to Wikimedia EventStreams")
                for line in r.iter_lines(decode_unicode=True):
                    if not line:
                        continue
                    if line.startswith("id:"):
                        last_id = line[3:].strip()
                    elif line.startswith("data:"):
                        try:
                            ev = json.loads(line[5:].strip())
                        except json.JSONDecodeError:
                            continue
                        if ev.get("meta", {}).get("domain") == "canary":  # Wikimedia test events
                            continue
                        yield slim(ev)
        except (requests.RequestException, ValueError) as e:
            log("producer", f"stream error: {e!r}; reconnecting in 3s")
            time.sleep(3)


def replay_events(path: str, speed: float):
    """Yield events from a recorded file, keeping their original timing (scaled by speed)."""
    while True:
        prev = None
        with open(path, encoding="utf-8") as f:
            for line in f:
                ev = json.loads(line)
                t = ev.pop("_t", None)
                if prev is not None and t is not None and t > prev:
                    time.sleep((t - prev) / speed)
                prev = t
                ev["timestamp"] = int(time.time())
                yield ev
        log("producer", "replay file finished, looping")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--key", choices=["wiki", "none"], default="wiki",
                    help="message key: 'wiki' keeps each wiki in one partition; 'none' spreads randomly")
    ap.add_argument("--record", help="append every event to this JSONL file")
    ap.add_argument("--replay", help="read events from a recorded JSONL file instead of the live stream")
    ap.add_argument("--speed", type=float, default=1.0, help="replay speed multiplier")
    a = ap.parse_args()

    producer = Producer({"bootstrap.servers": BOOTSTRAP, "linger.ms": 20,
                         "client.id": "wiki-producer"})
    per_partition = Counter()
    sent = 0

    def on_delivery(err, msg):
        if err:
            log("producer", f"delivery failed: {err}")
        else:
            per_partition[msg.partition()] += 1

    events = replay_events(a.replay, a.speed) if a.replay else live_events()
    if a.record:
        Path(a.record).parent.mkdir(parents=True, exist_ok=True)
    rec = open(a.record, "a", encoding="utf-8") if a.record else None
    t0 = last_report = time.time()
    try:
        for ev in events:
            key = ev["wiki"].encode() if a.key == "wiki" and ev.get("wiki") else None
            producer.produce(TOPIC, key=key, value=json.dumps(ev).encode(), on_delivery=on_delivery)
            producer.poll(0)
            sent += 1
            if rec:
                rec.write(json.dumps({**ev, "_t": time.time()}) + "\n")
            now = time.time()
            if now - last_report >= 5:
                rate = sent / (now - t0)
                parts = ", ".join(f"p{p}={n}" for p, n in sorted(per_partition.items()))
                log("producer", f"sent={sent}  avg={rate:.1f} msg/s  per-partition: {parts}")
                last_report = now
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush(10)
        if rec:
            rec.close()
        log("producer", f"stopped after {sent} messages")


if __name__ == "__main__":
    main()
