"""Reads impressions from the stream and writes them to ClickHouse in batches.

The promise: an offset is committed only after ClickHouse has accepted the rows.
A crash can therefore repeat rows, never lose them, and repeats collapse because
the table is keyed by impression.

`--commit before` breaks that promise on purpose, to show what it costs.
"""
import argparse
import json
import os
import queue
import threading
import time

import orjson
from confluent_kafka import Consumer, KafkaException, TopicPartition

from src.common import BROKER, clickhouse

COLUMNS = [
    "impression_id", "auction_id", "event_time", "received_at", "app_id", "ad_unit_id", "placement",
    "network", "country", "device_os", "test_mode", "price_cpm_micros", "consent", "hashed_user_id",
    "schema_version", "kafka_partition", "kafka_offset",
]
KNOWN_VERSIONS = (1, 2)


def parse(body, partition, offset):
    """One message to one row. Raises ValueError with a short reason if it cannot be read."""
    try:
        e = orjson.loads(body)
    except orjson.JSONDecodeError:
        raise ValueError("not valid JSON") from None
    if not isinstance(e, dict) or e.get("schema_version") not in KNOWN_VERSIONS:
        raise ValueError("unknown schema version")
    try:
        consent = e["consent"] is True
        price = e["price_cpm_micros"]
        if type(price) is not int or price < 0:
            raise ValueError("bad price")
        return (
            e["impression_id"], e["auction_id"], e["event_time"], e["received_at"], e["app_id"],
            e["ad_unit_id"], e.get("placement", ""), e["network"], e["country"], e["device_os"],
            int(e["test_mode"]), price, int(consent),
            # No consent, no user ID: it is dropped here, before anything is stored.
            e["hashed_user_id"] if consent else "",
            e["schema_version"], partition, offset,
        )
    except KeyError as missing:
        raise ValueError(f"missing field {missing.args[0]}") from None


class Writer(threading.Thread):
    """Inserts one batch at a time, retrying until ClickHouse takes it."""

    def __init__(self, db, todo, done, crash_at):
        super().__init__(daemon=True)
        self.db, self.todo, self.done, self.crash_at = db, todo, done, crash_at
        self.batches = self.rows = self.retries = 0
        self.ch = None

    def insert(self, table, rows, columns):
        wait = 0.2
        while True:
            try:
                self.ch = self.ch or clickhouse(self.db)
                self.ch.insert(table, rows, column_names=columns)
                return
            except Exception as err:  # any failure means the rows are not confirmed, so try again
                self.ch = None
                self.retries += 1
                print(f"insert failed, retrying in {wait:.1f}s: {str(err)[:120]}", flush=True)
                time.sleep(wait)
                wait = min(wait * 2, 3)

    def run(self):
        while True:
            messages, offsets, commit_first = self.todo.get()
            rows, rejected = [], []
            for body, partition, offset in messages:
                try:
                    rows.append(parse(body, partition, offset))
                except ValueError as why:
                    rejected.append((str(why), partition, offset, len(body)))
            crash_now = self.crash_at and self.batches + 1 == self.crash_at
            if crash_now and commit_first:
                os._exit(137)  # offsets already committed, rows never written
            if rows:
                self.insert("raw_impressions", rows, COLUMNS)
            if rejected:
                self.insert("rejected_events", rejected, ["reason", "kafka_partition", "kafka_offset", "body_bytes"])
            if crash_now:
                os._exit(137)  # rows written, offsets never committed
            self.batches += 1
            self.rows += len(rows)
            self.done.put((offsets, commit_first))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", required=True)
    ap.add_argument("--group", required=True)
    ap.add_argument("--db", required=True)
    ap.add_argument("--name", default="c0")
    ap.add_argument("--commit", choices=["after", "before"], default="after")
    ap.add_argument("--batch", type=int, default=20_000)
    ap.add_argument("--max-wait", type=float, default=1.0)
    ap.add_argument("--queue", type=int, default=3, help="batches allowed to wait for ClickHouse")
    ap.add_argument("--crash-at-batch", type=int, default=0)
    ap.add_argument("--stats", default="")
    ap.add_argument("--until", default="", help="JSON file of partition to end offset, for a replay")
    a = ap.parse_args()

    todo, done = queue.Queue(maxsize=a.queue), queue.Queue()
    writer = Writer(a.db, todo, done, a.crash_at_batch)
    writer.start()

    until = {int(p): o for p, o in json.load(open(a.until)).items()} if a.until else None
    owned, rebalances = set(), [0]

    def on_assign(_, parts):
        rebalances[0] += 1
        owned.update(p.partition for p in parts)

    def on_revoke(_, parts):
        owned.difference_update(p.partition for p in parts)

    consumer = Consumer({
        "bootstrap.servers": BROKER,
        "group.id": a.group,
        # A fixed name lets a restarted consumer take its partitions back at once.
        "group.instance.id": a.name,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "session.timeout.ms": 10_000,
        "max.poll.interval.ms": 30_000,
        # Bound what the client itself buffers, so pressure reaches the broker.
        "queued.max.messages.kbytes": 16_384,
    })
    consumer.subscribe([a.topic], on_assign=on_assign, on_revoke=on_revoke)

    buffer, started = [], time.monotonic()
    paused, pauses, peak_waiting, last_stats = False, 0, 0, 0.0

    def commit(offsets):
        mine = [TopicPartition(a.topic, p, o) for p, o in offsets.items() if p in owned]
        if mine:
            try:
                consumer.commit(offsets=mine, asynchronous=False)
            except KafkaException as err:
                print(f"commit failed, rows will repeat: {err}", flush=True)

    while True:
        for m in consumer.consume(5_000, 0.05):  # also the heartbeat while paused
            if m.error():
                print(m.error(), flush=True)
                continue
            if until and m.offset() >= until[m.partition()]:
                continue
            if not buffer:
                started = time.monotonic()
            buffer.append((m.value(), m.partition(), m.offset()))

        while not done.empty():
            offsets, already = done.get()
            if not already:
                commit(offsets)

        ready = buffer and (len(buffer) >= a.batch or time.monotonic() - started >= a.max_wait)
        if ready and not todo.full():
            offsets = {}
            for _, p, o in buffer:
                offsets[p] = max(offsets.get(p, 0), o + 1)
            if a.commit == "before":
                commit(offsets)
            todo.put((buffer, offsets, a.commit == "before"))
            buffer = []

        # Backpressure: stop fetching when ClickHouse is behind, but keep polling
        # so the group does not think this consumer has died.
        if not paused and todo.full() and len(buffer) >= a.batch:
            consumer.pause(consumer.assignment())
            paused, pauses = True, pauses + 1
        elif paused and not todo.full():
            consumer.resume(consumer.assignment())
            paused = False

        peak_waiting = max(peak_waiting, len(buffer) + (todo.qsize() + 1) * a.batch)
        if a.stats and time.monotonic() - last_stats > 0.5:
            last_stats = time.monotonic()
            with open(a.stats, "w") as f:
                json.dump({"rows": writer.rows, "batches": writer.batches, "retries": writer.retries,
                           "pauses": pauses, "buffer_peak": peak_waiting, "rebalances": rebalances[0]}, f)


if __name__ == "__main__":
    main()
