"""Connections and small helpers shared by every step."""
import json
import os
import subprocess
import sys
import time
from pathlib import Path

import clickhouse_connect
from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic, OffsetSpec

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "results"
RUN = ROOT / "data" / "run"  # scratch files, not committed
BROKER = os.environ.get("BROKER", "127.0.0.1:19092")
PARTITIONS = 12
CLICKHOUSE_BOX = "ad-stream-clickhouse"


def clickhouse(db="default"):
    return clickhouse_connect.get_client(
        host="127.0.0.1", port=int(os.environ.get("CLICKHOUSE_PORT", "18123")),
        username="demo", password="demo", database=db, send_receive_timeout=60,
        autogenerate_session_id=False)


def fresh_db(db):
    ch = clickhouse()
    ch.command(f"DROP DATABASE IF EXISTS {db} SYNC")
    text = "\n".join(l for l in (ROOT / "sql" / "schema.sql").read_text().splitlines() if not l.strip().startswith("--"))
    for statement in text.replace("{db}", db).split(";"):
        if statement.strip():
            ch.command(statement)
    ch.close()


def fresh_topic(topic):
    admin = AdminClient({"bootstrap.servers": BROKER})
    if topic in admin.list_topics(timeout=20).topics:
        admin.delete_topics([topic])[topic].result()
        while topic in admin.list_topics(timeout=20).topics:
            time.sleep(0.2)
    # Three days of stream retention: the window in which a replay is possible.
    admin.create_topics([NewTopic(topic, PARTITIONS, 1, config={"retention.ms": str(3 * 86_400_000)})])[topic].result()
    time.sleep(1)


def send(topic, bodies, keys, rate=0):
    """Send messages in order. `rate` is messages per second, 0 for as fast as possible."""
    p = Producer({"bootstrap.servers": BROKER, "enable.idempotence": True, "compression.type": "lz4",
                  "linger.ms": 20, "queue.buffering.max.messages": 500_000})
    begin, chunk = time.monotonic(), 2_000
    for at in range(0, len(bodies), chunk):
        for body, key in zip(bodies[at:at + chunk], keys[at:at + chunk]):
            while True:
                try:
                    p.produce(topic, body, key)
                    break
                except BufferError:
                    p.poll(0.05)
        p.poll(0)
        if rate:
            ahead = (at + chunk) / rate - (time.monotonic() - begin)
            if ahead > 0:
                time.sleep(ahead)
    if p.flush(120):
        raise RuntimeError("some messages were not delivered")
    return time.monotonic() - begin


def start_consumer(topic, group, db, name="c0", *extra):
    RUN.mkdir(parents=True, exist_ok=True)
    stats = RUN / f"{group}-{name}.json"
    log = open(RUN / f"{group}-{name}.log", "a")
    return subprocess.Popen(
        [sys.executable, "-m", "src.consumer", "--topic", topic, "--group", group, "--db", db,
         "--name", name, "--stats", str(stats), *extra], cwd=ROOT, stdout=log, stderr=log)


def stats_of(group, name="c0"):
    try:
        return json.loads((RUN / f"{group}-{name}.json").read_text())
    except (FileNotFoundError, json.JSONDecodeError):
        return {}


class Lag:
    """Messages in the topic that the group has not yet confirmed."""

    def __init__(self, topic, group):
        self.admin = AdminClient({"bootstrap.servers": BROKER})
        self.parts = [TopicPartition(topic, p) for p in range(PARTITIONS)]
        self.group = group

    def per_partition(self):
        for attempt in range(40):
            try:
                return self._read()
            except KafkaException:  # a new topic can briefly have no leader
                if attempt == 39:
                    raise
                time.sleep(0.25)

    def _read(self):
        ends = self.admin.list_offsets({tp: OffsetSpec.latest() for tp in self.parts})
        ends = {tp.partition: f.result().offset for tp, f in ends.items()}
        req = [ConsumerGroupTopicPartitions(self.group, self.parts)]
        got = self.admin.list_consumer_group_offsets(req)[self.group].result()
        return {tp.partition: ends[tp.partition] - max(tp.offset, 0) for tp in got.topic_partitions}

    def total(self):
        return sum(self.per_partition().values())


def offsets_at(topic, when_ms):
    """The first offset at or after a moment, per partition (end of log if none)."""
    c = Consumer({"bootstrap.servers": BROKER, "group.id": "offset-lookup"})
    found = c.offsets_for_times([TopicPartition(topic, p, when_ms) for p in range(PARTITIONS)], timeout=20)
    out = {}
    for tp in found:
        out[tp.partition] = tp.offset if tp.offset >= 0 else c.get_watermark_offsets(tp, timeout=20)[1]
    c.close()
    return out


def totals(db):
    """Revenue three ways: one row per impression, every stored row, and the live view."""
    ch = clickhouse(db)
    one = {str(d): (int(n), int(v)) for d, n, v in ch.query(
        "SELECT event_date, count(), sum(price_cpm_micros) FROM raw_impressions FINAL "
        "WHERE test_mode = 0 GROUP BY event_date").result_rows}
    live = {str(d): (int(n), int(v)) for d, n, v in ch.query(
        "SELECT event_date, sum(impressions), sum(price_cpm_micros) FROM live_total GROUP BY event_date").result_rows}
    ch.close()
    return one, live


def usd(price_cpm_micros):
    """CPM is dollars per thousand impressions, so one impression earns CPM / 1000."""
    return price_cpm_micros / 1e9


def error_pct(got, truth):
    t = sum(v for _, v in truth.values())
    return 100 * (sum(v for _, v in got.values()) - t) / t


def write(name, data):
    RESULTS.mkdir(exist_ok=True)
    (RESULTS / name).write_text(json.dumps(data, indent=2) + "\n")
    print("wrote", name, flush=True)
