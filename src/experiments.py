"""The experiments. Each one compares ClickHouse with the revenue the generator knows is true.

    python -m src.experiments keys       which partition key to use
    python -m src.experiments failures   break the pipeline six ways, three times each
    python -m src.experiments main       3 million events with every fault in one run, then replay
    python -m src.experiments final      when a day's revenue can be called final
"""
import json
import statistics
import subprocess
import sys
import threading
import time

import numpy as np
from confluent_kafka import Consumer, TopicPartition

from src import generate
from src.common import (BROKER, CLICKHOUSE_BOX, PARTITIONS, RESULTS, RUN, Lag, clickhouse, error_pct, fresh_db,
                        fresh_topic, offsets_at, send, start_consumer, stats_of, totals, usd, write)

RATE = 10_000  # messages a second in the failure runs, well under what one consumer can do
CAUGHT_UP = 30_000  # messages: 3 seconds of traffic; a healthy run peaks near 20,000


def docker(*args):
    subprocess.run(["docker", *args], check=True, capture_output=True)


def clickhouse_ready():
    while True:
        try:
            clickhouse().command("SELECT 1")
            return
        except Exception:
            time.sleep(0.2)


def keys_for(stream, how):
    if how == "impression":
        return [b"%d" % i for i in stream.impression.tolist()]
    if how == "app":
        return [b"a%d" % i for i in stream.app.tolist()]
    if how == "ad unit":
        return [b"u%d" % i for i in stream.unit.tolist()]
    raise ValueError(how)


# ---------------------------------------------------------------- partition key

def partition_of_messages(topic, count):
    """Read the topic back and return the partition of each impression's copies."""
    c = Consumer({"bootstrap.servers": BROKER, "group.id": f"peek-{time.time()}", "auto.offset.reset": "earliest"})
    c.assign([TopicPartition(topic, p, 0) for p in range(PARTITIONS)])
    seen, left = {}, count
    together = apart = 0
    while left:
        for m in c.consume(10_000, 1.0):
            left -= 1
            at = m.value().find(b'"impression_id":"')
            if at < 0:
                continue
            i = m.value()[at + 17:at + 38]
            if i in seen:
                together += seen[i] == m.partition()
                apart += seen[i] != m.partition()
            seen[i] = m.partition()
    c.close()
    return together, apart


def load_once(s, keys, topic, group):
    """Seconds for four settled consumers to load everything, and the partition sizes."""
    fresh_topic(topic)
    fresh_db("keys_test")
    for i in range(4):
        (RUN / f"{group}-c{i}.json").unlink(missing_ok=True)
    procs = [start_consumer(topic, group, "keys_test", f"c{i}") for i in range(4)]
    while not all(stats_of(group, f"c{i}").get("rebalances") for i in range(4)):
        time.sleep(0.1)
    time.sleep(4)  # everyone has joined; let the partitions settle
    lag = Lag(topic, group)
    begin = time.monotonic()
    send(topic, s.bodies, keys)
    while lag.total():
        time.sleep(0.1)
    took = time.monotonic() - begin
    for p in procs:
        p.kill()
        p.wait()
    return took, list(offsets_at(topic, 4_000_000_000_000).values())


def partition_keys():
    s = generate.make(500_000)
    names = ("app", "ad unit", "impression")
    keys = {how: keys_for(s, how) for how in names}
    runs, sizes, out = {how: [] for how in names}, {}, {}
    for r in range(3):  # take turns, so a machine that slows down hurts every key equally
        for how in names:
            topic = f"keys-{how.replace(' ', '-')}"
            took, sizes[how] = load_once(s, keys[how], topic, f"{topic}-{r}")
            runs[how].append(took)
    for how in names:
        together, apart = partition_of_messages(f"keys-{how.replace(' ', '-')}", len(s.bodies))
        mean = len(s.bodies) / PARTITIONS
        out[how] = {
            "busiest_partition_vs_average": round(max(sizes[how]) / mean, 2),
            "quietest_partition_vs_average": round(min(sizes[how]) / mean, 2),
            "seconds_to_load_all": round(statistics.median(runs[how]), 1),
            "seconds_each_run": [round(x, 1) for x in runs[how]],
            "messages_per_second": round(len(s.bodies) / statistics.median(runs[how])),
            "copies_on_same_partition_pct": round(100 * together / max(together + apart, 1), 1),
        }
        print(how, out[how], flush=True)
    write("partition_keys.json", {"messages": len(s.bodies), "partitions": PARTITIONS, "consumers": 4, "keys": out})


# ---------------------------------------------------------------- failures

SCENARIOS = {
    "Nothing broken": {},
    "Consumer killed after writing, before confirming": {"crash": "after"},
    "Same kill, but offsets confirmed before writing": {"crash": "before"},
    "ClickHouse slowed to a tenth of a CPU for 10 s": {"slow": 10},
    "ClickHouse killed for 8 s": {"down": 8},
    "60,000 events sent twice": {"resend": 60_000},
}


def failure(stream, keys_, plan, tag, rate=RATE):
    topic, group, db = f"fail-{tag}", f"fail-{tag}", "failure_test"
    fresh_topic(topic)
    fresh_db(db)
    extra = []
    if "crash" in plan:
        extra = ["--commit", plan["crash"], "--crash-at-batch", "8"]
    (RUN / f"{group}-c0.json").unlink(missing_ok=True)
    proc = start_consumer(topic, group, db, "c0", *extra)
    lag = Lag(topic, group)
    while not stats_of(group):
        time.sleep(0.1)
    time.sleep(3)  # let the group settle before traffic starts

    bodies, k = stream.bodies, keys_
    if "resend" in plan:
        cut, n = len(bodies) // 2, plan["resend"]
        bodies = bodies[:cut] + bodies[cut - n:cut] + bodies[cut:]
        k = k[:cut] + k[cut - n:cut] + k[cut:]

    samples, stop = [], threading.Event()

    def watch():
        while not stop.is_set():
            samples.append((time.monotonic(), lag.total()))
            time.sleep(0.2)

    watcher = threading.Thread(target=watch)
    watcher.start()
    producer = threading.Thread(target=send, args=(topic, bodies, k, rate))
    begin = time.monotonic()
    producer.start()

    fixed_at, before = None, {}
    try:
        if "crash" in plan:
            assert proc.wait(60) == 137
            time.sleep(5)
            proc = start_consumer(topic, group, db, "c0", "--commit", plan["crash"])
            fixed_at = time.monotonic()
        elif "slow" in plan:
            time.sleep(8)
            docker("update", "--cpus", "0.1", CLICKHOUSE_BOX)
            time.sleep(plan["slow"])
            docker("update", "--cpus", "4", CLICKHOUSE_BOX)
            fixed_at = time.monotonic()
        elif "down" in plan:
            time.sleep(8)
            docker("kill", CLICKHOUSE_BOX)
            time.sleep(plan["down"])
            docker("start", CLICKHOUSE_BOX)
            fixed_at = time.monotonic()
        producer.join()
        while lag.total():
            time.sleep(0.2)
    finally:
        docker("update", "--cpus", "4", CLICKHOUSE_BOX)
        stop.set()
        watcher.join()
    time.sleep(0.8)
    stats = stats_of(group)
    proc.kill()
    proc.wait()
    clickhouse_ready()

    one, live = totals(db)
    back = None
    if fixed_at:
        # Recovered means the lag drops under the line and stays there.
        over = [t for t, v in samples if t >= fixed_at and v > CAUGHT_UP]
        back = max(over) - fixed_at if over else 0.0
    return {
        "peak_lag": max(v for _, v in samples),
        "seconds_to_recover": None if back is None else round(back, 1),
        "revenue_error_pct": round(error_pct(one, stream.truth), 4),
        "revenue_error_usd": round(usd(sum(v for _, v in one.values()) - sum(v for _, v in stream.truth.values())), 2),
        "exact_every_day": one == stream.truth,
        "live_total_error_pct": round(error_pct(live, stream.truth), 4),
        "fetch_pauses": stats.get("pauses"), "rebalances": stats.get("rebalances"),
        "messages_held_in_memory_peak": stats.get("buffer_peak"),
        "lag_over_time": [(round(t - begin, 1), v) for t, v in samples],
    }


def failures():
    s = generate.make(250_000)
    k = keys_for(s, "impression")
    out, curves = {}, {}
    for i, (name, plan) in enumerate(SCENARIOS.items()):
        runs = [failure(s, k, plan, f"{i}-{r}") for r in range(3)]
        if not plan and max(r["peak_lag"] for r in runs) > CAUGHT_UP:
            raise SystemExit(f"This machine cannot keep up with nothing broken, so timings would mean nothing: {runs}")
        curves[name] = runs[0].pop("lag_over_time")
        for r in runs[1:]:
            r.pop("lag_over_time")
        out[name] = runs
        print(name, json.dumps(runs), flush=True)
    write("failures.json", {"messages": len(s.bodies), "copies_in_stream": s.copies, "rate_per_second": RATE,
                            "caught_up_below": CAUGHT_UP, "runs": out})
    write("lag_curves.json", curves)


# ---------------------------------------------------------------- everything at once

def main_run():
    s = generate.make(3_000_000)
    k = keys_for(s, "impression")
    topic, group, db = "impressions", "loader", "ads"
    fresh_topic(topic)
    fresh_db(db)
    lag = Lag(topic, group)
    c0 = start_consumer(topic, group, db, "c0", "--crash-at-batch", "10")
    c1 = start_consumer(topic, group, db, "c1")
    time.sleep(5)
    window_from = int(time.time() * 1000)
    producer = threading.Thread(target=send, args=(topic, s.bodies, k, 60_000))
    producer.start()
    try:
        c0.wait(60)
        time.sleep(4)
        c0 = start_consumer(topic, group, db, "c0")
        time.sleep(6)
        window_from = int(time.time() * 1000)
        docker("update", "--cpus", "0.1", CLICKHOUSE_BOX)
        time.sleep(8)
        docker("update", "--cpus", "4", CLICKHOUSE_BOX)
        docker("kill", CLICKHOUSE_BOX)
        time.sleep(6)
        docker("start", CLICKHOUSE_BOX)
        window_to = int(time.time() * 1000)
        producer.join()
        while lag.total():
            time.sleep(0.3)
    finally:
        docker("update", "--cpus", "4", CLICKHOUSE_BOX)
    for p in (c0, c1):
        p.kill()
        p.wait()
    clickhouse_ready()

    one, live = totals(db)
    ch = clickhouse(db)
    result = {
        "messages": len(s.bodies), "unique_impressions": s.unique, "copies_in_stream": s.copies,
        "unreadable_in_stream": s.unreadable,
        "unreadable_set_aside": ch.command("SELECT count() FROM rejected_events FINAL"),
        "true_revenue_usd": round(usd(sum(v for _, v in s.truth.values())), 2),
        "revenue_usd": round(usd(sum(v for _, v in one.values())), 2),
        "exact_every_day": one == s.truth,
        "live_total_error_pct": round(error_pct(live, s.truth), 4),
        "live_total_error_usd": round(usd(sum(v for _, v in live.values()) - sum(v for _, v in s.truth.values())), 2),
    }

    # Lose the outage window on purpose, then bring it back from the stream, twice.
    first, last = offsets_at(topic, window_from), offsets_at(topic, window_to)
    where = " OR ".join(f"(kafka_partition = {p} AND kafka_offset >= {first[p]} AND kafka_offset < {last[p]})" for p in first)
    ch.command(f"DELETE FROM raw_impressions WHERE {where}")
    lost, _ = totals(db)
    replay = {"window_seconds": round((window_to - window_from) / 1000, 1),
              "messages_in_window": sum(last[p] - first[p] for p in first),
              "error_pct_with_window_lost": round(error_pct(lost, s.truth), 4),
              "missing_usd_with_window_lost": round(usd(sum(v for _, v in s.truth.values()) - sum(v for _, v in lost.values())), 2)}
    (RUN / "until.json").write_text(json.dumps(last))
    for n in (1, 2):
        g = f"replay-{n}-{window_from}"
        c = Consumer({"bootstrap.servers": BROKER, "group.id": g, "enable.auto.commit": False})
        c.commit(offsets=[TopicPartition(topic, p, o) for p, o in first.items()], asynchronous=False)
        c.close()
        glag, end = Lag(topic, g), Lag(topic, group)
        after_window = {p: v for p, v in glag.per_partition().items()}
        after_window = {p: v - (last[p] - first[p]) for p, v in after_window.items()}
        p = start_consumer(topic, g, db, "r0", "--until", str(RUN / "until.json"))
        begin = time.monotonic()
        while any(v > after_window[q] for q, v in glag.per_partition().items()):
            time.sleep(0.2)
        took = time.monotonic() - begin
        p.kill()
        p.wait()
        got, live = totals(db)
        replay[f"replay_{n}"] = {"seconds": round(took, 1), "error_pct": round(error_pct(got, s.truth), 4),
                                 "exact_every_day": got == s.truth,
                                 "live_total_error_pct": round(error_pct(live, s.truth), 4)}
    result["replay"] = replay
    result["user_ids_stored_without_consent"] = ch.command(
        "SELECT countIf(consent = 0 AND hashed_user_id != '') FROM raw_impressions")
    result["rows_without_consent"] = ch.command("SELECT count() FROM raw_impressions FINAL WHERE consent = 0")
    write("main_run.json", result)
    write("truth.json", {d: {"impressions": n, "price_cpm_micros": v} for d, (n, v) in s.truth.items()})
    print(json.dumps(result, indent=2))


# ---------------------------------------------------------------- when is a day final

def final():
    ch = clickhouse("ads")
    rows = ch.query("""
        SELECT event_date,
               intDiv(toUnixTimestamp64Milli(received_at) - (toUnixTimestamp(toDateTime(event_date, 'UTC')) + 86400) * 1000
                      + 3599999, 3600000) AS hours_after_close,
               sum(price_cpm_micros)
        FROM raw_impressions FINAL WHERE test_mode = 0 AND NOT startsWith(impression_id, 'late-') GROUP BY 1, 2""").result_rows
    truth = json.loads((RESULTS / "truth.json").read_text())
    curve = {}
    for d in truth:
        total = truth[d]["price_cpm_micros"]
        mine = [(h, v) for day, h, v in rows if str(day) == d]
        curve[d] = [100 * (total - sum(v for h, v in mine if h <= hour)) / total for hour in range(73)]
    worst = [max(c[h] for c in curve.values()) for h in range(73)]

    def first_under(c, limit):
        return next((h for h, v in enumerate(c) if v <= limit), None)

    profiles = {p: [100 * x for x in generate.finality_curve(p)] for p in generate.LATENESS}
    limits = (0.5, 0.25, 0.1, 0.05)
    write("finality.json", {
        "worst_day_missing_pct_by_hour": [round(v, 4) for v in worst],
        "hours_until_under": {str(l): first_under(worst, l) for l in limits},
        "sensitivity": {p: {"missing_pct_at_close": round(c[0], 3),
                            "hours_until_under": {str(l): first_under(c, l) for l in limits}}
                        for p, c in profiles.items()},
        "assumed_lateness": {p: [list(x) for x in v] for p, v in generate.LATENESS.items()},
    })
    print((RESULTS / "finality.json").read_text()[-1500:])


if __name__ == "__main__":
    np.seterr(all="raise", under="ignore")
    RUN.mkdir(parents=True, exist_ok=True)
    for step in sys.argv[1:]:
        {"keys": partition_keys, "failures": failures, "main": main_run, "final": final}[step]()
