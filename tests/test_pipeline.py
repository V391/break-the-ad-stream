"""Unit tests for the message reader, then real tests against Redpanda and ClickHouse."""
import json
import time
from datetime import datetime, timedelta, timezone

import orjson
import pytest

from src import generate
from src.common import RUN, Lag, clickhouse, fresh_db, fresh_topic, send, start_consumer, totals
from src.consumer import COLUMNS, parse
from src.experiments import keys_for

DB = "pytest_ads"
GOOD = {
    "schema_version": 1, "impression_id": "i1", "auction_id": "a1", "event_time": 1_700_000_000_000,
    "received_at": 1_700_000_001_000, "app_id": "app_01", "ad_unit_id": "unit_003", "network": "network_a",
    "country": "US", "device_os": "iOS", "test_mode": False, "price_cpm_micros": 2_500_000,
    "consent": True, "hashed_user_id": "u1",
}


def read(**changes):
    return dict(zip(COLUMNS, parse(orjson.dumps(GOOD | changes), 0, 0)))


# ------------------------------------------------------------ reading messages

def test_user_id_kept_only_with_consent():
    assert read()["hashed_user_id"] == "u1"
    assert read(consent=False)["hashed_user_id"] == ""


@pytest.mark.parametrize("unclear", [None, "true", 1])
def test_anything_but_a_clear_yes_means_no_consent(unclear):
    row = read(consent=unclear)
    assert (row["consent"], row["hashed_user_id"]) == (0, "")


def test_old_and_new_message_versions_both_load():
    assert read()["placement"] == ""
    assert read(schema_version=2, placement="home")["placement"] == "home"


@pytest.mark.parametrize("body, reason", [
    (b'{"schema_version":1,"impression_id":', "not valid JSON"),
    (orjson.dumps(GOOD | {"schema_version": 9}), "unknown schema version"),
    (orjson.dumps({k: v for k, v in GOOD.items() if k != "app_id"}), "missing field app_id"),
    (orjson.dumps(GOOD | {"price_cpm_micros": 2.5}), "bad price"),
    (orjson.dumps(GOOD | {"price_cpm_micros": -1}), "bad price"),
])
def test_unreadable_messages_say_why(body, reason):
    with pytest.raises(ValueError, match=reason):
        parse(body, 0, 0)


def test_generator_gives_the_same_events_each_time():
    a, b = generate.make(2_000), generate.make(2_000)
    assert a.bodies == b.bodies and a.truth == b.truth


def test_truth_can_be_recounted_from_the_messages():
    s = generate.make(5_000, copies=0.1)
    seen = {}
    for body in s.bodies:
        try:
            e = orjson.loads(body)
        except orjson.JSONDecodeError:
            continue
        if not e["test_mode"]:
            seen[e["impression_id"]] = (e["event_time"], e["price_cpm_micros"])
    assert len(seen) == sum(n for n, _ in s.truth.values())
    assert sum(v for _, v in seen.values()) == sum(v for _, v in s.truth.values())


# ------------------------------------------------------------ the real pipeline

@pytest.fixture
def db():
    RUN.mkdir(parents=True, exist_ok=True)
    fresh_db(DB)
    yield clickhouse(DB)
    clickhouse().command(f"DROP DATABASE IF EXISTS {DB} SYNC")


def drain(topic, group, *extra):
    proc, lag = start_consumer(topic, group, DB, "c0", *extra), Lag(topic, group)
    try:
        while lag.total():
            assert proc.poll() is None, "consumer stopped early"
            time.sleep(0.1)
    finally:
        proc.kill()
        proc.wait()


def load(stream, *extra):
    topic = f"pytest-{time.time_ns()}"
    fresh_topic(topic)
    send(topic, stream.bodies, keys_for(stream, "impression"))
    return topic


def test_kill_then_two_replays_leave_revenue_exact(db):
    s = generate.make(100_000, copies=0.05)
    topic = load(s)
    proc = start_consumer(topic, topic, DB, "c0", "--batch", "10000", "--crash-at-batch", "4")
    assert proc.wait(60) == 137
    assert totals(DB)[0] != s.truth  # it really did stop part way
    drain(topic, topic)
    assert totals(DB)[0] == s.truth
    for n in (1, 2):
        drain(topic, f"{topic}-replay-{n}")
        assert totals(DB)[0] == s.truth
    assert totals(DB)[1] != s.truth  # the live total counted the repeats


def test_confirming_before_writing_loses_revenue(db):
    s = generate.make(100_000)
    topic = load(s)
    proc = start_consumer(topic, topic, DB, "c0", "--batch", "10000", "--crash-at-batch", "4", "--commit", "before")
    assert proc.wait(60) == 137
    drain(topic, topic, "--commit", "before")
    kept = sum(n for n, _ in totals(DB)[0].values())
    assert kept < sum(n for n, _ in s.truth.values())


def test_unreadable_messages_are_set_aside(db):
    s = generate.make(20_000, unreadable=0.01)
    drain(load(s), f"bad-{time.time_ns()}")
    assert db.command("SELECT count() FROM rejected_events FINAL") == s.unreadable == 200
    assert totals(DB)[0] == s.truth


def row(impression_id, days_ago, consent, user):
    at = datetime.now(timezone.utc) - timedelta(days=days_ago)
    return (impression_id, "a", at, at, "app_01", "unit_003", "", "network_a", "US", "iOS", 0, 1, consent, user, 1, 0, 0)


def test_table_refuses_a_user_id_without_consent(db):
    with pytest.raises(Exception, match="no_user_id_without_consent"):
        db.insert("raw_impressions", [row("x", 1, 0, "u1")], column_names=COLUMNS)
    assert db.command("SELECT count() FROM raw_impressions") == 0


def test_raw_events_expire_after_30_days(db):
    db.command("SYSTEM STOP TTL MERGES raw_impressions")
    db.insert("raw_impressions", [row("old", 40, 1, "u1"), row("new", 5, 1, "u2")], column_names=COLUMNS)
    assert db.command("SELECT count() FROM raw_impressions") == 2
    db.command("SYSTEM START TTL MERGES raw_impressions")
    db.command("OPTIMIZE TABLE raw_impressions FINAL")
    assert db.query("SELECT impression_id FROM raw_impressions").result_rows == [("new",)]
