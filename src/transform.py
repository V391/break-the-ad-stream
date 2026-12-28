"""Runs the dbt models on the main load and checks the awkward cases:
nothing new, late events for an old day, and a damaged day that needs a backfill.
"""
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import orjson

from src.common import RESULTS, ROOT, Lag, clickhouse, fresh_topic, send, start_consumer, write

DBT = Path(sys.executable).with_name("dbt.exe" if os.name == "nt" else "dbt")
DB = "ads"


def dbt(*args, must_pass=True):
    begin = time.monotonic()
    done = subprocess.run([str(DBT), *args, "--profiles-dir", "."], cwd=ROOT / "dbt", capture_output=True, text=True)
    took = round(time.monotonic() - begin, 1)
    if must_pass and done.returncode:
        raise SystemExit(done.stdout[-4000:] + done.stderr[-2000:])
    outcomes = json.loads((ROOT / "dbt" / "target" / "run_results.json").read_text())["results"]
    failed = [r["unique_id"].split(".")[2] for r in outcomes if r["status"] in ("fail", "error")]
    return {"seconds": took, "nodes": len(outcomes), "failed": failed}


def daily():
    ch = clickhouse(DB)
    out = {str(d): (int(n), int(v)) for d, n, v in ch.query(
        "SELECT event_date, sum(impressions), sum(price_cpm_micros) FROM revenue_hourly GROUP BY event_date ORDER BY 1").result_rows}
    ch.close()
    return out


def hours_written_since(moment):
    return clickhouse(DB).command(
        f"SELECT uniqExact(event_hour) FROM revenue_hourly WHERE source_loaded_at > toDateTime64('{moment}', 3, 'UTC')")


def main():
    ch = clickhouse(DB)
    truth = {d: (t["impressions"], t["price_cpm_micros"]) for d, t in json.loads((RESULTS / "truth.json").read_text()).items()}
    # Start clean, and drop rows a previous run of this script added.
    for t in ("fct_impressions", "revenue_hourly"):
        ch.command(f"DROP TABLE IF EXISTS {t} SYNC")
    ch.command("DELETE FROM raw_impressions WHERE startsWith(impression_id, 'late-')")
    out = {}

    out["first_build"] = dbt("run")
    out["tests_after_first_build"] = dbt("test")
    out["exact_every_day"] = daily() == truth

    before = ch.command("SELECT max(source_loaded_at) FROM revenue_hourly")
    out["run_with_nothing_new"] = dbt("run") | {"hours_rebuilt": hours_written_since(before), "exact_every_day": daily() == truth}

    # 1,000 events turn up for two hours of day 1, days after it closed.
    day1 = min(truth)
    start = int(datetime.fromisoformat(day1).replace(tzinfo=timezone.utc).timestamp() * 1000) + 3 * 3_600_000
    price, now_ms = 2_500_000, int(time.time() * 1000)
    late = [orjson.dumps({
        "schema_version": 1, "impression_id": f"late-{i:06d}", "auction_id": f"late-{i:06d}",
        "event_time": start + i * 7_000, "received_at": now_ms, "app_id": "app_00", "ad_unit_id": "unit_000",
        "network": "network_a", "country": "US", "device_os": "iOS", "test_mode": False,
        "price_cpm_micros": price, "consent": False, "hashed_user_id": ""}) for i in range(1000)]
    fresh_topic("late")
    send("late", late, [b"%d" % i for i in range(1000)])
    group = f"late-{now_ms}"
    proc, lag = start_consumer("late", group, DB), Lag("late", group)
    while lag.total():
        time.sleep(0.2)
    proc.kill()
    proc.wait()
    truth[day1] = (truth[day1][0] + 1000, truth[day1][1] + 1000 * price)
    before = ch.command("SELECT max(source_loaded_at) FROM revenue_hourly")
    out["late_events_for_day_1"] = dbt("run") | {
        "events": 1000, "hours_rebuilt": hours_written_since(before),
        "hours_in_table": ch.command("SELECT uniqExact(event_hour) FROM revenue_hourly"), "exact_every_day": daily() == truth}

    # Damage day 2, check the tests notice, then rebuild only that day.
    day2 = sorted(truth)[1]
    others = f"SELECT groupBitXor(cityHash64(*)) FROM revenue_hourly WHERE event_date != '{day2}'"
    untouched = ch.command(others)
    ch.command(f"DELETE FROM revenue_hourly WHERE event_date = '{day2}' AND network = 'network_c'")
    caught = dbt("test", must_pass=False)
    fixed = dbt("run", "--vars", json.dumps({"backfill_from": day2, "backfill_to": day2}))
    out["backfill_of_day_2"] = {
        "damage_caught_by": caught["failed"], "seconds": fixed["seconds"], "exact_every_day": daily() == truth,
        "other_days_unchanged": ch.command(others) == untouched, "tests_after": dbt("test")}

    out["columns_naming_a_user_in_long_lived_tables"] = ch.command(
        "SELECT count() FROM system.columns WHERE database = currentDatabase() "
        "AND table IN ('fct_impressions', 'revenue_hourly') AND (name LIKE '%user%' OR name LIKE '%advertising%')")
    write("transform.json", out)

    nodes = json.loads((ROOT / "dbt" / "target" / "manifest.json").read_text())
    lines = []
    for name, node in sorted(nodes["nodes"].items()):
        if node["resource_type"] in ("model", "test"):
            parents = ", ".join(p.split(".")[-1] for p in node["depends_on"]["nodes"])
            lines.append(f"{node['resource_type']:5}  {node['name'][:60]:60}  reads  {parents}")
    (RESULTS / "lineage.txt").write_text("\n".join(lines) + "\n")
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
