"""Rebuilds every number in the README, from an empty machine.

    python run_all.py           everything, about 20 minutes
    python run_all.py --quick   the main run, dbt and the tests, a few minutes
"""
import subprocess
import sys
import time

QUICK = "--quick" in sys.argv
PY = sys.executable

STEPS = [
    ("Start Redpanda and ClickHouse", ["docker", "compose", "up", "-d", "--wait"]),
    ("Tests", [PY, "-m", "pytest", "-q", "-p", "no:cacheprovider"]),
    ("Every fault in one run, then replay", [PY, "-m", "src.experiments", "main", "final"]),
    ("dbt: build, late events, backfill", [PY, "-m", "src.transform"]),
]
if not QUICK:
    STEPS += [
        ("Partition keys and failures, three runs each", [PY, "-m", "src.experiments", "keys", "failures"]),
        ("Pictures", [PY, "docs/make_overview.py"]),
        ("Pictures", [PY, "docs/make_lag_chart.py"]),
    ]

for name, command in STEPS:
    print(f"\n== {name}", flush=True)
    begin = time.monotonic()
    if subprocess.run(command).returncode:
        sys.exit(f"Stopped at: {name}")
    print(f"   {time.monotonic() - begin:.0f} s", flush=True)
print("\nDone. Numbers are in results/. Stop the services with: docker compose down -v")
