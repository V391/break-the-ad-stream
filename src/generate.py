"""Made-up impression events with a known true revenue.

The random draws depend only on the seed. The dates follow today's date, so the
30 day retention rule never deletes the sample data. Day 1 is six days ago.
"""
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import numpy as np
import orjson

SEED = 20261228
DAY_MS = 86_400_000

# Share of events and how late they arrive. Assumed, not measured at any company.
# (share, kind, a, b): "exp" has mean a seconds; "uniform" runs from a to b seconds.
LATENESS = {
    "light": [(0.970, "exp", 3, 0), (0.025, "exp", 900, 0), (0.0045, "exp", 7200, 0), (0.0005, "uniform", 43200, 129600)],
    "base": [(0.920, "exp", 3, 0), (0.060, "exp", 1200, 0), (0.018, "exp", 14400, 0), (0.002, "uniform", 43200, 216000)],
    "heavy": [(0.850, "exp", 3, 0), (0.100, "exp", 1800, 0), (0.040, "exp", 21600, 0), (0.010, "uniform", 43200, 259200)],
}

NETWORKS = np.array([f"network_{c}" for c in "abcdefg"])
COUNTRIES = np.array(["US", "GB", "DE", "BR", "IN", "JP", "TR", "VN"])


@dataclass
class Stream:
    bodies: list          # message bytes, in the order they arrive
    impression: np.ndarray  # which impression each message is about, -1 for unreadable
    app: np.ndarray       # app index per message
    unit: np.ndarray      # ad unit index per message
    truth: dict           # date string -> (impressions, price_cpm_micros)
    copies: int
    unreadable: int
    unique: int


def first_day(days: int) -> datetime:
    today = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    return today - timedelta(days=days + 3)


def delays_ms(rng, n, profile):
    """Milliseconds between the impression and its arrival."""
    parts = LATENESS[profile]
    which = rng.choice(len(parts), size=n, p=[p[0] for p in parts])
    out = np.zeros(n)
    for i, (_, kind, a, b) in enumerate(parts):
        m = which == i
        out[m] = rng.exponential(a, m.sum()) if kind == "exp" else rng.uniform(a, b, m.sum())
    return (np.minimum(out, 3 * 86400) * 1000).astype(np.int64)


def make(n=1_000_000, days=3, copies=0.015, unreadable=0.0001, profile="base", seed=SEED) -> Stream:
    rng = np.random.default_rng(seed)
    start = first_day(days)
    start_ms = int(start.timestamp() * 1000)

    # Traffic follows a daily curve and a few apps carry most of it.
    hour_w = 1 + 0.6 * np.sin((np.arange(24) - 9) / 24 * 2 * np.pi)
    hour = rng.choice(24, size=n, p=hour_w / hour_w.sum())
    day = rng.integers(0, days, n)
    event_ms = start_ms + day * DAY_MS + hour * 3_600_000 + rng.integers(0, 3_600_000, n)
    app_w = 1 / np.arange(1, 41) ** 1.2
    app = rng.choice(40, size=n, p=app_w / app_w.sum())
    unit = app * 3 + rng.choice(3, size=n, p=[0.6, 0.3, 0.1])
    price = np.round(rng.lognormal(1.2, 0.9, n) * 1_000_000).astype(np.int64)  # CPM in millionths of a dollar
    test = rng.random(n) < 0.01
    consent = rng.random(n) < 0.72
    network = NETWORKS[rng.integers(0, 7, n)]
    country = COUNTRIES[rng.choice(8, size=n, p=[0.35, 0.1, 0.1, 0.12, 0.13, 0.08, 0.06, 0.06])]
    ios = rng.random(n) < 0.45
    user = rng.integers(0, n // 5 + 1, n)
    received_ms = event_ms + delays_ms(rng, n, profile)

    again = np.flatnonzero(rng.random(n) < copies)
    again_ms = received_ms[again] + (rng.exponential(600, again.size) * 1000).astype(np.int64) + 1
    bad = rng.integers(0, n, int(n * unreadable))

    idx = np.concatenate([np.arange(n), again, bad])
    arrive = np.concatenate([received_ms, again_ms, received_ms[bad]])
    is_bad = np.zeros(idx.size, bool)
    is_bad[n + again.size:] = True
    order = np.argsort(arrive, kind="stable")
    idx, arrive, is_bad = idx[order], arrive[order], is_bad[order]

    v2_from = start_ms + DAY_MS  # from day 2 the app sends a new field, `placement`
    bodies = []
    for i, at, broken in zip(idx.tolist(), arrive.tolist(), is_bad.tolist()):
        if broken:
            bodies.append(b'{"schema_version":1,"impression_id":')
            continue
        e = {
            "schema_version": 1,
            "impression_id": f"imp-{seed}-{i:08d}",
            "auction_id": f"auc-{i:08d}",
            "event_time": int(event_ms[i]),
            "received_at": at,
            "app_id": f"app_{app[i]:02d}",
            "ad_unit_id": f"unit_{unit[i]:03d}",
            "network": str(network[i]),
            "country": str(country[i]),
            "device_os": "iOS" if ios[i] else "Android",
            "test_mode": bool(test[i]),
            "price_cpm_micros": int(price[i]),
            "consent": bool(consent[i]),
            "hashed_user_id": f"u{user[i]:08x}",
        }
        if event_ms[i] >= v2_from:
            e["schema_version"] = 2
            e["placement"] = "level_end" if i % 2 else "home"
        bodies.append(orjson.dumps(e))

    truth = {}
    for d in range(days):
        m = (day == d) & ~test
        truth[(start + timedelta(days=d)).strftime("%Y-%m-%d")] = (int(m.sum()), int(price[m].sum()))
    return Stream(bodies, np.where(is_bad, -1, idx), app[idx], unit[idx], truth, int(again.size), int(bad.size), n)


def finality_curve(profile, hours=72, n=3_000_000, days=3, seed=SEED):
    """Share of a day's revenue still missing h hours after the day closes."""
    rng = np.random.default_rng(seed + 1)
    hour_w = 1 + 0.6 * np.sin((np.arange(24) - 9) / 24 * 2 * np.pi)
    offset = rng.choice(24, size=n, p=hour_w / hour_w.sum()) * 3_600_000 + rng.integers(0, 3_600_000, n)
    price = np.round(rng.lognormal(1.2, 0.9, n) * 1_000_000)
    after_close = offset + delays_ms(rng, n, profile) - DAY_MS
    return [float(price[after_close > h * 3_600_000].sum() / price.sum()) for h in range(hours + 1)]
