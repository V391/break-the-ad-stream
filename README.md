# Break the ad stream, keep the revenue right

**What this is.** A small streaming pipeline that turns ad impressions into daily revenue, and a set of experiments that break it on purpose. The impressions are made up, so the true revenue is known before anything is sent. After every crash, slowdown and replay, the pipeline's number is compared with the truth.

![How it is built and what it found](docs/overview.png)

## The short version

3 million impressions, 45,311 repeated events and 300 unreadable messages went through one run. During it, a consumer was killed, ClickHouse was slowed to a tenth of a CPU, and then ClickHouse was killed.

| | Revenue | Error |
|---|---|---|
| True revenue | $14,789.16 | |
| This pipeline | $14,789.16 | none, on every day |
| A running total updated on each insert | $15,116.99 | 2.2% too high |

Then I deleted everything written during the outage, which removed 31% of revenue, and replayed that window from the stream. Revenue was exact again. I replayed it a second time and it was still exact. The running total was 66% too high by then, because it counts every repeat.

## What happened when things broke

Three runs each, 10,000 events a second. The figures are the worst of the three.

| What I broke | Most messages waiting | Back to normal after the fix | Revenue error |
|---|---|---|---|
| Nothing | 22,000 | | none |
| Consumer killed after writing, before confirming | 68,000 | 0.7 s | none |
| **Same kill, but confirming before writing** | 54,000 | 0.4 s | **4.7% lost** |
| ClickHouse slowed to a tenth of a CPU for 10 s | 58,000 | 0.1 s | none |
| ClickHouse killed for 8 s | 114,000 | 2.6 s | none |
| 60,000 events sent twice | 20,000 | | none |

The third row is the one to remember. It recovered fast and every service looked healthy, but the money was gone.

![Messages waiting while things break](docs/lag.png)

## Which partition key

| Key | Busiest partition, against the average | Time to load 507,532 messages |
|---|---|---|
| App | 4.5 times | 5.5 s |
| Ad unit | 2.6 times | 3.3 s |
| **Impression** | 1.0 times | 3.7 s |

I picked the impression. Ad unit loaded just as fast here, but its busiest partition carries 2.6 times the average, so it is the first to fall behind as traffic grows. Copies of an impression land on the same partition with all three keys.

## When is a day final?

Some events arrive hours after the day closes. This is the revenue still missing on the worst of three days:

| Hours after the day closes | 0 | 1 | 6 | 12 | 24 | 28 | 40 |
|---|---|---|---|---|---|---|---|
| Still missing | 0.59% | 0.46% | 0.26% | 0.18% | 0.12% | 0.10% | 0.05% |

**My call: show the day at once, marked provisional, and mark it final at 28 hours.** Waiting 12 more hours only recovers another 0.05%. Revenue that arrives later still lands in the table, and should be shown to a customer as a correction.

The hour depends on how late events run, and I assumed that pattern. With a lighter pattern the same rule gives 1 hour. With a heavier one it gives 57. The method is what carries over: measure the lateness, pick the error you can live with, read off the hour.

## The tables people use

dbt builds a fact table, an hourly table and a daily view, with nine tests.

- **Late events:** 1,000 events turned up for a day that had closed. The run rebuilt 2 of 72 hours, and every day matched the truth.
- **Nothing new:** running it again rebuilt no hours.
- **Damage:** I deleted one demand network from one day. A test caught it, a one day backfill fixed it, and the other days did not change.
- **Consent:** 837,731 impressions had no consent, and none were stored with a user ID. The consumer drops the ID, and the table refuses the row if one gets through.
- **Retention:** raw events expire after 30 days. The tables kept longer have no user column.

Which scheduler should run this for a small team? [My one page answer is Dagster with dbt](docs/scheduler-choice.md).

## Run it

You need Docker and Python 3.13.

```
python -m venv .venv
.venv\Scripts\activate            (Mac or Linux: source .venv/bin/activate)
pip install -r requirements.txt
python run_all.py --quick
```

`--quick` runs the tests, the 3 million impression run, the replay and dbt. Leave it off to repeat every experiment and redraw the pictures, which takes about 20 minutes. Stop the services with `docker compose down -v`.

## What this does not cover

It runs on one laptop, with one broker and one ClickHouse server. It does not test losing a broker, running across regions, or billions of events a day.

[How it was built](HOW-IT-WAS-BUILT.md) explains the choices, the assumptions, and which run each number came from.
