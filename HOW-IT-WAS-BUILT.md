# How it was built

Enough to rebuild this from an empty folder, and to trace each README number to the run that made it.

## The order

1. **Know the truth first.** `src/generate.py` makes impressions from a fixed seed and adds up the true revenue per day before anything is sent. Every later check compares with that. It also adds copies, late arrivals, test traffic, a message format change on day 2, and messages cut off halfway.
2. **Store it so repeats are harmless.** `sql/schema.sql` keys the raw table by app, ad unit and impression, so copies collapse into one row. Prices are whole numbers (millionths of a dollar), so sums match to the last digit.
3. **Read the stream.** `src/consumer.py` batches messages, inserts them, then commits the offset. In that order, a crash repeats rows and never loses them.
4. **Break it.** `src/experiments.py failures` runs six situations, three times each. `main` puts every fault into one 3 million impression run.
5. **Lose a window and replay it.** `main` then deletes everything written during the outage and reads that window again from the stream. Twice, because a replay that is only safe once is not safe.
6. **Build the tables people use.** `dbt/` has the fact table, the hourly table and a daily view. `src/transform.py` runs them through late events, a run with nothing new, and a damaged day.
7. **Decide when a day is final.** `src/experiments.py final` measures how much revenue is still missing at each hour after a day closes.

## Choices worth explaining

**The key is the impression, not the app.** Keying by app keeps an app's events in order, which nothing here needs, and one big app then overloads one partition. The impression spreads evenly, and copies still land on the same partition.

**Backpressure pauses the reading, not the polling.** When ClickHouse falls behind, the consumer holds a few batches, pauses its partitions and keeps polling. Memory stays bounded, the messages wait in the stream, and the group does not decide the consumer has died.

**Insert retries never give up.** The offset is not committed, so nothing is lost by waiting. In a real service this needs an alert on lag, because the consumer looks healthy while it retries.

**The live running total is in here to fail.** A ClickHouse materialized view adds up each insert as it arrives, before copies are merged. It is quick, and wrong after any repeat. The README shows by how much.

**The hourly table is rebuilt by the hour, never added to.** A late event reopens its own hour. That hour is deleted and written again, so running it twice gives the same answer.

**The user ID is dropped in the consumer, and the table also refuses it.** If someone later writes a second consumer and forgets, the insert fails instead of storing it. The long lived tables have no user column at all.

**One broker, one copy of each message.** Fine on a laptop. A real cluster needs three copies, or losing one broker loses messages.

**The failure runs send 10,000 events a second, on purpose.** My first attempt sent 40,000, and the healthy run got slower each time I repeated it: 32,000 messages waiting, then 187,000, then 502,000. The insert timings showed ClickHouse using five times the processor time for the same work. The laptop had dimmed its screen and halved its processor speed. At 10,000 a second even the slowed machine keeps up, and the experiment now refuses to report anything unless the healthy runs stay flat.

## Where each number comes from

| README number | File in `results/` | Made by |
|---|---|---|
| Partition skew and read speed | `partition_keys.json` | `python -m src.experiments keys` |
| Failure table and the lag chart | `failures.json`, `lag_curves.json` | `python -m src.experiments failures` |
| Exact revenue, the replay, consent | `main_run.json` | `python -m src.experiments main` |
| When a day is final | `finality.json` | `python -m src.experiments final` |
| Late events, damage, backfill | `transform.json` | `python -m src.transform` |
| Which model reads which | `lineage.txt` | `python -m src.transform` |

Revenue, counts and error percentages come out the same each time for the finished tables. Timings, waiting messages and the live total's error move a little from run to run, because they depend on where the kill lands and on the machine. These ran on a 22 thread Windows laptop, with ClickHouse limited to 4 CPUs and Redpanda to 2.

## What is assumed

- **How late events arrive.** The mix is in `LATENESS` at the top of `src/generate.py`: 92% within seconds, 6% around 20 minutes, 1.8% around 4 hours, 0.2% between half a day and two and a half days. `finality.json` also has a lighter and a heavier mix.
- **How often events repeat**: 1.5% of impressions arrive twice.
- **Consent**: 72% of impressions carry a clear yes.
- **Retention**: 30 days for raw events, 400 days for the fact table, 3 days for the stream.
- **A revenue day is a UTC day.** A partner that reports in another time zone has to be matched on its own days, not shifted into these.
