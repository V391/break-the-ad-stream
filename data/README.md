# Sample data

Everything here is made up. `sample_events.jsonl` holds a handful of messages in the order they arrive, so you can see their shape.
One is cut off on purpose, and any repeated `impression_id` is a deliberate copy.

The full stream is generated when the experiments run (`src/generate.py`, seed 20261228). The same seed gives the same
impressions, prices and delays. The dates follow today's date, so the 30 day retention rule never deletes them.
