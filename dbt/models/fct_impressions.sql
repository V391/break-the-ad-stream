{{ config(
    materialized='incremental',
    incremental_strategy='append',
    engine='ReplacingMergeTree(loaded_at)',
    partition_by='toYYYYMM(event_date)',
    order_by='(event_date, app_id, ad_unit_id, impression_id)',
    ttl='event_date + INTERVAL 400 DAY DELETE'
) }}

-- Grain: one production impression. Rows are only added; repeats collapse on
-- the sorting key, so running this twice changes nothing.
-- No user ID and no consent flag: this table outlives the raw one.
SELECT
    impression_id,
    auction_id,
    event_date,
    toStartOfHour(event_time) AS event_hour,
    event_time,
    received_at,
    app_id,
    ad_unit_id,
    placement,
    network,
    country,
    device_os,
    price_cpm_micros,
    ingested_at,
    now64(3, 'UTC') AS loaded_at
FROM {{ source('stream', 'raw_impressions') }} FINAL
WHERE test_mode = 0
{% if var('backfill_from') %}
  AND event_date BETWEEN '{{ var("backfill_from") }}' AND '{{ var("backfill_to") }}'
{% elif is_incremental() %}
  AND ingested_at > (SELECT max(ingested_at) FROM {{ this }}) - INTERVAL {{ var('overlap_seconds') }} SECOND
  -- The overlap is re-read, but only rows not already here are added, so a run
  -- with nothing new reopens no hours.
  AND (impression_id, ingested_at) NOT IN (
      SELECT impression_id, ingested_at FROM {{ this }}
      WHERE ingested_at > (SELECT max(ingested_at) FROM {{ this }}) - INTERVAL {{ var('overlap_seconds') }} SECOND
  )
{% endif %}
