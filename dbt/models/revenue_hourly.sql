{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='event_hour',
    engine='MergeTree',
    partition_by='toYYYYMM(event_date)',
    order_by='(event_hour, app_id, ad_unit_id, network, country)'
) }}

-- Grain: hour, app, ad unit, network, country.
-- A late event reopens its own hour. That hour is rebuilt whole, never added to.
SELECT
    event_date,
    event_hour,
    app_id,
    ad_unit_id,
    network,
    country,
    count() AS impressions,
    sum(price_cpm_micros) AS price_cpm_micros,
    max(loaded_at) AS source_loaded_at
FROM {{ ref('fct_impressions') }} FINAL
{% if var('backfill_from') %}
WHERE event_date BETWEEN '{{ var("backfill_from") }}' AND '{{ var("backfill_to") }}'
{% elif is_incremental() %}
WHERE event_hour IN (
    SELECT DISTINCT event_hour FROM {{ ref('fct_impressions') }}
    WHERE loaded_at > (SELECT max(source_loaded_at) FROM {{ this }})
)
{% endif %}
GROUP BY event_date, event_hour, app_id, ad_unit_id, network, country
