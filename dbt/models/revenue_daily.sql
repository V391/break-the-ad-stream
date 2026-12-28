{{ config(materialized='view') }}

-- Grain: day, app. This is what a customer would see.
-- `status` turns final once the day has been closed for final_after_hours.
SELECT
    event_date,
    app_id,
    sum(h.impressions) AS impressions,
    toDecimal128(sum(h.price_cpm_micros), 9) / 1000000000 AS revenue_usd,
    round(sum(h.price_cpm_micros) / 1e6 / sum(h.impressions), 4) AS ecpm_usd,
    if(now('UTC') >= toDateTime(event_date + 1, 'UTC') + INTERVAL {{ var('final_after_hours') }} HOUR,
       'final', 'provisional') AS status
FROM {{ ref('revenue_hourly') }} AS h
GROUP BY event_date, app_id
