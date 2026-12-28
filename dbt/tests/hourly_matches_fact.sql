-- Fails for any day where the hourly table and the fact table disagree at all.
SELECT f.event_date, f.n, h.n, f.v, h.v
FROM (SELECT event_date, count() AS n, sum(price_cpm_micros) AS v
      FROM {{ ref('fct_impressions') }} FINAL GROUP BY event_date) AS f
FULL JOIN (SELECT event_date, sum(impressions) AS n, sum(price_cpm_micros) AS v
      FROM {{ ref('revenue_hourly') }} GROUP BY event_date) AS h USING (event_date)
WHERE f.n != h.n OR f.v != h.v
