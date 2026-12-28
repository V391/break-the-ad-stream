-- Fails for any day still held in raw where the fact table lost or gained revenue.
SELECT r.event_date, r.n, f.n, r.v, f.v
FROM (SELECT event_date, count() AS n, sum(price_cpm_micros) AS v
      FROM {{ source('stream', 'raw_impressions') }} FINAL WHERE test_mode = 0 GROUP BY event_date) AS r
LEFT JOIN (SELECT event_date, count() AS n, sum(price_cpm_micros) AS v
      FROM {{ ref('fct_impressions') }} FINAL GROUP BY event_date) AS f USING (event_date)
WHERE r.n != f.n OR r.v != f.v
