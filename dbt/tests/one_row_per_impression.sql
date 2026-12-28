-- Fails if any impression is counted twice.
SELECT impression_id, count() AS copies
FROM {{ ref('fct_impressions') }} FINAL
GROUP BY impression_id
HAVING copies > 1
