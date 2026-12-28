SELECT impression_id
FROM {{ source('stream', 'raw_impressions') }}
WHERE consent = 0 AND hashed_user_id != ''
