SELECT *
FROM {{ source('banking_raw', 'CDC_EVENTS') }}