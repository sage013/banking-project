WITH customer_events AS (

    SELECT
COALESCE(
    PARSE_JSON(VALUE_JSON):payload:after:id::NUMBER,
    PARSE_JSON(VALUE_JSON):payload:before:id::NUMBER
) AS CUSTOMER_ID    ,    PARSE_JSON(VALUE_JSON):payload:after:first_name::VARCHAR AS FIRST_NAME,
        PARSE_JSON(VALUE_JSON):payload:after:last_name::VARCHAR AS LAST_NAME,
        PARSE_JSON(VALUE_JSON):payload:after:email::VARCHAR AS EMAIL,
        PARSE_JSON(VALUE_JSON):payload:after:created_at::TIMESTAMP AS CREATED_AT,
        PARSE_JSON(VALUE_JSON):payload:op::VARCHAR AS OPERATION,
        PARSE_JSON(VALUE_JSON):payload:source:lsn::NUMBER AS SOURCE_LSN,
        "partition" AS KAFKA_PARTITION,
        "offset" AS KAFKA_OFFSET

    FROM {{ ref('stg_cdc_events') }}
    WHERE TOPIC = 'banking_server.public.customers'

),

latest_customer_events AS (

    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY CUSTOMER_ID
            ORDER BY SOURCE_LSN DESC, KAFKA_PARTITION DESC, KAFKA_OFFSET DESC
        ) AS ROW_NUM
    FROM customer_events

)

SELECT *
FROM latest_customer_events
WHERE ROW_NUM = 1
  AND OPERATION != 'd'