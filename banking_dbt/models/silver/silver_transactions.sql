WITH transactions_events AS (

    SELECT
        COALESCE(
            PARSE_JSON(VALUE_JSON):payload:after:id::NUMBER,
            PARSE_JSON(VALUE_JSON):payload:before:id::NUMBER
        ) AS TRANSACTION_ID,

        COALESCE(
            PARSE_JSON(VALUE_JSON):payload:after:account_id::NUMBER,
            PARSE_JSON(VALUE_JSON):payload:before:account_id::NUMBER
        ) AS ACCOUNT_ID,

        PARSE_JSON(VALUE_JSON):payload:after:amount::NUMBER(18,2) AS AMOUNT,
        PARSE_JSON(VALUE_JSON):payload:after:txn_type::VARCHAR AS TRANSACTION_TYPE,
        PARSE_JSON(VALUE_JSON):payload:after:related_account_id::NUMBER AS RELATED_ACCOUNT_ID,
        PARSE_JSON(VALUE_JSON):payload:after:status::VARCHAR AS STATUS,
        PARSE_JSON(VALUE_JSON):payload:after:created_at::TIMESTAMP_TZ AS CREATED_AT,

        PARSE_JSON(VALUE_JSON):payload:op::VARCHAR AS OPERATION,

        "partition" AS KAFKA_PARTITION,
        "offset" AS KAFKA_OFFSET

    FROM {{ ref('stg_cdc_events') }}
    WHERE TOPIC = 'banking_server.public.transactions'

),latest_transactions_events AS (

    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY TRANSACTION_ID
            ORDER BY KAFKA_OFFSET DESC
        ) AS ROW_NUM
    FROM transactions_events

)
SELECT *
FROM latest_transactions_events     
WHERE ROW_NUM = 1
  AND OPERATION != 'd'