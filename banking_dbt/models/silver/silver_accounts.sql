WITH accounts_events AS (

    SELECT
        COALESCE(
    PARSE_JSON(VALUE_JSON):payload:after:id::NUMBER,
    PARSE_JSON(VALUE_JSON):payload:before:id::NUMBER
) AS ACCOUNT_ID,
     COALESCE(
    PARSE_JSON(VALUE_JSON):payload:after:customer_id::NUMBER,
    PARSE_JSON(VALUE_JSON):payload:before:customer_id::NUMBER
) AS CUSTOMER_ID,
        PARSE_JSON(VALUE_JSON):payload:after:account_type::VARCHAR AS ACCOUNT_TYPE,
        PARSE_JSON(VALUE_JSON):payload:after:balance::NUMBER(18,2) AS BALANCE,
        PARSE_JSON(VALUE_JSON):payload:after:currency::VARCHAR AS CURRENCY,
        PARSE_JSON(VALUE_JSON):payload:after:created_at::TIMESTAMP AS CREATED_AT,
        PARSE_JSON(VALUE_JSON):payload:op::VARCHAR AS OPERATION,
        "partition" AS KAFKA_PARTITION,
        "offset" AS KAFKA_OFFSET

    FROM {{ ref('stg_cdc_events') }}
    WHERE TOPIC = 'banking_server.public.accounts'

),latest_accounts_events AS (  
    
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY ACCOUNT_ID
ORDER BY KAFKA_OFFSET DESC
        ) AS ROW_NUM
    FROM accounts_events

)

SELECT *
FROM latest_accounts_events
WHERE ROW_NUM = 1
  AND OPERATION != 'd'  