SELECT
    customer_id,
    currency,
    COUNT(*) AS record_count
FROM {{ ref('gold_customer_account_summary') }}
GROUP BY
    customer_id,
    currency
HAVING COUNT(*) > 1