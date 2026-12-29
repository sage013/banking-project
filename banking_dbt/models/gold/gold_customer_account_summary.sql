WITH customer_accounts AS (

    SELECT
        c.customer_id,
        c.first_name,
        c.last_name,
        c.email,
        a.account_id,
        a.account_type,
        a.balance,
        a.currency

    FROM {{ ref('silver_customers') }} c

    LEFT JOIN {{ ref('silver_accounts') }} a
        ON c.customer_id = a.customer_id

)

SELECT
    customer_id,
    first_name,
    last_name,
    email,
    currency,
    COUNT(DISTINCT account_id) AS total_accounts,
    COALESCE(SUM(balance), 0) AS total_balance

FROM customer_accounts

GROUP BY
    customer_id,
    first_name,
    last_name,
    email,
    currency