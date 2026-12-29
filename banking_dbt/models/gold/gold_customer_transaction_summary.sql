WITH transactions AS (

    SELECT
        c.customer_id,
        c.first_name,
        c.last_name,
        t.transaction_id,
        t.account_id,
        t.transaction_type,
        t.amount,
        t.status,
        t.created_at,
        a.currency

    FROM {{ ref('silver_transactions') }} t

    LEFT JOIN {{ ref('silver_accounts') }} a
        ON t.account_id = a.account_id

    LEFT JOIN {{ ref('silver_customers') }} c
        ON a.customer_id = c.customer_id

)

SELECT
    customer_id,
    first_name,
    last_name,
    currency,

    COUNT(transaction_id) AS total_transactions,

    SUM(CASE
        WHEN transaction_type = 'DEPOSIT' THEN amount
        ELSE 0
    END) AS total_deposit_amount,

    SUM(CASE
        WHEN transaction_type = 'WITHDRAWAL' THEN amount
        ELSE 0
    END) AS total_withdrawal_amount,

    AVG(amount) AS average_transaction_amount,

    SUM(CASE
        WHEN status = 'COMPLETED' THEN 1
        ELSE 0
    END) AS successful_transactions,

    SUM(CASE
        WHEN status = 'FAILED' THEN 1
        ELSE 0
    END) AS failed_transactions

FROM transactions

GROUP BY
    customer_id,
    first_name,
    last_name,
    currency