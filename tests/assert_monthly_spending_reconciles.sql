-- Test: Monthly reporting must reconcile to Silver.
-- dbt passes when this query returns ZERO rows.

WITH source_totals AS (
    SELECT
        COUNT(*) AS claim_segments,
        SUM(paid_amount) AS net_payments
    FROM {{ ref('stg_claims') }}
    WHERE claim_through_date IS NOT NULL
),

mart_totals AS (
    SELECT
        SUM(claim_segments) AS claim_segments,
        SUM(net_payments) AS net_payments
    FROM {{ ref('mart_monthly_spending') }}
)

SELECT
    s.claim_segments AS source_claims,
    m.claim_segments AS mart_claims,
    s.net_payments AS source_payments,
    m.net_payments AS mart_payments
FROM source_totals s
CROSS JOIN mart_totals m
WHERE
    NOT (s.claim_segments <=> m.claim_segments)
    OR NOT (s.net_payments <=> m.net_payments)
