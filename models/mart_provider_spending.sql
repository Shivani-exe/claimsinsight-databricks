{{ config(materialized='table') }}

WITH provider_metrics AS (
    SELECT
        p.provider_id,
        COUNT(*) AS claim_segments,
        COUNT(DISTINCT c.claim_id) AS unique_claims,
        COUNT(DISTINCT c.beneficiary_id) AS beneficiaries,
        SUM(c.paid_amount) AS net_payments,
        ROUND(AVG(c.paid_amount), 2) AS avg_payment
    FROM {{ ref('dim_provider') }} p
    JOIN {{ ref('stg_claims') }} c
        ON p.provider_id = c.provider_id
    GROUP BY p.provider_id
)

SELECT
    *,
    ROUND(
        100.0 * net_payments
        / NULLIF(SUM(net_payments) OVER (), 0),
        2
    ) AS share_of_total_payment_pct
FROM provider_metrics
