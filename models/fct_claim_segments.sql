{{ config(materialized='view') }}

SELECT
    claim_id,
    segment,
    beneficiary_id,
    provider_id,
    diagnosis_code,
    claim_through_date,
    service_year,
    service_month,
    CAST(paid_amount AS DECIMAL(18,2)) AS paid_amount,
    event_version
FROM {{ ref('stg_claims') }}
