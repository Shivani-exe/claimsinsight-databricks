{{ config(materialized='view') }}

select
    claim_id,
    segment,
    beneficiary_id,
    provider_id,
    diagnosis_code,
    claim_through_date,
    paid_amount,
    event_version,
    year(claim_through_date) as service_year,
    date_trunc('month', claim_through_date) as service_month

from {{ source('cms_mvp2', 'silver_claims_current_mvp2') }}
