{{ config(materialized='table') }}

select
    service_year,
    service_month,

    count(*) as claim_segments,
    count(distinct claim_id) as unique_claims,
    count(distinct beneficiary_id) as beneficiaries,

    sum(paid_amount) as net_payments,
    round(avg(paid_amount), 2) as avg_payment,

    current_timestamp() as refreshed_at

from {{ ref('stg_claims') }}

where claim_through_date is not null

group by
    service_year,
    service_month
