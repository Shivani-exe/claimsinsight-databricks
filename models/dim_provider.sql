{{ config(materialized='view') }}

SELECT DISTINCT
    provider_id
FROM {{ ref('stg_claims') }}
WHERE provider_id IS NOT NULL
