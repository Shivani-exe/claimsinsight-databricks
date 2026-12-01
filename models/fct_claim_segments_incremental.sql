{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key=['claim_id', 'segment'],
        file_format='delta'
    )
}}

WITH source_claims AS (
    SELECT *
    FROM {{ ref('fct_claim_segments') }}
)

SELECT s.*
FROM source_claims s

{% if is_incremental() %}

LEFT JOIN {{ this }} t
    ON s.claim_id = t.claim_id
    AND s.segment = t.segment

WHERE t.claim_id IS NULL
   OR s.event_version > t.event_version

{% endif %}
