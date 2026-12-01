{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key=['claim_id', 'segment']
    )
}}

SELECT
    claim_id,
    CAST(segment AS INT) AS segment,
    CAST(paid_amount AS DECIMAL(18,2)) AS paid_amount,
    CAST(event_version AS INT) AS event_version
FROM {{ ref('incremental_claims_demo') }} s

{% if is_incremental() %}

WHERE NOT EXISTS (
    SELECT 1
    FROM {{ this }} t
    WHERE t.claim_id = s.claim_id
      AND t.segment = CAST(s.segment AS INT)
      AND t.event_version >= CAST(s.event_version AS INT)
)

{% endif %}
