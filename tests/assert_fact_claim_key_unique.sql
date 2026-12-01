-- FAIL if a claim-segment business key is repeated.
SELECT
    claim_id,
    segment,
    COUNT(*) AS occurrences
FROM {{ ref('fct_claim_segments') }}
GROUP BY claim_id, segment
HAVING COUNT(*) > 1
