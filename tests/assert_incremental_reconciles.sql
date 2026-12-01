-- A dbt test PASSES when this query returns zero rows.

WITH expected AS (
    SELECT
        claim_id,
        segment,
        paid_amount,
        event_version
    FROM {{ ref('fct_claim_segments') }}
),

actual AS (
    SELECT
        claim_id,
        segment,
        paid_amount,
        event_version
    FROM {{ ref('fct_claim_segments_incremental') }}
),

mismatches AS (
    SELECT
        COALESCE(e.claim_id, a.claim_id) AS claim_id,
        COALESCE(e.segment, a.segment) AS segment
    FROM expected e
    FULL OUTER JOIN actual a
      ON e.claim_id = a.claim_id
     AND e.segment = a.segment
    WHERE e.claim_id IS NULL
       OR a.claim_id IS NULL
       OR NOT (e.paid_amount <=> a.paid_amount)
       OR NOT (e.event_version <=> a.event_version)
)

SELECT * FROM mismatches

UNION ALL

SELECT claim_id, segment
FROM actual
GROUP BY claim_id, segment
HAVING COUNT(*) > 1
