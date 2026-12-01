# Data-quality checks

The project retains all **8 actual dbt data tests**: five YAML not-null tests and three singular SQL tests. dbt data tests pass when their failure query returns zero rows.

| Test | Contract | Fresh live result |
| --- | --- | --- |
| `not_null_fct_claim_segments_claim_id` | Fact claim ID populated | PASS, 0 failures |
| `not_null_fct_claim_segments_segment` | Fact segment populated | PASS, 0 failures |
| `not_null_fct_claim_segments_incremental_claim_id` | Incremental claim ID populated | PASS, 0 failures |
| `not_null_fct_claim_segments_incremental_segment` | Incremental segment populated | PASS, 0 failures |
| `not_null_fct_claim_segments_incremental_event_version` | Incremental event version populated | PASS, 0 failures |
| `assert_fact_claim_key_unique` | No repeated fact `(claim_id, segment)` | PASS, 0 failures |
| `assert_monthly_spending_reconciles` | Monthly total count/payment equals staging restricted to nonnull claim-through dates | PASS, 0 failures |
| `assert_incremental_reconciles` | Full outer comparison of fact/incremental keys, payments, and versions; also rejects duplicate incremental keys | PASS, 0 failures |

Results were obtained by executing `dbt test --no-partial-parse` against existing `workspace.claiminsight_mvp3` objects on November 30, 2026, America/Chicago. [Sanitized result artifact](../evidence/live_dbt_tests.json) records the exact unique IDs and failure counts. No data tests were inferred from `dbt docs generate` results.

## Payment and aggregation semantics

Fact payments are `decimal(18,2)`. The marts retain signed amounts; negative and zero values are not filtered out. Databricks widens decimal sums, avoiding float comparison. The monthly reconciliation test uses null-safe equality for counts/totals. Its SQL was preserved unchanged.

Monthly counts describe claim segments; `unique_claims` is separately counted by claim ID. Monthly/provider beneficiary counts are distinct **within each group**, so their sum is not an annual distinct population. Provider share uses included providers' signed net payments as its denominator, rounded to two decimals, and returns null if the denominator is zero. It is a concentration measure, not an attribution of clinical causality or savings.

## Coverage boundaries

- The monthly test checks overall totals, not every month's values; it intentionally excludes null claim-through dates. Independent verification found zero missing dates in the current fact.
- Incremental reconciliation compares keys, payment, and event version, not every nonfinancial field. A same-version nonpayment correction is not selected by the model.
- No source-freshness check, provider relationship test, or complete row-level source contract was added. The provider dimension filters only null IDs; an empty-string provider would remain.
- No new dbt test was added for the demo. Read-only SQL independently verified its current final rows, total, and key uniqueness; the correction transition itself was not replayed.
- Offline `dbt parse` checks project/Jinja/YAML/configuration and dependency resolution. It does not execute these data tests or ask Databricks to validate SQL semantics.

Passing this run establishes these contracts for the observed existing relations. It does not prove every failure/replay scenario, automatic deletion propagation, production readiness, or future-data correctness.
