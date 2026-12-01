# Architecture and execution

## Source, grain, and actual dependencies

The only CMS source is `workspace.claimsinsight_cms_mvp2.silver_claims_current_mvp2`, declared as `cms_mvp2` in `models/sources.yml`. It supplies current **claim segments**, not independently adjudicated claim-level expenditure. Event versions originate in the MVP2 experiment.

`stg_claims` preserves the source fields and derives `service_year = year(claim_through_date)` and a month-truncated timestamp. This is the end of the service period, not payment date. The staging and fact grain is `(claim_id, segment)`.

Actual `ref()` lineage:

- `stg_claims → fct_claim_segments → fct_claim_segments_incremental`.
- `stg_claims → mart_monthly_spending`.
- `stg_claims → dim_provider → mart_provider_spending`, with a second direct `stg_claims → mart_provider_spending` dependency.
- The independent demo seed feeds only `incremental_claims_demo_result`.

`dim_provider` is a distinct, nonnull natural-key view. The provider mart uses an inner join against staging. There is no fact-to-dimension join in either fact model, and the marts do not depend on the incremental fact.

## Materializations

Staging, the nonincremental fact, and provider dimension are ordinary views. Both marts are dbt-managed tables, confirmed as managed Delta tables in the existing warehouse. The main incremental fact explicitly configures `file_format='delta'`, `incremental_strategy='merge'`, and composite `unique_key=['claim_id', 'segment']`. The demo is a separate incremental model, confirmed as Delta in the current deployment.

None of these objects is configured as a Databricks materialized view. dbt renders/manages the SQL and executes it through Databricks SQL compute; it is not a separate transformation execution engine.

## Incremental behavior

The first main incremental build selects the entire fact view. Later runs read that view, left-join the existing target, and select only missing keys or higher versions. Selected records are MERGEd by composite key. Equal/older versions do not rewrite the target. This implements version-based corrections, not arbitrary same-version payload updates or automatic source deletes. The `unique_key` is a MERGE key, not an enforced database uniqueness constraint.

The source and target are still scanned/joined, so this is not a fully optimized very-large-data incremental strategy. Upstream uniqueness is assumed; conflicting multiple source records for a key require separate handling. A deliberate `--full-refresh` can rebuild current state, but normal incremental runs do not remove vanished source rows.

## Schema spelling and reproduction

The supplied intended destination is `workspace.claimsinsight_mvp3`. Inspection found only `workspace.claiminsight_mvp3` in the live workspace; the original local manifest uses that spelling too. No schema was renamed and no model was migrated during this task.

The published example profile defaults to the intended schema. To use the existing objects, set `DBT_DATABRICKS_SCHEMA=claiminsight_mvp3`. To build into the intended new schema, use its default, with appropriate catalog/schema privileges, then run the build intentionally. Current live validation evidence does **not** establish that the new spelling has been deployed.

Keep the private profile outside the repository. The example uses environment variables and no embedded credential. The `ci/profiles.yml` exception to `.gitignore` is intentional: it contains dummy values for parsing, not a live connection. Use Python 3.13 with the pinned requirements to match the observed toolchain.

## Isolated demo

The demo model is under `models/demo/`, with its actual name and SQL unchanged. Both it and its seed have `demo` tags. `dbt build --exclude tag:demo` keeps routine analytics runs separate. No schema relocation or lineage change was introduced by the move.

The committed seed contains final-state values only. A fresh seed/build creates that state; proving a correction requires first running a version-1 fixture, changing the seed, and executing the incremental step. This sequence was not repeated during publication.
