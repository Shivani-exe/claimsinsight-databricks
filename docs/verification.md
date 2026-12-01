# Verification and publication boundaries

## Source inspection and cleanup

The actual local `claimsinsight_mvp3` project was read before changes. Its seven SQL models, two existing model-test YAML files, source declaration, three singular tests, and demo seed were inspected. Their SQL/test logic and names remain unchanged. [The source manifest](../evidence/source_manifest.json) records hashes of all 14 preserved files; the demo SQL only moved to `models/demo/`.

Unused `models/example/` starter models and their tests were omitted. No deliberately incorrect bug-demo model is published. The project config removes the unused starter configuration and adds tags isolating the actual demo/seed. A documentation-only YAML file describes the staging, dimension, marts, and demo. The original Windows project was not modified.

## Offline parse

`dbt parse --no-partial-parse --profiles-dir ci --target offline` completed successfully with dbt Core **1.12.7**, dbt-databricks **1.13.1**, and Python **3.13.6**. The profile has dummy values and an `.invalid` hostname; the command does not load the personal profile or connect to the warehouse.

The parsed project contains 7 models, 8 existing data tests, 1 seed, and 1 source. [The parse summary](../evidence/offline_parse.json) records actual materializations and dependencies. Repository checks validate YAML/JSON, relative Markdown links, preserved-source hashes, the parsed graph and test inventory, and credential patterns. Parse is not warehouse SQL execution or a data-quality test run.

## Fresh live data tests

All **8 existing tests passed with 0 failures** using `dbt test --no-partial-parse` from the prepared project against the existing **`workspace.claiminsight_mvp3`** deployment. The result artifact is timestamped `2026-12-01T03:16:05Z`, equivalent to **November 30, 2026, 9:16 PM America/Chicago**. [Sanitized live test evidence](../evidence/live_dbt_tests.json) lists each exact dbt test ID and failure count.

The initial local `target/run_results.json` was from **`dbt docs generate`**, whose node statuses were `success`, not data-test `pass` results. Those statuses were not treated as evidence that tests ran. Raw local logs, profiles, and generated target artifacts are excluded from publication.

The fresh command ran tests only. No `dbt seed`, `dbt run`, `dbt build`, `--full-refresh`, schema migration, or incremental MERGE was performed during finalization.

## Independent metric checks

Nine read-only SQL query groups independently checked the existing source, fact, marts, dimension, incremental fact, and final demo state. [Query text and actual values](../evidence/live_metrics.json) are retained.

| Check | Actual verified result |
| --- | --- |
| Source and fact baseline | 38,803 segments; $377,480,600.00 signed net; 2,518 providers; 28,024 beneficiaries |
| Fact keys/dates | 0 duplicate composite keys; 0 missing claim-through dates |
| Monthly mart | 24 rows; 38,803 segments; $377,480,600.00 |
| 2009 claim-through reporting | 24,887 segments; $240,375,470.00 |
| 2010 claim-through reporting | 13,916 segments; $137,105,130.00 |
| Provider dimension/mart | 2,518 unique dimension IDs and mart rows; mart totals match overall segments/payment |
| Incremental fact | 38,803 rows; $377,480,600.00; 0 duplicate keys; 10 version-2 rows |
| Demo final state | TEST001 $4,500/version 2; TEST002 $3,000/version 1; TEST003 $2,000/version 1 |
| Demo total/keys | 3 rows; $9,500.00; 0 duplicate keys |

Values agree with the supplied reporting baseline. Expectations were not substituted for results. The original TEST001 $5,000/version-1 state and its correction sequence were user-reported; the final state was independently queried, but the transition was not replayed or proven from a historical execution artifact.

## Important schema difference

Only `workspace.claiminsight_mvp3` exists in the inspected workspace; both live metadata and the original dbt manifest use that spelling. The requested `workspace.claimsinsight_mvp3` is the default in the new example and offline profiles, not an independently verified live deployment. Use the schema environment override described in [architecture](architecture.md) to address the existing objects. No live destination was changed.

## CI and limits

The [workflow](../.github/workflows/dbt-ci.yml) runs the pinned installation, optional `dbt deps`, offline parse, and repository checks on branch pushes and relevant PRs to `main`. It contains no Databricks secret or live `dbt build` step. Hosted results must be checked against the published commit's Actions run; local parse success alone is not a hosted-CI pass.

No full rebuild of the models, fresh deployment into the intended schema, new correction/replay execution, source-deletion propagation, concurrency test, or performance benchmark was performed. The upstream source was not changed. Standard parse catches project/Jinja/YAML errors but does not validate every Databricks SQL semantic issue.

The incremental approach is correction-aware but still joins source and target and relies on unique source keys and increasing versions. Reconciliation compares payment/version rather than all attributes; source deletes remain in an existing target until handled intentionally. A full production deployment system or authenticated integration CI has not been established.
