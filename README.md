# ClaimsInsight MVP3 — dbt Analytics Warehouse & Automated Data Quality

ClaimsInsight MVP3 adds a maintainable SQL analytics layer to an existing Databricks claims lakehouse. It organizes claim-segment facts, provider identifiers, and spending models with dbt dependencies and automated data tests, so financial reporting can be checked against its source rather than maintained as disconnected queries.

The source is **CMS DE-SynPUF Sample 1 synthetic Medicare inpatient data**, modeled on historical 2008–2010 records. The metrics below describe synthetic claim segments and simulated corrections, not actual patient transactions, Medicare expenditure, savings, or healthcare outcomes. [CMS source and documentation](https://www.cms.gov/data-research/statistics-trends-and-reports/medicare-claims-synthetic-public-use-files/cms-2008-2010-data-entrepreneurs-synthetic-public-use-file-de-synpuf/de10-sample-1).

## Why dbt alongside Databricks?

[MVP1](https://github.com/Shivani-exe/claimsinsight-databricks/tree/feature/mvp1-claims-analytics-lakehouse) established historical analytics. [MVP2](https://github.com/Shivani-exe/claimsinsight-databricks/tree/feature/mvp2-cms-autoloader-lakeflow) added incremental ingestion, corrections, quarantine, ledgers, and Lakeflow orchestration. MVP3 consumes the existing MVP2 Silver table; it does not replace ingestion.

dbt supplies modular SQL, `ref()` lineage, materialization management, tests, and generated documentation. **dbt submits transformations to Databricks; Databricks compute executes them.** It does not replace Spark or the SQL warehouse.

**Verified toolchain:** dbt Core **1.12.7**, dbt-databricks **1.13.1**, Python **3.13**, Databricks SQL Warehouse, Unity Catalog, Delta Lake, SQL, Git, and GitHub Actions.

## Actual model lineage

```mermaid
flowchart LR
    S["MVP2 silver_claims_current_mvp2"] --> T["stg_claims · view"]
    T --> F["fct_claim_segments · view"]
    F --> I["fct_claim_segments_incremental · Delta MERGE"]
    T --> D["dim_provider · view"]
    T --> M["mart_monthly_spending · table"]
    T --> P["mart_provider_spending · table"]
    D --> P
    subgraph Demo["Isolated learning exercise · tag:demo"]
        X["incremental_claims_demo · seed"] --> Y["incremental_claims_demo_result · incremental table"]
    end
```

The marts use **staging directly**, not either fact model. The provider mart also joins `dim_provider`. No relationship beyond the actual `ref()` dependencies is implied.

| Model | Materialization | Grain / purpose |
| --- | --- | --- |
| `stg_claims` | View | `(claim_id, segment)`; adds year/month from `claim_through_date` |
| `fct_claim_segments` | View | Current claim segment with decimal payment and event version |
| `fct_claim_segments_incremental` | Incremental Delta table | Same composite key; new and higher-version source records |
| `dim_provider` | View | One nonnull provider identifier; natural-key lookup |
| `mart_monthly_spending` | dbt-managed Delta table | One service year/month |
| `mart_provider_spending` | dbt-managed Delta table | One provider; counts, net payments, averages, and payment share |

The dimension has no surrogate key or descriptive provider attributes. These are dbt views and dbt-managed tables, **not Databricks materialized views**.

Source: `workspace.claimsinsight_cms_mvp2.silver_claims_current_mvp2`. Requested destination: `workspace.claimsinsight_mvp3`. **The existing local deployment is actually spelled `workspace.claiminsight_mvp3`** (missing the first `s` after `claim`). Live validation used that existing schema. The example profile defaults to the requested spelling; no objects were migrated or rebuilt. See [execution and schema guidance](docs/architecture.md).

## Business questions and verified metrics

- **Monthly spending:** How do segment volume, distinct claims, beneficiaries, and signed net payments vary by claim-through month?
- **Provider spending:** Which provider identifiers account for the largest net payments, how many beneficiaries do they serve, and what share of total included payments do they represent?

Fresh read-only queries independently confirmed this baseline on **November 30, 2026, America/Chicago**:

| Metric | Verified result |
| --- | ---: |
| Current claim segments | 38,803 |
| Signed net synthetic payments | $377,480,600.00 |
| Distinct providers | 2,518 |
| Distinct beneficiaries | 28,024 |
| Monthly reporting rows | 24 |
| Duplicate fact claim-segment keys | 0 |

| Claim-through service year | Segments | Net synthetic payments |
| --- | ---: | ---: |
| 2009 | 24,887 | $240,375,470.00 |
| 2010 | 13,916 | $137,105,130.00 |

Monthly totals reconcile with the staging/fact baseline. Distinct beneficiary counts overlap across months and providers and must not be summed into an overall population. [Queries and measured results](evidence/live_metrics.json) accompany the [verification report](docs/verification.md).

## Incremental processing and quality

The main incremental model reads the fact view and joins its existing target on `(claim_id, segment)`. On incremental runs, it selects new keys or records with a **higher `event_version`**, then uses Delta MERGE. An equal/older version is skipped, so a correction must advance the version. It scans the source/current target rather than using an optimized arrival watermark. Source deletions are not automatically propagated.

All **8 existing dbt tests passed** against the deployed warehouse: five key/version not-null tests and three singular tests for fact-key uniqueness, monthly total reconciliation, and incremental key/payment/version reconciliation. Test SQL and names were preserved. [Coverage and limitations](docs/data_quality.md) explain what those tests do not prove.

The isolated demo's current final state was also independently checked: TEST001 = $4,500/version 2, TEST002 = $3,000, TEST003 = $2,000; **3 rows, $9,500, 0 duplicate keys**. The committed seed contains this final input. The earlier TEST001 $5,000/version-1 → version-2 execution sequence was user-reported and was not rerun here.

## Setup and commands

The project is at the repository root. Install pinned versions in a virtual environment:

```bash
python -m venv .venv
# Activate .venv for your shell, then:
python -m pip install -r requirements.txt
```

Copy `profiles.example.yml` to a private directory as `profiles.yml`. Set `DATABRICKS_HOST` to the workspace hostname, `DATABRICKS_HTTP_PATH` to the SQL warehouse path, and `DBT_ENV_SECRET_DATABRICKS_TOKEN` through your private local environment. Set `DBT_DATABRICKS_SCHEMA=claiminsight_mvp3` to test the existing deployment, or leave the requested `claimsinsight_mvp3` default for a new deployment. Never commit the real profile or token.

```bash
dbt debug --profiles-dir /path/to/private-profile
dbt build --profiles-dir /path/to/private-profile --exclude tag:demo
dbt test --profiles-dir /path/to/private-profile
dbt docs generate --profiles-dir /path/to/private-profile
dbt docs serve --profiles-dir /path/to/private-profile
```

`build` performs warehouse writes; it was **not run during finalization**. Run it only when intentionally deploying/rebuilding your models. No dbt packages are declared; use `dbt deps` first if packages are added later.

The demo is separate from routine analytics selection:

```bash
dbt seed --profiles-dir /path/to/private-profile --select incremental_claims_demo
dbt run --profiles-dir /path/to/private-profile --select incremental_claims_demo_result
```

Loading the committed final seed into a new environment establishes the final state; it does not demonstrate a two-step correction history by itself.

## Offline CI and repository structure

[GitHub Actions](.github/workflows/dbt-ci.yml) installs the pinned toolchain, installs packages if declared, and runs `dbt parse --no-partial-parse` with the non-secret [offline profile](ci/profiles.yml). It triggers on pushes to this branch and relevant pull requests targeting `main`. It never uses the personal PAT. **Parse validates Jinja/YAML/configuration and dependencies; it does not execute data tests or financial reconciliation.**

```bash
dbt parse --no-partial-parse --profiles-dir ci --target offline
python scripts/check_repository.py
```

```text
models/       Actual SQL, source declarations, schema tests, and tagged demo model
tests/        Three original singular tests
seeds/        Explicit three-row synthetic demo fixture
docs/         Architecture, quality, and verification
evidence/     Sanitized test/metric summaries and original-source hashes
ci/           Non-secret offline profile
.github/      Offline dbt parse workflow
```

Unused starter models were omitted, and no deliberately incorrect bug-demo model is published. The original local project was left unchanged. No production deployment system, large-scale optimization, or automatic source-deletion handling is claimed. Future work can strengthen source contracts, full-payload reconciliation, and measured incremental performance before introducing more infrastructure.
