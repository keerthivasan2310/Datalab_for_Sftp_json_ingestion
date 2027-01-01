# hhf — chat, customers and products medallion (`hhf_etl`)

A complete datalab adoption for files that an SFTP transfer has already landed in
the Unity Catalog Volume `hhf.bronze.raw_files`. Every table is ONE YAML
artifact under `config/hhf/`; the pipeline entrypoint is the standard 3-line
`generate(spark, datalab.config_dir)`. No source connectivity (SFTP/S3) is
implemented — the pipeline reads the Volume folders directly.

| Dataset | Volume folder (`/Volumes/hhf/bronze/raw_files/sftp_demo_user/landing/…`) | Load | Bronze mechanism |
|---|---|---|---|
| Chat (JSON array per file) | `chat/` | incremental | Auto Loader (`cloud_files`) → streaming table |
| Customers (CSV) | `customers/` | incremental | Auto Loader (`cloud_files`) → streaming table |
| Products (CSV) | `products/` | full | batch read (`files`) → materialized view (no Auto Loader) |

## Architecture

```
Volume chat/*.json ──Auto Loader──▶ bronze.bronze_chat_messages (ST) ──▶ silver.silver_chat_messages (ST, AUTO CDC SCD1 by message_id) ──▶ gold.gold_chat_analytics (MV)
                                                                     └─▶ silver.quarantine_chat_messages
Volume customers/*.csv ─Auto Loader─▶ bronze.bronze_customers (ST) ──▶ silver.silver_customers (ST, AUTO CDC SCD1 by customer_id) ──▶ gold.gold_customer_summary (MV)
                                                                     └─▶ silver.quarantine_customers
Volume products/*.csv ──batch read──▶ bronze.bronze_products (MV) ──▶ silver.silver_products (MV, dedupe latest) ──▶ gold.gold_product_summary (MV)
                                                                     ├─▶ silver.quarantine_products
                                                                     └─▶ silver.silver_products_dq_summary
```

ST = streaming table, MV = materialized view. All are Delta tables in
`hhf.<bronze|silver|gold>` (stage/prod: `hhf_stage` / `hhf_prod`).

### Orchestration and task dependencies

One Lakeflow Spark Declarative Pipeline (`resources/hhf_etl.pipeline.yml`) holds
all nine tasks. SDP builds the dependency graph from the tables each dataset
reads, so each silver table runs after its bronze table and each gold table
after its silver table. The three chains are independent and run **in
parallel**. The job `hhf_etl_refresh` (`resources/hhf_etl.job.yml`) triggers the
pipeline daily (paused in dev). This is the framework's convention: one pipeline
per domain, never a job that writes tables.

### Checkpoints, schema locations, schema evolution

- SDP owns each streaming table's **checkpoint** and the Auto Loader **schema
  location**. They are stored per flow, so chat and customers have separate
  ones automatically. The framework does not expose (and does not need) a
  `checkpointLocation` option. A file is processed once across pipeline runs
  unless you run a full refresh.
- `cloudFiles.schemaEvolutionMode: addNewColumns`: a new source field is added
  to bronze. The update that first sees it restarts once (standard Auto Loader
  behaviour) and then continues.
- Malformed records never fail ingestion. For chat and customers, `mode:
  PERMISSIVE` plus Auto Loader's `_rescued_data` column captures the bad values.
  For products, a PERMISSIVE CSV read sends broken lines to `_corrupt_record`.
  Silver then rejects any row whose `_rescued_data` or `_corrupt_record` is
  populated.

## Transformations (what each artifact does)

Order inside every silver dataset (framework-defined): `columns:` mapping
(rename + ANSI-safe `try_cast`) → `transform:` steps → dqx rules → valid rows to
the target, error rows to the quarantine table.

**Bronze** (`config/hhf/bronze/`): no business logic. Original columns are kept
as read (customer and product values stay strings, e.g. `1001.0`), and
`hhf.add_ingestion_metadata` adds **`source_file`** (`_metadata.file_path`) and
**`ingestion_timestamp`**.

**silver_customers.** Ids are normalized (`1001.0` → `1001`). Name, email and
city are trimmed, and email is lower-cased. `created_at` and `updated_at` are
cast to TIMESTAMP. An invalid value becomes NULL, and the original text is kept
in `*_raw` for the warning rule. A never-NULL ordering column is built as
`change_sequence_ts = coalesce(updated_at, created_at, ingestion_timestamp)`.
AUTO CDC (SCD1) then upserts by `customer_id` ordered by
`[change_sequence_ts, ingestion_timestamp]`.

**silver_products.** Ids are normalized, name and category are trimmed, and
category is lower-cased. `price` is cast to `decimal(12,2)`, with the original
kept in `price_raw`; `updated_at` is cast to TIMESTAMP. `hhf.dedupe_latest`
keeps one row per `product_id` (newest `updated_at`); NULL ids are never
collapsed, so each one is quarantined. Because the table is a materialized view
over the fully reloaded bronze table, silver always matches the latest complete
extract.

**silver_chat_messages.** Ids, role and message are trimmed. `timestamp` is cast
to TIMESTAMP as `message_timestamp`, with the original kept in `timestamp_raw` as
quarantine evidence. AUTO CDC (SCD1) upserts by `message_id` ordered by
`[message_timestamp, ingestion_timestamp]`.

**Gold** (`config/hhf/gold/`, materialized views, recomputed from silver on
every update):

- `gold_customer_summary`: one `overall` row plus one row per `city`. Columns:
  customer_count, valid_email_count, distinct_email_count, first/last
  created_at, last_updated_at. The source has **no status column**, so there is
  no status grouping.
- `gold_product_summary`: one `overall` row plus one row per `category`.
  Columns: product_count, avg/min/max price. The source has **no quantity
  column**, so there is no total stock value.
- `gold_chat_analytics`: long format `(metric_name, dimension, metric_value)`
  with these metrics:
  - total_messages and distinct_conversations
  - user_messages and assistant_messages
  - avg_messages_per_conversation
  - messages_by_role/`<role>` and messages_by_date/`<date>`
  - messages_per_conversation/`<id>`
  - top_conversation/`<id>` (every conversation tied for the highest count)

The reusable steps live in `src/hhf_etl/transforms/common.py`
(`trim_strings`, `lowercase`, `normalize_numeric_id`, `coalesce_columns`,
`dedupe_latest`, `add_ingestion_metadata`). They are parameterized from YAML
`args:` and shared by all three datasets.

## Data quality (dqx) and quarantine

| Rule | Dataset · column | dqx function | Criticality |
|---|---|---|---|
| Primary key not NULL/blank | customers · customer_id, products · product_id, chat · message_id, conversation_id | `is_not_null_and_not_empty` | error |
| Required column | customers · customer_name, products · product_name | `is_not_null_and_not_empty` | error |
| Email format | customers · email (when present) | `is_valid_email` | error (quarantined) |
| Price present / numeric | products · price | `is_not_null` (non-numeric → NULL by try_cast) | error |
| Price > 0 | products · price | `is_not_less_than {limit: 0.01}` (decimal(12,2)) | error |
| Allowed role | chat · role | `is_not_null_and_is_in_list ['user','assistant']` | error |
| Timestamp valid | chat · timestamp_raw | `is_not_null` + `is_valid_timestamp` | error |
| Timestamp valid | customers · created_at_raw/updated_at_raw, products · updated_at_raw | `is_valid_timestamp` | warn (row kept, typed value NULL) |
| Malformed record | chat/customers · `_rescued_data`, products · `_corrupt_record` | `is_null` | error |
| Duplicate key | products · product_id | `is_unique` (dataset-level, batch MV) | error |
| Category present | products · category | `is_not_null_and_not_empty` | warn |

- **error** rows are kept out of silver and written to
  `silver.quarantine_<dataset>`. **warn** rows are kept in silver.
- Every quarantine row is the full rejected record (mapped columns, raw
  originals, `source_file`, `ingestion_timestamp`) plus **`rejection_reason`**.
  That column is an array with one struct per failed rule (`name`, `message`,
  `columns`, `function`, …), so several failures on one row are all recorded.
  The name comes from `domain.yml` → `dq.result_columns.errors`.
- `silver_products_dq_summary` stores dqx's row-level totals for the batch
  dataset.
- Duplicates in the **streaming** datasets are resolved by AUTO CDC, not by a
  per-micro-batch `is_unique` check, which would quarantine legitimate
  re-deliveries.

## Incremental and full-load behaviour

| Situation | What happens |
|---|---|
| New chat/customer file | Only that file is read (Auto Loader checkpoint); its rows are upserted into silver |
| Same file name again | Not re-read (unless `cloudFiles.allowOverwrites`) |
| Record re-delivered unchanged / duplicate | AUTO CDC updates the same key → still one silver row |
| Changed customer (newer `updated_at`) | Silver row updated in place (SCD1) |
| Late-arriving file with an OLDER version | Lower `change_sequence_ts` → AUTO CDC keeps the newer row |
| Incremental input never deletes | No `apply_as_deletes` is configured, so silver rows are only inserted/updated |
| Products | Every update re-reads all product files, and bronze is swapped atomically (a failed update keeps the previous version). Silver re-derives from it, so changes, additions and removals in the latest extract all propagate |
| Gold | MVs recompute from current silver on every update |

**Products full load** reads *every* CSV in `products/`. Keep exactly one
current full extract in that folder (replace the file, don't append new ones),
or `hhf.dedupe_latest` resolves overlapping ids by newest `updated_at`.

## Run it

Prerequisites (one time; this is `make bootstrap-uc`'s job for the hhf catalog):

```sql
CREATE SCHEMA IF NOT EXISTS hhf.silver;
CREATE SCHEMA IF NOT EXISTS hhf.gold;
CREATE SCHEMA IF NOT EXISTS hhf.artifacts;
CREATE VOLUME IF NOT EXISTS hhf.artifacts.wheels;
```

Then upload the framework wheel (the same file the other domains use):
`databricks fs cp dist-framework/datalab-1.0.0-py3-none-any.whl dbfs:/Volumes/hhf/artifacts/wheels/`.

```bash
uv run python -m datalab.framework projects/hhf/config   # validate configs (pydantic + dqx)
uv run pytest projects/hhf/tests                         # local Spark (Windows: TZ=UTC)
databricks bundle validate -t dev
databricks bundle deploy   -t dev
databricks bundle run hhf_etl -t dev                     # initial full + incremental load
```

**Incremental demo**: copy the files in `sample_data/incremental/` into the
Volume, then run the pipeline again:

- `chat/chat_incremental_001.json` and `customers/customers_incremental_001.csv`
  go in as **new** files.
- `products/products_full_002.csv` **replaces** `products_initial.csv`.

```bash
databricks fs cp projects/hhf/sample_data/incremental/chat/chat_incremental_001.json dbfs:/Volumes/hhf/bronze/raw_files/sftp_demo_user/landing/chat/
databricks fs cp projects/hhf/sample_data/incremental/customers/customers_incremental_001.csv dbfs:/Volumes/hhf/bronze/raw_files/sftp_demo_user/landing/customers/
databricks bundle run hhf_etl -t dev
```

Validate with `sql/validation.sql`. It is read-only and returns PASS/FAIL per
check:

- primary-key NULL and duplicate checks
- allowed values, required columns and data types
- Bronze → Silver reconciliation
- quarantine counts per rule
- Silver → Gold aggregation checks

Reprocess everything: `databricks bundle run hhf_etl -t dev --full-refresh-all`
(this clears the Auto Loader checkpoints, so every file is re-read).

## Synthetic sample data (`hhf_synthetic_data`)

The on-demand job `hhf_synthetic_data`
(`resources/hhf_synthetic_data.job.yml`, python-file lane) writes a reproducible
sample batch into the Unity Catalog Volume `hhf.bronze.synthetic`
(`var.hhf_synthetic_root`, `/Volumes/<catalog>/<bronze_schema>/synthetic`):

```
<volume>/chat/chat_synthetic_<stamp>.json          JSON array, like the SFTP feed
<volume>/customers/customers_synthetic_<stamp>.csv  customer_id,customer_name,...
<volume>/products/products_synthetic_<stamp>.csv    product_id,product_name,...
```

It mirrors the landing layout exactly, so pointing the three landing variables
at this volume feeds the same pipeline. The generator lives in
`src/hhf_etl/synthetic.py` (pure, deterministic from `--seed`; ids start at
`1001 + seed * 1000`) and the job entry point in
`src/jobs/hhf/generate_synthetic_data.py` resolves the flags declared on the
job (`output_path`, `customers`, `products`, `conversations`,
`messages_per_conversation`, `seed`, `invalid_ratio`).

`invalid_ratio` (default 0.05) deliberately corrupts a subset of rows — blank
required fields, malformed email, negative price, a `system` chat role, a bad
timestamp — so a run exercises the dqx quarantine path as well as the valid one.

```bash
# one-time per target: the Volume is out-of-band UC setup, like every other Volume
databricks volumes create hhf bronze synthetic MANAGED

databricks bundle deploy -t dev
databricks bundle run hhf_synthetic_data -t dev                       # one batch
databricks bundle run hhf_synthetic_data -t dev --params customers=10,seed=2
```

The task fails fast, naming the volume, when it has not been created.

## Tests (`tests/`, local Spark, no workspace)

| File | Covers |
|---|---|
| `test_hhf_transforms.py` | every reusable/gold transform + registration |
| `test_hhf_medallion_contract.py` | the REAL landing files through bronze → silver → gold via `run_dataset` (valid rows, quarantine reasons, types, lineage, gold values) |
| `test_hhf_data_quality.py` | each dqx rule with crafted rows (keys, required, email, price 0/negative/NULL/non-numeric, roles, timestamps, malformed records, duplicates) |
| `test_hhf_incremental_and_reconciliation.py` | Bronze→Silver and Silver→Gold reconciliation; incremental customer/chat batches; products full reload |
| `test_hhf_pipeline_graph.py` | generated SDP graph: kinds per table (ST vs MV), CDC flows, quarantines |
| `test_hhf_synthetic.py` | the synthetic generator: landing shapes, seed reproducibility, injected quarantine rows, job entry-point flags |

## Validation results

Verified locally on 2026-12-17:

- **Configs:** `python -m datalab.framework projects/hhf/config` → `ok — 3 layer(s), 9 table(s)`.
- **Tests:** `pytest projects/hhf/tests` → **34 passed**.
- **Lint and bundle:** `ruff check` passes, and `databricks bundle validate -t dev` → `Validation OK!`.

Expected counts for the initial files, asserted by the tests on the real
data:

| Dataset | Bronze | Silver valid | Quarantined (reasons) |
|---|---|---|---|
| customers | 12 | 10 (1001–1010) | 2: `1011` (blank name **and** invalid email); NULL id |
| products | 12 | 10 (2001–2010) | 2: `2011` price −25; NULL id |
| chat | 10 | 8 (C1001–C1003) | 2: `M4001` role `system`; `M4002` NULL conversation_id **and** `not-a-timestamp` |

Gold on that data: 10 customers (Chennai 2); 10 products (accessories: 4, avg
2449.00, min 799, max 4599); 8 messages, 3 conversations, 4 user + 4 assistant
messages, avg 2.67 per conversation, top conversation C1001 (4).

**Not verifiable locally:** the AUTO CDC merge, Auto Loader checkpointing and
MV atomic replacement are Databricks-runtime features. They are checked by
running the pipeline in dev and then running `sql/validation.sql`.

### Databricks dev run (2026-12-17, initial files)

`databricks bundle run hhf_etl -t dev` completed (update `1113745a`): all
Bronze, Silver, quarantine and Gold flows reached COMPLETED. Every check in
`sql/validation.sql` returned **PASS**, and the numbers match the local
expectations above:

| Check | Result |
|---|---|
| PK NULLs / duplicate keys (3 silver tables) | 0 / 0 — PASS |
| Allowed role, timestamp, price > 0, email normalised, name required | 0 violations — PASS |
| Bronze → Silver + quarantine (customers / chat / products) | 12 = 10 + 2 / 10 = 8 + 2 / 12 = 10 + 2 — PASS |
| Quarantine rows without reason or lineage | 0 — PASS |
| Silver → Gold (customer, product, chat totals) | 10 / 10 / 8 messages, 3 conversations — PASS |

Quarantine failures per rule (one row can carry several reasons):
customers — `customer_id_is_not_null_and_not_empty`,
`customer_name_is_not_null_and_not_empty`, `email_is_valid_email` (1 each);
products — `product_id_is_not_null_and_not_empty`, `price_is_not_less_than`
(1 each); chat — `conversation_id_is_not_null_and_not_empty`,
`role_is_not_null_and_is_in_list`, `timestamp_raw_is_valid_timestamp` (1 each).
`silver_products_dq_summary`: input 12, valid 10, error 2, warning 0.

**Deploy note:** the groups in `rbac.yml` (`demo_analyst`, `Data Science group`)
do not exist in this dev workspace. Earlier dev deploys passed
`--var reader_group=admins --var engineer_group=admins` on the command line;
`targets/dev.yml` now carries that override permanently
(`reader_group`/`engineer_group: users`) so a plain `make deploy` works here.
stage/prod keep their persona groups from `rbac.yml`.

The incremental batch (`sample_data/incremental/`) has not been run on
Databricks yet, so the AUTO CDC upsert and late-arrival handling are only
covered by the local tests so far.
