# sftp_demo: SFTP to Medallion pipeline (DataLab)

Ingests customer and order files from an SFTP server into bronze, silver and gold
tables on Databricks, using the DataLab framework.

**Source server:** SFTPCloud, https://app.sftpcloud.io/ (test server, host `ap-southeast-1.sftpcloud.io`, port `22`)

## Flow

    SFTP folders -> Auto Loader -> bronze -> silver (+ quarantine) -> gold (+ recon)

## Source folders

| Folder | Format | Content |
|---|---|---|
| `/sftp-demo/customers` | CSV with header | `customer_id, customer_name, email, city, created_at, updated_at` |
| `/sftp-demo/orders` | JSON, one object per line | `order_id, customer_id, amount` |
| `/sftp-demo/orders_history` | JSON, one object per line | Old orders, loaded once (at least one file, outside `orders`) |

Use a new filename for each new delivery. A changed orders file is not read again.

## Tables (catalog `sftp_demo`)

| Table | Purpose | Feature |
|---|---|---|
| `bronze.bronze_customers` | Raw customers, append-only | Incremental |
| `bronze.bronze_orders` | Raw orders plus history | Incremental, backfill |
| `silver.silver_customers` | Validated customers with history | SCD Type 2 |
| `silver.silver_orders` | Latest version of each order | CDC (SCD Type 1) |
| `silver.quarantine_customers`, `silver.quarantine_orders` | Rejected rows with reasons | Data quality |
| `gold.gold_customer_order_summary` | Orders, total and average per customer | Aggregate |
| `gold.gold_city_sales_summary` | Sales per customer's current city | Aggregate |
| `gold.gold_recon_summary` | PASS/FAIL checks across layers | Reconciliation |

## Quality rules

- Customers: `customer_id` and `customer_name` are required, email must be valid.
- Orders: `order_id` and `customer_id` are required, `amount` must be at least 0.01.
- Rows with rescued (unexpected) data are rejected.

## Prerequisites

- Databricks workspace with Unity Catalog and serverless pipelines
- Catalog `sftp_demo` with schemas `bronze`, `silver`, `gold`
- Framework wheel `datalab-1.0.0-py3-none-any.whl` in `/Volumes/sftp_demo/artifacts/wheels/`
- Databricks CLI and `uv`
- SFTPCloud account and server

## Setup

1. In SFTPCloud, create a server, note the host, port and username, and create the three folders.
2. In Databricks, create a Unity Catalog **SFTP connection** (Catalog > Connect > Connections)
   with the same host, port and username. Enter the password or key only there.
3. In `variables/medallion.yml`, set the three paths:

       sftp://<username>@ap-southeast-1.sftpcloud.io:22/sftp-demo/customers
       sftp://<username>@ap-southeast-1.sftpcloud.io:22/sftp-demo/orders
       sftp://<username>@ap-southeast-1.sftpcloud.io:22/sftp-demo/orders_history

4. Upload the source files.

## Run

    databricks auth login --host <workspace-url> --profile DEFAULT
    databricks bundle validate -t dev --profile DEFAULT
    databricks bundle deploy -t dev --profile DEFAULT
    databricks bundle run sftp_demo_etl -t dev --profile DEFAULT

Add `--full-refresh-all` only after changing table types, CDC or SCD settings.
It rebuilds from the source files, so all of them must still be on the server.

## Verify

    SELECT * FROM sftp_demo.gold.gold_recon_summary;

Every row should be `PASS`. A `FAIL` does not stop the pipeline, so check this after each run.
These checks compare tables in Databricks, not the files on SFTP.

## Project layout

    projects/sftp_demo/
      config/sftp_demo/     domain.yml and bronze, silver, gold table YAML
      src/sftp_demo_etl/    transformations/pipeline.py and transforms/common.py
      resources/            sftp_demo_etl.pipeline.yml
      pyproject.toml

## Troubleshooting

| Error | Fix |
|---|---|
| `Refresh token is invalid` | Run `databricks auth login` again |
| `CF_SFTP_REQUIRE_FULL_PATH` | Add the username to the SFTP path |
| `unknown transform` | Raise `version` in the project's `pyproject.toml` and redeploy |

## Limitations

- Source deletes are not handled.
- Orders have no order date, so city sales use the customer's current city.
- Orders for unknown customers appear under a null city.
- `stage` and `prod` targets still need their own `sftp_demo` settings and connection.