# projects/ — domains deployed by this bundle

The reusable framework lives in its **own repo**
([dediggibyte/datalab-framework](https://github.com/dediggibyte/datalab-framework)),
consumed here as a dependency. Everything under `projects/` is domain code that
adopts the framework for bronze → silver → gold ETL; the bundle deploys it.

```
projects/
  hhf/        chat JSON + customer CSV (incremental, Auto Loader) and product CSV
              (full load) from the hhf landing Volume → silver with dqx quarantine
              (AUTO CDC SCD1 for chat/customers, MV for products) → three gold MVs.
              See hhf/README.md.
  sftp_demo/  customer CSV + order JSON read directly from SFTP (Unity Catalog
              connection, Auto Loader) → silver with dqx quarantine (SCD2 for
              customers, AUTO CDC SCD1 for orders, one-time order backfill)
              → two gold summaries and a reconciliation table.
              See sftp_demo/README.md.
```

Full documentation for both projects: [DOCUMENTATION.md](DOCUMENTATION.md).

## Layout of a domain folder

Each `projects/<catalog>/` folder is named after the **base Unity Catalog
catalog** the domain stores its data in — the folder↔UC naming contract is
[docs/NAMING.md](../docs/NAMING.md).

| In `projects/<catalog>/` | What it is |
|---|---|
| `config/<catalog>/` | `domain.yml` + ONE `<schema>/<table>.yml` artifact per target table |
| `src/<catalog>_etl/` | 3-line pipeline entrypoint + `@transform` functions |
| `resources/*.yml` | bundle resources — pipeline (and refresh job for `hhf`) |
| `sample_data/` | `hhf`: local copies of the landing files + the incremental batch |
| `sql/validation.sql` | `hhf`: read-only PASS/FAIL checks run after a refresh |
| `tests/` | `hhf`: unit + contract tests |

`sftp_demo` checks its results with the `gold.gold_recon_summary` table.

The places this repo wires a domain up outside its folder:

1. `pyproject.toml` → the domain is a `[tool.uv.workspace]` member, so it
   builds its own `<catalog>_etl` wheel for the pipeline/job environments.
2. `databricks.yml` → the `include:` glob picks up `projects/*/resources/*.yml`;
   the `artifacts:` block builds the domain wheel.
3. `variables/medallion.yml` + `targets/*.yml` → the domain's catalog and paths.
4. `scripts/domains.py` → the domain registry used by bootstrap and wheel publishing.

Authoring reference: the framework repo's [FRAMEWORK.md](https://github.com/dediggibyte/datalab-framework/blob/v1.0.0/docs/FRAMEWORK.md).