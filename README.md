# ecommerce-analytics-pipeline

An end-to-end analytics pipeline: a simulated e-commerce source that changes every day, a Python loader into BigQuery, a tested Kimball star schema built with dbt, and a Data Studio (formerly Looker Studio) dashboard.

[![Deploy](https://github.com/Aung-Seth-Pai/ecommerce-analytics-pipeline/actions/workflows/deploy.yml/badge.svg?branch=main)](https://github.com/Aung-Seth-Pai/ecommerce-analytics-pipeline/actions/workflows/deploy.yml)
![Python](https://img.shields.io/badge/Python-3.13-3776AB?logo=python&logoColor=white)
![DuckDB](https://img.shields.io/badge/DuckDB-snapshot-FFF000?logo=duckdb&logoColor=black)
![BigQuery](https://img.shields.io/badge/BigQuery-warehouse-669DF6?logo=googlebigquery&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-v2-FF694B?logo=dbt&logoColor=white)
![License: MIT](https://img.shields.io/badge/License-MIT-green)

**Dashboard:** [TheLook Ecommerce Clothing Store](https://datastudio.google.com/reporting/d6868a15-0562-41e3-a816-f83315099fa3) (Data Studio)

[![Performance Overview page of the dashboard](docs/assets/dashboard_overview.png)](https://datastudio.google.com/reporting/d6868a15-0562-41e3-a816-f83315099fa3)

## Overview

This repository is a complete, working analytics pipeline on Google Cloud's free tier, from source data to dashboard. It replays Google's public `thelook_ecommerce` dataset as daily batches, loads them into BigQuery, models them into a tested star schema with dbt, and serves them to Data Studio. Changes reach production only through pull requests that build and test every changed model and everything that depends on it, and the dashboard reads a production dataset that changes only when a deploy runs.

## What this answers

The marts and the [dashboard](https://datastudio.google.com/reporting/d6868a15-0562-41e3-a816-f83315099fa3) answer these questions, in the order the dashboard reads:

| Question | Built from | Dashboard page |
|---|---|---|
| Of everything ordered (GMV), how much did customers keep (net sales), and at what gross margin? | `fct_orders`, `fct_order_items` | Performance Overview |
| How much money came in and went back out each month? Gross sales, refunds and net sales, counted on the date money moved, so a closed month never changes | `fct_sales_movements` | Finance |
| Which departments and categories drive net sales and gross margin? | `fct_order_items`, `dim_products` | Performance Overview |
| How fast do orders ship and arrive, and how often are they returned? Measured only on orders old enough for the outcome to be known | `fct_orders` | Operations & Fulfilment |
| Which traffic sources bring sessions that reach the cart and a purchase? | `fct_sessions` | Acquisition & Funnel |
| How much revenue comes from first orders versus repeat customers? | `fct_orders` | Performance Overview |

Metric definitions (GMV, net sales, gross profit, the two date bases for revenue, and the maturity windows) are in the [dbt README](dbt/ecommerce_analytics/README.md#key-design-choices).

## Architecture

<table align="center">
  <tr>
    <td align="center" valign="top" width="120">
      <img src="docs/assets/icons/duckdb.svg" alt="DuckDB" height="44"><br>
      <b>Snapshot</b><br>
      <sub>frozen copy of the source</sub>
    </td>
    <td align="center">➜</td>
    <td align="center" valign="top" width="120">
      <img src="docs/assets/icons/python.svg" alt="Python" height="44"><br>
      <b>Simulator and runner</b><br>
      <sub>daily change batches</sub>
    </td>
    <td align="center">➜</td>
    <td align="center" valign="top" width="120">
      <img src="docs/assets/icons/apache-parquet.svg" alt="Apache Parquet" height="44"><br>
      <b>Landing zone</b><br>
      <sub>one folder per batch</sub>
    </td>
    <td align="center">➜</td>
    <td align="center" valign="top" width="120">
      <img src="docs/assets/icons/python.svg" alt="Python" height="44"><br>
      <b>Loader</b><br>
      <sub>append-only, at least once</sub>
    </td>
    <td align="center">➜</td>
    <td align="center" valign="top" width="120">
      <img src="docs/assets/icons/bigquery.svg" alt="BigQuery" height="44"><br>
      <b>Raw</b><br>
      <sub><code>ecommerce_raw</code></sub>
    </td>
    <td align="center">➜</td>
    <td align="center" valign="top" width="120">
      <img src="docs/assets/icons/dbt.svg" alt="dbt" height="44"><br>
      <b>dbt</b><br>
      <sub>staging, intermediate, marts</sub>
    </td>
    <td align="center">➜</td>
    <td align="center" valign="top" width="120">
      <img src="docs/assets/icons/data-studio.svg" alt="Data Studio" height="44"><br>
      <b>Dashboard</b><br>
      <sub>Data Studio</sub>
    </td>
  </tr>
</table>

## Getting started

**Prerequisites**
- [uv](https://docs.astral.sh/uv/) and Python 3.13.
- A Google Cloud project with BigQuery. The free sandbox works. Create an empty dataset for raw, for example `ecommerce_raw`, and one for dbt, for example `ecommerce_dev`.
- The `gcloud` CLI, logged in with Application Default Credentials as yourself. No key files: dbt and the loader each impersonate their own service account, set in `~/.dbt/profiles.yml` (`impersonate_service_account`) and in `.env` (`LOADER_SERVICE_ACCOUNT`).

  ```bash
  gcloud auth application-default login
  ```

**Set up**

```bash
uv sync --all-groups
cp .env.example .env       # then set GCP_PROJECT, RAW_DATASET and LOADER_SERVICE_ACCOUNT
uv run python -m ecom_pipeline.config      # check the values the commands will use
```

**Run the pipeline**

```bash
# 1. Copy the public dataset into a local snapshot (once)
uv run python -m ecom_pipeline.generator.snapshot

# 2. Write batch 0: the initial full load, all history before --start delivered as one
#    batch instead of being replayed day by day. With --end equal to --start, the runner
#    writes batch 0 only. Each table is built whole in memory, so the
#    later the --start, the more memory batch 0 needs.
uv run python -m ecom_pipeline.generator.runner --start 2019-02-19 --end 2019-02-19

# 3. Write the daily batches: one per day from --start up to --end (exclusive).
#    Batches already written, including batch 0, are skipped.
uv run python -m ecom_pipeline.generator.runner --start 2019-02-19 --end 2020-01-01

# 4. Load every landed batch that is not loaded yet
uv run python -m ecom_pipeline.loader

# 5. Build and test the warehouse (profile setup: see the dbt README).
#    Outside production, dbt builds every model as a view.
cd dbt/ecommerce_analytics
uv run dbt deps
uv run dbt build
```

Practical limits:
- **Memory:** every batch currently reads each source table in full, so one runner process needs about 4 GB with this dataset, whatever the batch size; batch 0 needs more with a later `--start`. `--workers` multiplies this, so raise it only with memory to spare.
- **Fixed replay start:** keep the same `--start` on every run, because it fixes each batch's window. Extend `--end` to add days.
- **Load quota:** BigQuery allows 1,500 load jobs per table per day, so load at most about 1,400 batches in any 24 hours.

## How it works

Each part has its own README with the details: the [Python package](src/ecom_pipeline/README.md) (snapshot, simulator, runner, landing contract, loader) and the [dbt project](dbt/ecommerce_analytics/README.md) (layers, models, tests).

**Snapshot.** Google regenerates thelook every day, so reading it live would change the data under the tests and the dashboard. `ecom_pipeline.generator.snapshot` copies every table once into a local DuckDB file, with a manifest that records row counts and when the copy was taken.

**Simulator and runner.** The simulator rebuilds what the shop's systems would have sent on a given day: for each day it hides everything that had not happened yet and returns each order's state at the end of that day, with change metadata (`_op`, `_source_updated_at`, `_seq`). It only produces data and writes nothing. The runner asks it for a first batch holding everything before the replay start, then one batch per day, and writes each batch to the landing zone.

**Landing zone.** Each batch is a folder of Parquet files, one per table, written to a temporary folder with its manifest last and then renamed, so a half-written batch is never visible. The format is defined once in `ecom_pipeline.landing_contract`, which the runner and the loader both import. The landed files are the system of record: if BigQuery tables are lost or expire, raw is reloaded from them.

**Loader.** `ecom_pipeline.loader` appends each finished batch to the raw table of the same name, adds `_batch_id`, `_batch_date` and `_loaded_at`, and records the batch in `_loaded_batches` once all its tables are in. That record is the loader's only state. If a run stops partway, the next run loads the whole batch again, and staging keeps one copy. See the [package README](src/ecom_pipeline/README.md) for the replay rules, the landing contract and the loader in detail.

**dbt.** dbt turns raw into staging, intermediate and mart models. See the [dbt project README](dbt/ecommerce_analytics/README.md) for the layers, models, bus matrix, design choices and tests.

## CI/CD and environments

dbt builds the same models into three datasets, all from the same raw data:

| Dataset | Built by | Built as | When |
|---|---|---|---|
| `ecommerce_dev` | You, locally | views | Whenever you run `dbt build` |
| `ecommerce_ci` | The **CI** workflow | views | On every pull request to `main` |
| `ecommerce_prod` | The **Deploy** workflow | marts as tables, the rest as views | On merges that change `dbt/`, and on demand. The dashboard reads this dataset. |

**Only production writes tables.** The BigQuery sandbox never gives back the storage a table used, even after the table is replaced or deleted, so every table build spends part of a fixed 10 GB. Development and CI run the same SQL and the same tests as views, which store nothing.

**Slim CI and slim deploys.** Every successful deploy publishes production's dbt manifest as a workflow artifact (`dbt-prod-manifest`). dbt compares new code against it and builds only the models that changed and everything downstream of them (`state:modified+`).

- **CI** ([`ci.yml`](.github/workflows/ci.yml)) runs the Python tests, then builds and tests the changed models and their children in `ecommerce_ci`, reading every unchanged parent from production (`--defer`). If no manifest is found, it builds everything. Both checks must pass before a pull request can merge.
- **Deploy** ([`deploy.yml`](.github/workflows/deploy.yml)) builds the changed models and their children in `ecommerce_prod` on each merge; tables that did not change stay as they are. If no earlier manifest is found, it builds everything. Merges that change nothing under `dbt/` do not run it. Deploys wait for each other and are never cancelled, so production is never left half rebuilt, and a failed deploy never replaces the last good manifest.
- **The project ID stays private.** The repository is public, so the manifest is published with the Google Cloud project ID replaced by a placeholder, and each workflow puts the real ID back before using it.

**Manual deploys** (Actions → Deploy → Run workflow):

| Mode | What it does | When to use it |
|---|---|---|
| `build` | Builds and tests every model | After loading new raw data; after a change dbt cannot detect as modified, such as a variable in `dbt_project.yml`; and at least every 50 days, before sandbox tables expire |
| `manifest-only` | Publishes a manifest with `dbt parse`, without building | When the artifact is missing or expired (it is kept for 90 days) and production already matches `main` |

**Security and consistency**
- **No stored keys.** GitHub Actions signs in to Google Cloud with workload identity federation. CI and production use separate service accounts: the CI account can write only to `ecommerce_ci` and read production for deferral, and the production account can be used only from `main`.
- **Protected `main`.** Changes reach `main` only through pull requests with passing checks, and its history stays linear.
- **One dbt version everywhere.** dbt is pinned in `uv.lock`, so local runs, CI and deploys use the same binary.

**Data refresh.** Google regenerates thelook every day instead of adding new days, so a newer copy holds a different set of orders and users and cannot be appended to the existing raw tables. New data therefore arrives as a full refresh: take a new snapshot, clear the old landed batches and raw tables, replay and load from the start, then run Deploy in `build` mode.

## Key features

- **Simulated change data.** The source is copied once into a frozen snapshot, then replayed as daily batches of inserts and updates, so the pipeline handles new and changing data every day, as in production.
- **Idempotent, at-least-once loading.** The loader only appends and may load a batch twice; staging removes the copies. This works on BigQuery's free sandbox, which allows no updates or deletes.
- **Current state from a change log.** Raw keeps every version of every row; dbt picks the latest version per key with a deterministic tiebreak and keeps deletes as tombstones.
- **A tested dimensional model.** Four dimensions and six facts, with tests at every layer and reconciliations between facts.
- **Every change tested before it ships.** Pull requests build and test the changed models and everything downstream of them in a CI dataset, against the unchanged models in production, and only merged code is deployed.
- **Storage-aware builds.** Only production writes tables, and both CI and deploys rebuild only what changed, which matters on a sandbox that never refunds storage.
- **Consistent metric definitions.** Standard retail terms (GMV, net sales, gross profit), revenue by order date and by the date money moved, and return rates and delivery times measured only once their outcome can be known.
- **No stored credentials.** Local runs use Application Default Credentials with service account impersonation, and GitHub Actions uses workload identity federation, with separate identities for CI and production.

## Project structure

```
├── .github/workflows/          CI and Deploy workflows
├── src/ecom_pipeline/          Python package
│   ├── generator/              snapshot, simulator and runner
│   ├── landing_contract.py     the shared format of landed batches
│   ├── loader.py               loads landed batches into BigQuery raw
│   └── config.py               settings for every command, from .env
├── tests/                      pytest tests for the package
├── dbt/ecommerce_analytics/    the dbt project
│   └── ci/                     dbt profile used by GitHub Actions
├── notebook/eda/               exploratory analysis of the source
└── docs/                       documentation and assets
```

## Testing

```bash
uv run pytest               # the Python package
```

The dbt tests run as part of `dbt build`. Both run on every pull request; see [CI/CD and environments](#cicd-and-environments).

## Known limitations

- **The data is synthetic.** thelook is generated, and some of its patterns would not occur in a real shop. They are listed in the [dbt README](dbt/ecommerce_analytics/README.md#known-data-caveats).
- **Free tier.** The BigQuery sandbox allows no updates or deletes, never refunds storage, and expires tables 60 days after they are created. So only production writes tables, merges rebuild only what changed, and every model a run selects is rebuilt in full. Production tables that no merge rebuilds still expire, and raw is renewed only by a data refresh, so a refresh followed by a full deploy is due at least every 50 days. If raw does expire, it is reloaded from the landed files.
- **Full data refresh.** Google regenerates `thelook_ecommerce` every day: each new copy runs up to the current date, but its whole history is generated again, with different orders, users and events. A newer copy therefore cannot be appended to the raw tables already loaded, so bringing the data up to date means a full reload from a new snapshot; see [CI/CD and environments](#cicd-and-environments). This is a limit of the source, not of the batch replay: the runner already delivers the snapshot day by day.
- **The snapshot file is not shared.** Each user takes their own copy from the public dataset, so two copies taken on different days can differ.

## Possible extensions

Ideas for taking the project further, for anyone building on it:

- **Incremental models** with lookback windows, plus partitioning and clustering, once billing is enabled (the sandbox allows no updates or deletes).
- **Live data:** generate new days beyond the end of the snapshot, so loads and deploys can run on a schedule and freshness tests matter.
- **Orchestration and monitoring:** scheduled load-then-deploy runs with alerts on late or failed data.
- **A semantic layer** (for example MetricFlow), so metrics are defined once and reused by BI tools and AI assistants.
- **History and messier data:** Type 2 dimensions, periodic snapshots, and simulated late, duplicate and schema-drifted batches with a test for each.
- **Faster replay:** read only the rows a batch window needs, so the runner uses far less memory.

## Acknowledgements

- Source data: Google's public BigQuery dataset `bigquery-public-data.thelook_ecommerce`.
- Icons: Google Cloud product icons, Simple Icons and Streamline. Product names and logos are trademarks of their owners.

## License

[MIT](LICENSE).