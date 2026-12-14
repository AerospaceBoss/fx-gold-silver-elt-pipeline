<div align="center">

# 💱 FX and Precious Metals Pipeline

**A containerized ELT pipeline that collects 25 years of USD exchange rates and daily gold and silver prices from public APIs, lands them in Azure Blob Storage, loads them into Snowflake, and models them with dbt (Bronze → Silver → Gold) under Apache Airflow orchestration, ready for a dashboard.**

![Airflow](https://img.shields.io/badge/Apache_Airflow-3.3.1-017CEE?logo=apacheairflow&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-Snowflake-FF694B?logo=dbt&logoColor=white)
![Snowflake](https://img.shields.io/badge/Snowflake-Data_Warehouse-29B5E8?logo=snowflake&logoColor=white)
![Azure](https://img.shields.io/badge/Azure-Blob_Storage-0078D4?logo=microsoftazure&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.x-3776AB?logo=python&logoColor=white)

<img src="assets/architecture.png" alt="Pipeline architecture" width="850">

</div>

---

## 📑 Table of Contents

- [Overview](#-overview)
- [Architecture](#-architecture)
- [Tech Stack](#-tech-stack)
- [Data Sources](#-data-sources)
- [Orchestration: the Airflow DAG](#-orchestration-the-airflow-dag)
- [Pipeline Stages in Detail](#-pipeline-stages-in-detail)
  - [1. Extract](#1-extract)
  - [2. Land in Azure Blob Storage](#2-land-in-azure-blob-storage)
  - [3. Load into Snowflake](#3-load-into-snowflake)
  - [4. Transform with dbt](#4-transform-with-dbt)
- [Data Quality & Testing](#-data-quality--testing)
- [Dashboard](#-dashboard)
- [Project Structure](#-project-structure)
- [Getting Started](#-getting-started)
- [Design Decisions (Q&A)](#-design-decisions-qa)
- [Troubleshooting & Lessons Learned](#-troubleshooting--lessons-learned)
- [Known Limitations & Roadmap](#-known-limitations--roadmap)

---

## 🔎 Overview

**The question this project answers:** *how do the major currencies move relative to each other (with the US dollar as the base) over a period of about 25 years, and how do gold and silver prices move alongside them?*

| | |
|---|---|
| **Sources** | [Frankfurter](https://frankfurter.dev) exchange-rate API (open, no key) and a gold/silver price API (XAU and XAG, daily, API key) |
| **Base currency** | USD |
| **Landing zone** | Azure Blob Storage (CSV files, one folder per dataset) |
| **Warehouse** | Snowflake database `commerce_pipeline_db` (`RAW` schema, then bronze / silver / gold models) |
| **Modeling** | dbt medallion architecture; the Silver layer is one big table (OBT) |
| **Orchestration** | Apache Airflow 3.3.1 in Docker (the DAG is triggered manually) |
| **Consumption** | Dashboard on the Gold views (5 tiles, see [Dashboard](#-dashboard)) |

---

## 🏗 Architecture

```mermaid
flowchart LR
    FX[("🌐 Frankfurter API<br/>FX rates")] --> AF
    MT[("🌐 Metals API<br/>XAU / XAG")] --> AF
    subgraph DOCKER["🐳 Docker: Apache Airflow"]
        direction LR
        AF["Python tasks<br/>fetch + CSV"] --> AZ[("☁️ Azure Blob Storage<br/>3 folders")]
        AZ -->|external stage<br/>COPY INTO| RAW
        subgraph SNOW["❄️ Snowflake"]
            direction LR
            RAW["RAW tables"] --> BR["🥉 Bronze<br/>dedupe, incremental"]
            BR --> SI["🥈 Silver<br/>market_obt"]
            SI --> GO["🥇 Gold<br/>3 views"]
        end
    end
    GO --> DASH["📊 Dashboard"]
```

**In one sentence:** Airflow fetches FX rates and metal prices in two parallel branches, uploads the CSVs to Azure Blob Storage, runs a Snowflake script that copies new files from an external stage into RAW tables, then runs dbt for Bronze, Silver and Gold and finishes with `dbt test`.

---

## 🧰 Tech Stack

| Layer | Tool | Why |
|---|---|---|
| Orchestration | **Apache Airflow 3.3.1** (TaskFlow API, `airflow.sdk`) | Parallel branches, dependencies, retries, UI |
| Containerization | **Docker / Docker Compose** with a custom image | dbt, Snowflake CLI and the DAG's Python libraries in one reproducible image |
| Object storage | **Azure Blob Storage** (`azure-storage-blob`, SAS URL) | Durable landing zone; Snowflake reads it through an external stage |
| Warehouse | **Snowflake** | External stage, `COPY INTO`, window functions, `ASOF JOIN` |
| Transformation | **dbt-core + dbt-snowflake** (+ `dbt_utils`) | SQL models, incremental merge, tests, lineage |
| Ingestion trigger | **Snowflake CLI** (`snow sql`) | Runs the ingestion script from inside Airflow |
| Extraction | **requests + pandas** | Call APIs, shape responses into CSV |
| Packaging | **uv** | Installs `snowflake-cli` in its own isolated environment |

---

## 🌐 Data Sources

### Frankfurter (exchange rates)
- Open-source API giving daily exchange rates for many currencies.
- Request uses `base=USD` with `from` and `to` dates. No currencies are filtered, so **all available currencies** are returned.
- Response is a list of records: `date`, `base`, `quote`, `rate`.

### Gold and silver price API
- Returns the **daily maximum USD price per ounce** for gold (`XAU`) and silver (`XAG`).
- The API can return minute-level data, but that tier is premium, so **daily** granularity is used.
- Needs an API key sent in the `x-api-key` header.
- Requests must be spaced out to avoid the IP being blocked. The notes say at least 30 seconds apart; the DAG waits **60 seconds** between the gold and silver calls.

> **Checklist for any new API** (from my notes): (1) endpoint, (2) auth mechanism and which header, (3) date format needed, (4) response body envelope, (5) rate limits.

---

## ⚙️ Orchestration: the Airflow DAG

The DAG [`commerce_pipeline_dag`](airflow/dags/Project_DAG.py) has two parallel extraction branches that join before ingestion.

<div align="center">
<img src="assets/airflow_dag_graph.png" alt="Airflow DAG graph" width="900">
</div>

```mermaid
flowchart LR
    G[fetch_gold] --> W[wait_between_metals<br/>60 s] --> S[fetch_silver] --> UM[upload_metals_to_azure]
    F[fetch_fx] --> UF[upload_fx_to_azure]
    UM --> I[ingest_stage_to_snowflake]
    UF --> I
    I --> B[bronze_layer_ingestion] --> SI[silver_layer_ingestion] --> GO[gold_layer_ingestion] --> T[run_dbt_tests]
```

| # | Task | Type | What it does |
|---|---|---|---|
| 1 | `fetch_gold` | `@task` | Calls the metals API for XAU and writes `gold_prices_{start}_{end}.csv` |
| 2 | `wait_between_metals` | `@task` | Sleeps 60 s to respect the API rate limit |
| 3 | `fetch_silver` | `@task` | Same for XAG, writes `silver_prices_{start}_{end}.csv` |
| 4 | `upload_metals_to_azure` | `@task` | Uploads both metal CSVs to their blob folders |
| 5 | `fetch_fx` | `@task` | Calls Frankfurter with base USD, writes `rates_USD_{start}_to_{end}.csv` |
| 6 | `upload_fx_to_azure` | `@task` | Uploads the FX CSV to its blob folder |
| 7 | `ingest_stage_to_snowflake` | `BashOperator` | `snow sql -f stage_data_ingestion.sql` (stage → RAW tables) |
| 8 | `bronze_layer_ingestion` | `@task.bash` | `dbt run --select models/bronze` |
| 9 | `silver_layer_ingestion` | `@task.bash` | `dbt run --select models/silver` |
| 10 | `gold_layer_ingestion` | `@task.bash` | `dbt run --select models/gold` |
| 11 | `run_dbt_tests` | `@task.bash` | `dbt test` |

The date window and base currency are set by constants at the top of the DAG file (`START_DATE`, `END_DATE`, `BASE_CURRENCY`).

<div align="center">
<img src="assets/airflow_run_success.png" alt="Successful DAG run" width="900">
</div>

---

## 🔬 Pipeline Stages in Detail

### 1. Extract

- Each fetch function builds the request, calls `raise_for_status()`, loads the JSON into a pandas DataFrame, normalizes dates to `YYYY-MM-DD`, and saves a CSV.
- Metal timestamps are converted from dates to UTC epoch seconds (`startTimestamp`, `endTimestamp`) as the API expects.
- Because every task returns the **file name**, the next task knows exactly which file to upload.

### 2. Land in Azure Blob Storage

A blob container holds three folders (blob "folders" are just key prefixes, created when the first file is uploaded):

| Folder | Content |
|---|---|
| `exchange_rate_folder/` | FX CSV from Frankfurter |
| `gold_prices_folder/` | Gold CSV |
| `silver_prices_folder/` | Silver CSV |

Uploads use a **SAS URL** with `ContainerClient`. The FX file is large (about 35 MB for the long history), and a single-request upload hit a socket write timeout on a slow link. The fix is to force **4 MB blocks** with longer connection and read timeouts, so every request stays small.

<div align="center">
<img src="assets/azure_blob_container.png" alt="Azure Blob container with the three folders" width="800">
</div>

### 3. Load into Snowflake

Two SQL scripts, both run with the Snowflake CLI:

| Script | When | What it does |
|---|---|---|
| [`stage_creation.sql`](airflow/snowflake_sql_scripts/stage_creation.sql) | Once, manually | Creates the database, the `RAW` schema, an **external stage** on the blob container (authorized with a SAS token) and a CSV file format |
| [`stage_data_ingestion.sql`](airflow/snowflake_sql_scripts/stage_data_ingestion.sql) | Every DAG run | Creates the RAW tables if missing, starts a warehouse, runs three `COPY INTO` statements, then suspends the warehouse |

Key points:

- RAW tables: `exchange_rate (date, base, quote, rate, ingested_at)`, `gold_prices (date, max_price, ingested_at)`, `silver_prices (date, max_price, ingested_at)`.
- `COPY INTO` reads CSV columns **by position** (`$1`, `$2`...), casts them, and stamps `ingested_at` with `METADATA$START_SCAN_TIME`.
- **Incremental by design:** `COPY INTO` keeps load metadata for files for 64 days and skips files it already loaded, so re-running the script only ingests new files.
- The warehouse is suspended right after loading to avoid wasted credits.

<div align="center">
<img src="assets/snowflake_raw_tables.png" alt="RAW tables in Snowflake" width="800">
</div>

### 4. Transform with dbt

The dbt project is [`commerce_project`](airflow/commerce_project), bind-mounted into the Airflow containers and run with `dbt run --select models/<layer>`.

#### 🥉 Bronze: `exchange_rate`, `gold_prices`, `silver_prices`

Three incremental models over the RAW sources.

- Incremental filter: only rows where `ingested_at` is newer than the max already in the table.
- **Deduplication:** `row_number()` keeps the latest row per `(date, quote)` for FX and per `date` for metals, ordered by `ingested_at desc`.

#### 🥈 Silver: `market_obt` (one big table)

Grain: **one row per `date` + `quote` currency**, base USD. Materialized as **incremental with `merge`** on `surrogate_key = md5(date || '|' || quote)`.

| Column group | Columns |
|---|---|
| Key | `surrogate_key` |
| FX | `date`, `base`, `quote`, `rate`, `inverse_rate` (1 / rate) |
| Calendar | `year`, `quarter`, `month`, `weekday`, `is_weekend` |
| Metals | `gold_price`, `silver_price` (USD per ounce) |
| Flags | `is_gold_null`, `is_silver_null` |
| Lineage | `er_ingested_at`, `gold_ingested_at`, `silver_ingested_at` |

How the model works:

1. **New FX rows** are the bronze rows newer than the latest `er_ingested_at` in the table.
2. **Late-arriving metals:** weekday rows already in the table that still have no gold or silver price are re-read and re-joined, so the price is filled in when it arrives in a later load (the merge updates the row).
3. FX rows are de-duplicated per `(date, quote)`, then **left joined** to the latest gold and silver price for the same date.
4. Rows with a null date, base, quote, a non-positive rate, or a non-positive metal price are dropped.

Gold and silver prices repeat on every currency row of the same date. That is the usual trade-off of an OBT: simple, fast queries for BI at the cost of duplicated values (the Gold layer collapses them again).

#### 🥇 Gold: three dashboard views

| View | Grain | What it provides |
|---|---|---|
| `gold_fx_daily` | date + quote currency | USD rate, previous rate, **daily % change**, 30-observation and 200-observation moving averages (the 200 average only once 200 rows exist), series **rebased to 100** at the first date |
| `gold_fx_yearly` | year + quote currency | open / close rate and dates, min, max, avg, standard deviation, **coefficient of variation**, **yearly % change** and a **rank** of currencies by yearly change |
| `gold_metals_daily` | date | gold and silver price, **gold/silver ratio**, gold daily % change, 30-observation moving averages, **year-over-year % change** (via an `ASOF JOIN` to the closest date one year earlier), gold rebased to 100 |

The gold models are **views**, so the dashboard always reads the latest Silver data.

> Moving averages are computed over the previous N **rows**, not N calendar days. FX data only has business days, so "30-day" means 30 observations.

<div align="center">
<img src="assets/dbt_lineage.png" alt="dbt lineage graph" width="900">
</div>

---

## ✅ Data Quality & Testing

Tests run as the last DAG task (`dbt test`). Sources also have **freshness checks** (warn after 7 days, error after 30 days on `ingested_at`).

### Generic tests on `market_obt` ([`properties.yml`](airflow/commerce_project/models/silver/properties.yml))

| Column | Tests |
|---|---|
| `surrogate_key` | `not_null`, `unique` |
| `date`, `quote`, `is_weekend`, `er_ingested_at` | `not_null` |
| `base` | `not_null`, `accepted_values: ['USD']` |
| `rate` | `not_null`, `dbt_utils.accepted_range` (> 0) |
| `inverse_rate` | `not_null`, `dbt_utils.accepted_range` (>= 0) |
| `gold_price`, `silver_price` | `dbt_utils.accepted_range` (> 0) |
| `is_gold_null`, `is_silver_null` | `not_null`, `accepted_values: [true, false]` |
| `quarter` | `not_null`, `accepted_values: [1, 2, 3, 4]` |
| `month` | `not_null`, `accepted_values: [1 … 12]` |

### Custom (singular) test: no future dates

[`tests/no_future_dates_test.sql`](airflow/commerce_project/tests/no_future_dates_test.sql) returns any row dated after today. **If it returns rows, the test fails.** A future date can only come from a bad API response or a parsing mistake, and none of the generic tests can express "compare to the current date" in this simple way.

```sql
select *
from {{ ref('market_obt') }}
where date > current_date()
```

<div align="center">
<img src="assets/dbt_test_results.png" alt="dbt test results" width="850">
</div>

---

## 📊 Dashboard

The dashboard reads the three Gold views: `gold_fx_daily`, `gold_fx_yearly` and `gold_metals_daily`. A **Currency** slicer drives the rate cards and the two line charts, and a **Year** slicer drives the strength chart.

<div align="center">
<img src="assets/dashboard_overview.png" alt="Daily exchange and precious metals report" width="900">
</div>

| # | Tile | What it shows |
|---|---|---|
| 1 | **Current position** | Latest rate of the selected currency with its 1-day and 21-day change, and the latest gold price (USD per ounce) with its 1-day and 1-year change |
| 2 | **Full history** | Selected currency over the whole period with a 200-day moving average for the long-term trend |
| 3 | **Last 12 months** | Past year with a 30-day moving average, trending or just noisy |
| 4 | **Strongest and weakest vs USD** | Bar chart for the selected year: green means the currency gained against USD, red means it lost. Official resets and crypto tickers are excluded |
| 5 | **Gold/silver ratio** | Ounces of silver that one ounce of gold buys; a high ratio means gold is expensive relative to silver |

**Notes:** the current year is partial, so its figures are not comparable with full years. Gold and silver data does not change with the currency slicer.

---

## 📁 Project Structure

```text
fx-gold-silver-elt-pipeline/
├── README.md
├── .gitignore
├── .env.example
├── assets/                               # images used in this README
├── docs/
│   └── project_notes.svg                 # full design notes board
└── airflow/
    ├── Dockerfile                        # Airflow 3.3.1 + requirements + snowflake-cli (uv)
    ├── docker-compose.yaml               # Airflow stack + dbt and SQL script bind mounts
    ├── requirements.txt                  # Python deps (dbt-snowflake, azure-storage-blob, pandas, ...)
    ├── config.toml.example               # Snowflake CLI config template (real config.toml is git-ignored)
    ├── dags/
    │   └── Project_DAG.py
    ├── snowflake_sql_scripts/
    │   ├── stage_creation.sql            # one-time: database, RAW schema, external stage, file format
    │   └── stage_data_ingestion.sql      # every run: tables + COPY INTO
    └── commerce_project/                 # dbt project
        ├── dbt_project.yml
        ├── packages.yml                  # dbt_utils
        ├── profiles.yml.example          # real profiles.yml is git-ignored
        ├── models/
        │   ├── sources/source.yml
        │   ├── bronze/                   # exchange_rate, gold_prices, silver_prices
        │   ├── silver/                   # market_obt + properties.yml
        │   └── gold/                     # gold_fx_daily, gold_fx_yearly, gold_metals_daily
        └── tests/
            └── no_future_dates_test.sql
```

---

## 🚀 Getting Started

### Prerequisites

- Docker Desktop with Docker Compose (≥ 4 GB RAM)
- An Azure Storage account with a blob container, and a **SAS URL** for that container (read, write, list)
- A key for the gold/silver price API
- A Snowflake account with a user that can create a database, stage and warehouse

### 1. Clone

```bash
git clone https://github.com/<your-username>/fx-gold-silver-elt-pipeline.git
cd fx-gold-silver-elt-pipeline/airflow
```

### 2. Configure secrets

Create `airflow/.env` (see `.env.example`):

```env
AIRFLOW_UID=50000

BLOB_SAS_URL=https://<account>.blob.core.windows.net/<container>?<sas-token>
FRANKFURTER_ENDPOINT=<frankfurter-rates-endpoint>
GOLD_API_KEY=<metals-api-key>
GOLD_API_ENDPOINT=<metals-api-endpoint>
```

### 3. Snowflake config for the CLI

Copy `config.toml.example` to `config.toml` (next to the Dockerfile) and fill it in. The Dockerfile copies it into the image with owner `50000:0` and mode `600`, which the Snowflake CLI requires.

```toml
default_connection_name = "default"

[connections.default]
account   = "<account-identifier>"
user      = "<user>"
password  = "<password>"            # or use key-pair authentication
warehouse = "<warehouse>"
database  = "commerce_pipeline_db"
```

> ⚠️ `config.toml` is baked into the image. **Never push this image to a public registry** and never commit `config.toml`.

### 4. dbt profile

Create `commerce_project/profiles.yml` (dbt looks in the project folder first):

```yaml
commerce_project:
  target: dev
  outputs:
    dev:
      type: snowflake
      account: <account-identifier>
      user: <user>
      password: <password>
      role: <role>
      warehouse: <warehouse>
      database: commerce_pipeline_db
      schema: bronze
      threads: 4
```

Install packages once: `dbt deps` (needs `dbt-labs/dbt_utils` in `packages.yml`).

### 5. Create the Snowflake stage (one time)

Edit the URL and SAS token in `stage_creation.sql`, then run it:

```bash
snow sql -f snowflake_sql_scripts/stage_creation.sql
```

### 6. Build and start Airflow

```bash
docker compose build
docker compose up airflow-init
docker compose up -d
```

The compose file builds the custom image (`build: .`) and bind-mounts the dbt project and the `snowflake_sql_scripts` folder into the containers.

### 7. Run

1. Open **http://localhost:8080** and sign in.
2. Un-pause `commerce_pipeline_dag` and trigger it.
3. Watch both branches finish, then the dbt layers and tests.

---

## 💡 Design Decisions (Q&A)

**Why an external stage on blob storage instead of loading straight from the API into Snowflake?**
The raw files stay in storage, so a failed load can be retried without calling the APIs again (the metals API is rate-limited). `COPY INTO` also remembers which files it has loaded, which gives incremental loading for free.

**Why one big table (OBT) in Silver?**
The questions are about one date and one currency at a time, plus metals on the same date. Pre-joining everything gives BI tools a single simple table. The cost is repeated gold and silver values per currency row, handled in the Gold views.

**Why re-process weekday rows that lack metal prices?**
Metal prices can arrive in a different load than the FX rates for the same day. Re-reading rows with a missing price lets a later run fill it in through the merge.

**Why are the Gold models views?**
The data volume is small and the dashboard always needs the newest Silver data, so there is no benefit in storing copies.

**Why two branches with a wait inside the metals branch?**
FX and metals are independent, so they run in parallel. Inside the metals branch the gold and silver calls come from the same API and must be spaced out.

---

## 🛠 Troubleshooting & Lessons Learned

<details>
<summary><b>📦 snowflake-cli and dbt-snowflake conflict in requirements.txt</b></summary>

Both depend on `snowflake-connector` versions that clash, so they cannot sit in the same `requirements.txt`. Fix: keep dbt in `requirements.txt` and install `snowflake-cli` separately with `uv tool install`, which gives it its own isolated environment:

```dockerfile
RUN pip install --no-cache-dir uv
RUN uv tool install snowflake-cli
```
</details>

<details>
<summary><b>🐳 Files that "don't exist" during the image build</b></summary>

Bind mounts happen at **container runtime**, not at image build time. So anything the Dockerfile needs (such as `requirements.txt` or `config.toml`) must be `COPY`-ed from the build context, using paths **relative to the Dockerfile**, not absolute Windows paths.
</details>

<details>
<summary><b>🔐 Snowflake CLI refuses the config file</b></summary>

The CLI (and dbt, which runs the same check) requires the `.snowflake` config to be owned by the running user and readable only by them. A bind-mounted Windows folder fails this. Fix: copy the file in the Dockerfile with ownership and mode set:

```dockerfile
COPY --chown=50000:0 --chmod=600 config.toml /home/airflow/.config/snowflake/config.toml
```
</details>

<details>
<summary><b>⚡ Faster rebuilds with a pip cache mount</b></summary>

```dockerfile
RUN --mount=type=cache,target=/home/airflow/.cache/pip,uid=50000 \
    pip install -r /opt/airflow/requirements.txt
```
Editing `requirements.txt` no longer re-downloads every package.
</details>

<details>
<summary><b>🔑 Authentication</b></summary>

Key-pair authentication worked but was fragile because of file path differences between Windows and the container. Switching to user and password authentication removed those path problems. If you use key-pair auth, remember the key path must be the **container** path.
</details>

<details>
<summary><b>☁️ Large uploads to Azure time out</b></summary>

A single-request upload of the ~35 MB FX file hit the socket write timeout on a slow connection. Using 4 MB blocks with longer timeouts fixed it.
</details>

<details>
<summary><b>🧠 dbt: what <code>is_incremental()</code> really checks</b></summary>

It is true only when (1) you are **not** running `--full-refresh`, (2) the model is materialized as `incremental`, and (3) the model **already exists**. On the first run it is false, so the full-load branch runs.
</details>

<details>
<summary><b>🌐 Working with any API</b></summary>

Read the docs for the endpoint, the auth header, the date format, the response envelope and the rate limits. The `Accept` header can request `application/json` or `application/x-ndjson`, and the `requests` response object gives `.status_code`, `.ok`, `.json()`, `.text`, `.headers` and `.elapsed` for debugging.
</details>

---

## 🔭 Known Limitations & Roadmap

- [ ] **Scheduling.** The DAG currently runs on manual trigger with a fixed date window set by constants. A daily scheduled DAG (last few days) plus a separate backfill DAG would make runs fully automatic.
- [ ] **Forward-fill for weekends and holidays** in the metals series, with explicit "filled" flags.
- [ ] **Alerting** on task failure (Slack or email).
- [ ] **CI** with GitHub Actions running `dbt build` and SQL linting.
- [ ] **Least-privilege Snowflake roles** instead of an admin role for ingestion.
- [ ] **Secrets management** with Airflow Connections or a secrets backend instead of `.env` and a baked-in `config.toml`.

---

## 👤 Author

**Omar**: [GitHub](https://github.com/AerospaceBoss) · [LinkedIn](www.linkedin.com/in/eng-omar-sameh)

> If this project helped you, consider giving it a ⭐
