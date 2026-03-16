---
name: Canadian Financial Data Pipeline
overview: Build an end-to-end ELT pipeline that extracts Canadian financial data from the Bank of Canada's public Valet API, loads it into Snowflake, transforms it with dbt, orchestrates the workflow with Airflow, serves results via a FastAPI endpoint, and runs everything in Docker -- covering every technology in the Borrowell Data Engineer JD.
todos:
  - id: snowflake-setup
    content: Create Snowflake setup SQL script (database, schemas, warehouse, raw tables) and .env.example for credentials
    status: completed
  - id: extract-layer
    content: "Build Python extraction layer: BaseExtractor ABC, FXRatesExtractor, BondYieldsExtractor pulling from Bank of Canada Valet API"
    status: completed
  - id: load-layer
    content: "Build Snowflake loading layer: snowflake_loader.py with connection management and idempotent MERGE/upsert logic"
    status: completed
  - id: dbt-project
    content: "Scaffold dbt project: dbt_project.yml, profiles.yml, sources, seeds (currency_metadata.csv), staging/intermediate/mart models, tests, and a Jinja macro"
    status: completed
  - id: airflow-dag
    content: Create Airflow DAG (boc_elt_pipeline) with parallel extract tasks, load tasks, dbt_run, and dbt_test
    status: completed
  - id: fastapi
    content: Build FastAPI app with endpoints for FX rates, bond yields, and daily summary, querying Snowflake marts
    status: completed
  - id: docker
    content: Create Dockerfile and docker-compose.yml running Airflow (webserver + scheduler + postgres) and the FastAPI service
    status: completed
  - id: readme
    content: Write README with architecture overview, setup instructions (Snowflake trial, Docker, env vars), and usage guide
    status: completed
isProject: false
---

# Canadian Financial Data ELT Pipeline

## Data Sources

Two Bank of Canada Valet API groups (free, no API key required):

1. **Daily Exchange Rates** (`FX_RATES_DAILY`) -- 26 currency pairs against CAD, updated daily by 16:30 ET
  - Endpoint: `https://www.bankofcanada.ca/valet/observations/group/FX_RATES_DAILY/json`
2. **Government of Canada Bond Yields** (`bond_yields_all`) -- various term bond yields
  - Endpoint: `https://www.bankofcanada.ca/valet/observations/group/bond_yields_all/json`

These two distinct sources satisfy the JD requirement of "integrate data from multiple sources."

## Architecture

```mermaid
flowchart LR
    subgraph sources [Data Sources]
        FX["BoC FX Rates API"]
        Bonds["BoC Bond Yields API"]
    end

    subgraph extract [Extract and Load - Python]
        E["Python Extractors"]
        L["Snowflake Loader"]
    end

    subgraph warehouse [Snowflake]
        Raw["RAW schema"]
        Stg["STAGING models"]
        Int["INTERMEDIATE models"]
        Marts["MARTS models"]
    end

    subgraph serve [Serve]
        API["FastAPI"]
    end

    subgraph orchestrate [Orchestration]
        AF["Airflow DAG"]
    end

    FX --> E
    Bonds --> E
    E --> L
    L --> Raw
    Raw -->|"dbt"| Stg
    Stg -->|"dbt"| Int
    Int -->|"dbt"| Marts
    Marts --> API
    AF -.->|"triggers"| E
    AF -.->|"triggers"| L
    AF -.->|"triggers"| Stg
```



## Tech Stack Mapping to JD

- **Python** -- extraction scripts (OOP base class + subclasses), FastAPI, Airflow DAG
- **SQL** -- Snowflake DDL, dbt models
- **dbt** -- staging/intermediate/marts transformation layers with tests and documentation
- **Snowflake** -- cloud data warehouse (free 30-day trial)
- **Airflow** -- DAG orchestrating the full ELT pipeline
- **Docker** -- docker-compose running Airflow (webserver + scheduler + postgres) and the API
- **API development** -- FastAPI serving transformed data from marts

## Project Structure

```
wch/
├── docker-compose.yml            # Airflow + Postgres + API services
├── Dockerfile                    # Custom Airflow image with project deps
├── pyproject.toml                # Python dependencies (uv)
├── extract/
│   ├── __init__.py
│   ├── base.py                   # Abstract base extractor (OOP)
│   ├── fx_rates.py               # FX rates extractor
│   └── bond_yields.py            # Bond yields extractor
├── load/
│   ├── __init__.py
│   └── snowflake_loader.py       # Snowflake COPY INTO / INSERT logic
├── dags/
│   └── boc_elt_pipeline.py       # Airflow DAG definition
├── dbt_project/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   ├── packages.yml              # dbt packages (e.g. dbt_utils)
│   ├── seeds/
│   │   └── currency_metadata.csv # Static currency reference data
│   ├── models/
│   │   ├── staging/
│   │   │   ├── _staging.yml      # Source + model definitions
│   │   │   ├── stg_fx_rates.sql
│   │   │   └── stg_bond_yields.sql
│   │   ├── intermediate/
│   │   │   ├── _intermediate.yml
│   │   │   └── int_fx_rates_enriched.sql
│   │   └── marts/
│   │       ├── _marts.yml
│   │       ├── mart_daily_rates_summary.sql
│   │       └── mart_currency_trends.sql
│   └── tests/                    # Custom singular tests
├── api/
│   ├── __init__.py
│   └── main.py                   # FastAPI endpoints
├── main.py                       # Existing entry point (repurpose)
└── README.md
```

## Implementation Details

### 1. Python Extraction Layer (`extract/`)

- `base.py`: An abstract `BaseExtractor` class demonstrating OOP -- has methods like `fetch()`, `parse()`, `validate()`, and a template method `run()` that calls them in sequence
- `fx_rates.py`: `FXRatesExtractor(BaseExtractor)` -- fetches from `FX_RATES_DAILY` group, unpivots the nested JSON into a flat list of `(date, currency_pair, rate)` records
- `bond_yields.py`: `BondYieldsExtractor(BaseExtractor)` -- fetches from `bond_yields_all`, parses into `(date, bond_term, yield_value)` records

### 2. Snowflake Loading Layer (`load/`)

- `snowflake_loader.py`: Uses `snowflake-connector-python` to connect and load data
- Creates `RAW_BOC` schema with two tables: `raw_fx_rates` and `raw_bond_yields`
- Implements an upsert pattern (MERGE) so re-runs are idempotent

### 3. dbt Transformation Layer (`dbt_project/`)

**Staging models** -- clean, rename, cast:

- `stg_fx_rates`: Flatten raw table into `(observation_date, currency_code, currency_pair_label, exchange_rate_cad)`
- `stg_bond_yields`: Flatten into `(observation_date, bond_series, yield_pct)`

**Intermediate models** -- enrich and join:

- `int_fx_rates_enriched`: Join `stg_fx_rates` with `currency_metadata` seed to add country names, regions

**Mart models** -- analytics-ready:

- `mart_daily_rates_summary`: Daily snapshot joining FX and bond data, with day-over-day change calculations
- `mart_currency_trends`: 7-day and 30-day moving averages, volatility (stddev), min/max for each currency pair

**dbt features to demonstrate:**

- Sources and refs
- Seeds (currency_metadata.csv)
- Schema tests (not_null, unique, accepted_values, relationships)
- Custom singular tests
- Documentation (model descriptions in YAML)
- Jinja macros (e.g., a reusable moving-average macro)

### 4. Airflow Orchestration (`dags/`)

A single DAG `boc_elt_pipeline` scheduled daily:

```mermaid
flowchart LR
    A["extract_fx_rates"] --> C["load_fx_rates"]
    B["extract_bond_yields"] --> D["load_bond_yields"]
    C --> E["dbt_run"]
    D --> E
    E --> F["dbt_test"]
```



- Uses `PythonOperator` for extract/load tasks
- Uses `BashOperator` (or `dbt-airflow` if preferred) for dbt commands
- Demonstrates parallelism (FX and bond extraction run concurrently)
- Includes `on_failure_callback` for basic error logging

### 5. FastAPI Data Serving (`api/`)

Endpoints querying Snowflake marts:

- `GET /rates/fx?currency=USD&start_date=2025-01-01` -- latest or historical FX rates
- `GET /rates/bonds?start_date=2025-01-01` -- bond yield data
- `GET /rates/summary` -- daily summary from `mart_daily_rates_summary`
- `GET /health` -- health check

### 6. Docker Setup

`docker-compose.yml` with services:

- **postgres**: Airflow metadata database
- **airflow-webserver**: Airflow UI on port 8080
- **airflow-scheduler**: Runs DAGs on schedule
- **api**: FastAPI app on port 8000

`Dockerfile`: Extends the official Airflow image, installs project Python dependencies via uv.

### 7. Snowflake Setup

A setup SQL script (`snowflake_setup.sql`) to run once manually:

- Create database `BOC_DATA`
- Create schemas: `RAW`, `STAGING`, `INTERMEDIATE`, `MARTS`
- Create warehouse `BOC_WH` (X-Small)
- Create raw tables with appropriate column types

## Environment Configuration

A `.env.example` file documenting required Snowflake credentials:

- `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD`
- `SNOWFLAKE_DATABASE`, `SNOWFLAKE_WAREHOUSE`
- `.env` added to `.gitignore` (already present)

