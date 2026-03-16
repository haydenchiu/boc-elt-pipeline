# Canadian Financial Data ELT Pipeline

End-to-end ELT pipeline that ingests Canadian financial data from the
**Bank of Canada Valet API**, loads it into **Snowflake**, transforms it with
**dbt**, orchestrates the workflow with **Apache Airflow**, and serves the
results through a **FastAPI** REST API -- all running in **Docker**.

## Architecture

```
Bank of Canada Valet API
    |                |
    v                v
FX Rates         Bond Yields        <-- Python extractors (OOP)
    |                |
    v                v
    Snowflake (RAW schema)           <-- snowflake-connector-python
            |
            v
    dbt (staging -> intermediate -> marts)
            |
            v
    FastAPI (/rates/fx, /rates/bonds, /rates/summary)
            |
    Airflow DAG orchestrates the full flow
    Docker Compose runs everything
```

### Data Sources

| Source | API Group | Update Frequency |
|---|---|---|
| Daily exchange rates (26 currency pairs vs CAD) | `FX_RATES_DAILY` | Weekdays by 16:30 ET |
| Government of Canada bond yields | `bond_yields_all` | Weekdays |

## Tech Stack

| Technology | Role |
|---|---|
| Python 3.11 | Extraction scripts, FastAPI, Airflow DAG |
| SQL | Snowflake DDL, dbt models |
| Snowflake | Cloud data warehouse |
| dbt | Data transformation (staging / intermediate / marts) |
| Apache Airflow | Workflow orchestration |
| FastAPI | REST API serving transformed data |
| Docker | Containerized deployment |

## Project Structure

```
wch/
├── docker-compose.yml        # All services: Airflow, Postgres, API
├── Dockerfile                # Custom Airflow image
├── pyproject.toml            # Python dependencies (uv)
├── snowflake_setup.sql       # One-time Snowflake DDL
├── .env.example              # Required environment variables
├── main.py                   # Local runner (no Airflow needed)
├── extract/                  # Python extraction layer
│   ├── base.py               # Abstract base extractor
│   ├── fx_rates.py           # FX rates extractor
│   └── bond_yields.py        # Bond yields extractor
├── load/
│   └── snowflake_loader.py   # Snowflake MERGE loader
├── dags/
│   └── boc_elt_pipeline.py   # Airflow DAG
├── dbt_project/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   ├── packages.yml
│   ├── seeds/                # Static reference data
│   ├── models/
│   │   ├── staging/          # stg_fx_rates, stg_bond_yields
│   │   ├── intermediate/     # int_fx_rates_enriched
│   │   └── marts/            # mart_daily_rates_summary, mart_currency_trends
│   ├── macros/               # Reusable Jinja (moving_average)
│   └── tests/                # Custom singular tests
└── api/
    └── main.py               # FastAPI application
```

## Prerequisites

- **Docker** and **Docker Compose** installed
- **Snowflake account** -- sign up for a free 30-day trial at
  [signup.snowflake.com](https://signup.snowflake.com/)

## Quick Start

### 1. Snowflake Setup

Run the setup script in your Snowflake worksheet:

```sql
-- Copy and execute the contents of snowflake_setup.sql
```

This creates the `BOC_DATA` database, schemas (`RAW`, `STAGING`,
`INTERMEDIATE`, `MARTS`), warehouse (`BOC_WH`), and raw landing tables.

### 2. Environment Variables

```bash
cp .env.example .env
# Edit .env with your Snowflake credentials
```

### 3. Start with Docker Compose

```bash
docker compose up --build -d
```

Services started:

| Service | URL |
|---|---|
| Airflow UI | http://localhost:8080 (admin / admin) |
| FastAPI docs | http://localhost:8000/docs |
| Postgres (Airflow metadata) | localhost:5432 |

### 4. Trigger the Pipeline

In the Airflow UI, enable the `boc_elt_pipeline` DAG and trigger it manually,
or wait for the daily schedule (17:00 UTC, weekdays).

### 5. Query the API

```bash
# Latest FX rates for USD/CAD
curl "http://localhost:8000/rates/fx?currency=FXUSDCAD&limit=5"

# Bond yields for a date range
curl "http://localhost:8000/rates/bonds?start_date=2025-01-01&end_date=2025-01-31"

# Daily summary (FX + bonds combined)
curl "http://localhost:8000/rates/summary?limit=10"
```

## Running Locally (without Docker)

For development, you can run the extract + load step directly:

```bash
# Install dependencies
uv sync

# Set environment variables
export $(cat .env | xargs)

# Extract and load
python main.py                        # today's data
python main.py 2025-01-01 2025-03-01  # date range

# Run dbt
cd dbt_project
dbt deps --profiles-dir .
dbt seed --profiles-dir .
dbt run --profiles-dir .
dbt test --profiles-dir .

# Start the API
cd ..
uvicorn api.main:app --reload --port 8000
```

## dbt Model Layers

- **Staging** (`stg_`): Clean and rename raw columns, filter nulls
- **Intermediate** (`int_`): Enrich FX rates with currency metadata (country, region)
- **Marts** (`mart_`):
  - `mart_daily_rates_summary` -- daily snapshot with USD/CAD rate, bond yields, and spread
  - `mart_currency_trends` -- 7-day/30-day moving averages, 30-day volatility, min/max per currency

## API Endpoints

| Method | Path | Description |
|---|---|---|
| GET | `/health` | Health check |
| GET | `/rates/fx` | FX rates with trend analytics |
| GET | `/rates/bonds` | Bond yield observations |
| GET | `/rates/summary` | Daily summary (FX + bonds) |

All endpoints accept optional `start_date`, `end_date`, and `limit` query parameters.
