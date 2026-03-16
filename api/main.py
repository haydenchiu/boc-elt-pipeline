"""FastAPI application serving transformed Bank of Canada data from Snowflake marts."""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from datetime import date
from typing import Any

import snowflake.connector
from fastapi import FastAPI, HTTPException, Query
from snowflake.connector import SnowflakeConnection

_conn: SnowflakeConnection | None = None


def _get_connection() -> SnowflakeConnection:
    global _conn
    if _conn is None or _conn.is_closed():
        _conn = snowflake.connector.connect(
            account=os.environ["SNOWFLAKE_ACCOUNT"],
            user=os.environ["SNOWFLAKE_USER"],
            password=os.environ["SNOWFLAKE_PASSWORD"],
            database=os.environ.get("SNOWFLAKE_DATABASE", "BOC_DATA"),
            warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE", "BOC_WH"),
            role=os.environ.get("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
        )
    return _conn


def _query(sql: str, params: tuple | None = None) -> list[dict[str, Any]]:
    conn = _get_connection()
    cur = conn.cursor()
    cur.execute(sql, params or ())
    columns = [desc[0].lower() for desc in cur.description]
    return [dict(zip(columns, row)) for row in cur.fetchall()]


@asynccontextmanager
async def lifespan(app: FastAPI):
    yield
    global _conn
    if _conn and not _conn.is_closed():
        _conn.close()


app = FastAPI(
    title="Bank of Canada Data API",
    description="Serves transformed FX rates and bond yield data from Snowflake marts.",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/rates/fx")
def get_fx_rates(
    currency: str | None = Query(None, description="Currency code, e.g. FXUSDCAD"),
    start_date: date | None = Query(None),
    end_date: date | None = Query(None),
    limit: int = Query(100, ge=1, le=5000),
):
    conditions: list[str] = []
    params: list[Any] = []

    if currency:
        conditions.append("currency_code = %s")
        params.append(currency.upper())
    if start_date:
        conditions.append("observation_date >= %s")
        params.append(start_date.isoformat())
    if end_date:
        conditions.append("observation_date <= %s")
        params.append(end_date.isoformat())

    where = ("WHERE " + " AND ".join(conditions)) if conditions else ""
    sql = f"""
        SELECT observation_date, currency_code, currency_name,
               country, region, exchange_rate_cad,
               ma_7d, ma_30d, volatility_30d
        FROM MARTS.mart_currency_trends
        {where}
        ORDER BY observation_date DESC, currency_code
        LIMIT %s
    """
    params.append(limit)

    rows = _query(sql, tuple(params))
    return {"count": len(rows), "data": rows}


@app.get("/rates/bonds")
def get_bond_yields(
    start_date: date | None = Query(None),
    end_date: date | None = Query(None),
    limit: int = Query(100, ge=1, le=5000),
):
    conditions: list[str] = []
    params: list[Any] = []

    if start_date:
        conditions.append("observation_date >= %s")
        params.append(start_date.isoformat())
    if end_date:
        conditions.append("observation_date <= %s")
        params.append(end_date.isoformat())

    where = ("WHERE " + " AND ".join(conditions)) if conditions else ""
    sql = f"""
        SELECT observation_date, bond_series, yield_pct
        FROM STAGING.stg_bond_yields
        {where}
        ORDER BY observation_date DESC, bond_series
        LIMIT %s
    """
    params.append(limit)

    rows = _query(sql, tuple(params))
    return {"count": len(rows), "data": rows}


@app.get("/rates/summary")
def get_daily_summary(
    start_date: date | None = Query(None),
    end_date: date | None = Query(None),
    limit: int = Query(30, ge=1, le=1000),
):
    conditions: list[str] = []
    params: list[Any] = []

    if start_date:
        conditions.append("observation_date >= %s")
        params.append(start_date.isoformat())
    if end_date:
        conditions.append("observation_date <= %s")
        params.append(end_date.isoformat())

    where = ("WHERE " + " AND ".join(conditions)) if conditions else ""
    sql = f"""
        SELECT *
        FROM MARTS.mart_daily_rates_summary
        {where}
        ORDER BY observation_date DESC
        LIMIT %s
    """
    params.append(limit)

    rows = _query(sql, tuple(params))
    if not rows:
        raise HTTPException(status_code=404, detail="No summary data found for the given range.")
    return {"count": len(rows), "data": rows}
