from __future__ import annotations

import logging
import os
from contextlib import contextmanager
from typing import Any, Generator

import snowflake.connector
from snowflake.connector import SnowflakeConnection

logger = logging.getLogger(__name__)


def _get_env(key: str) -> str:
    val = os.environ.get(key)
    if not val:
        raise EnvironmentError(f"Missing required env var: {key}")
    return val


class SnowflakeLoader:
    """Manages Snowflake connections and idempotent data loading via MERGE."""

    def __init__(self) -> None:
        self.account = _get_env("SNOWFLAKE_ACCOUNT")
        self.user = _get_env("SNOWFLAKE_USER")
        self.password = _get_env("SNOWFLAKE_PASSWORD")
        self.database = _get_env("SNOWFLAKE_DATABASE")
        self.warehouse = _get_env("SNOWFLAKE_WAREHOUSE")
        self.role = os.environ.get("SNOWFLAKE_ROLE", "ACCOUNTADMIN")

    @contextmanager
    def connect(self) -> Generator[SnowflakeConnection, None, None]:
        conn = snowflake.connector.connect(
            account=self.account,
            user=self.user,
            password=self.password,
            database=self.database,
            warehouse=self.warehouse,
            role=self.role,
        )
        try:
            yield conn
        finally:
            conn.close()

    def load_fx_rates(self, records: list[dict[str, Any]]) -> int:
        if not records:
            return 0

        merge_sql = """
        MERGE INTO RAW.raw_fx_rates AS tgt
        USING (
            SELECT
                %s::DATE        AS observation_date,
                %s::VARCHAR(10) AS currency_code,
                %s::NUMBER(18,6) AS exchange_rate
        ) AS src
        ON  tgt.observation_date = src.observation_date
        AND tgt.currency_code    = src.currency_code
        WHEN MATCHED THEN UPDATE SET
            tgt.exchange_rate = src.exchange_rate,
            tgt.loaded_at     = CURRENT_TIMESTAMP()
        WHEN NOT MATCHED THEN INSERT (observation_date, currency_code, exchange_rate)
            VALUES (src.observation_date, src.currency_code, src.exchange_rate);
        """

        return self._execute_merge(merge_sql, records, self._fx_row)

    def load_bond_yields(self, records: list[dict[str, Any]]) -> int:
        if not records:
            return 0

        merge_sql = """
        MERGE INTO RAW.raw_bond_yields AS tgt
        USING (
            SELECT
                %s::DATE          AS observation_date,
                %s::VARCHAR(30)   AS bond_series,
                %s::NUMBER(18,6)  AS yield_value
        ) AS src
        ON  tgt.observation_date = src.observation_date
        AND tgt.bond_series      = src.bond_series
        WHEN MATCHED THEN UPDATE SET
            tgt.yield_value = src.yield_value,
            tgt.loaded_at   = CURRENT_TIMESTAMP()
        WHEN NOT MATCHED THEN INSERT (observation_date, bond_series, yield_value)
            VALUES (src.observation_date, src.bond_series, src.yield_value);
        """

        return self._execute_merge(merge_sql, records, self._bond_row)

    def _execute_merge(self, sql: str, records: list[dict], row_fn) -> int:
        rows_affected = 0
        with self.connect() as conn:
            cur = conn.cursor()
            for record in records:
                cur.execute(sql, row_fn(record))
                rows_affected += cur.rowcount
            logger.info("MERGE affected %d rows across %d records", rows_affected, len(records))
        return rows_affected

    @staticmethod
    def _fx_row(r: dict) -> tuple:
        return (r["observation_date"], r["currency_code"], r["exchange_rate"])

    @staticmethod
    def _bond_row(r: dict) -> tuple:
        return (r["observation_date"], r["bond_series"], r["yield_value"])
