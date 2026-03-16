"""
Local runner -- extract and load without Airflow.

Usage:
    python main.py                       # extract today's data
    python main.py 2025-03-01 2025-03-10 # extract a date range
"""

from __future__ import annotations

import logging
import sys

from dotenv import load_dotenv

load_dotenv()

from extract import FXRatesExtractor, BondYieldsExtractor
from load import SnowflakeLoader

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


def main(start_date: str | None = None, end_date: str | None = None) -> None:
    fx = FXRatesExtractor(start_date=start_date, end_date=end_date).run()
    bonds = BondYieldsExtractor(start_date=start_date, end_date=end_date).run()

    logger.info("Extracted %d FX records, %d bond records", fx.record_count, bonds.record_count)

    loader = SnowflakeLoader()
    loader.load_fx_rates(fx.records)
    loader.load_bond_yields(bonds.records)

    logger.info("Load complete. Run dbt next:  cd dbt_project && dbt run --profiles-dir .")


if __name__ == "__main__":
    sd = sys.argv[1] if len(sys.argv) > 1 else None
    ed = sys.argv[2] if len(sys.argv) > 2 else None
    main(sd, ed)
