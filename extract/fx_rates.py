from __future__ import annotations

from typing import Any

from extract.base import BaseExtractor


class FXRatesExtractor(BaseExtractor):
    """Extracts daily FX rates (all currency pairs vs CAD) from the Valet API."""

    @property
    def source_name(self) -> str:
        return "fx_rates_daily"

    @property
    def endpoint(self) -> str:
        return "observations/group/FX_RATES_DAILY/json"

    def parse(self, raw_json: dict[str, Any]) -> list[dict[str, Any]]:
        series_detail = raw_json.get("seriesDetail", {})
        currency_codes = set(series_detail.keys())

        records: list[dict[str, Any]] = []
        for obs in raw_json.get("observations", []):
            obs_date = obs["d"]
            for code in currency_codes:
                value = obs.get(code, {}).get("v")
                if value is None:
                    continue
                records.append(
                    {
                        "observation_date": obs_date,
                        "currency_code": code,
                        "exchange_rate": float(value),
                    }
                )
        return records
