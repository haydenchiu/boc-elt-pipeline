from __future__ import annotations

from typing import Any

from extract.base import BaseExtractor


class BondYieldsExtractor(BaseExtractor):
    """Extracts Government of Canada bond yield observations from the Valet API."""

    @property
    def source_name(self) -> str:
        return "bond_yields"

    @property
    def endpoint(self) -> str:
        return "observations/group/bond_yields_all/json"

    def parse(self, raw_json: dict[str, Any]) -> list[dict[str, Any]]:
        series_detail = raw_json.get("seriesDetail", {})
        series_codes = set(series_detail.keys())

        records: list[dict[str, Any]] = []
        for obs in raw_json.get("observations", []):
            obs_date = obs["d"]
            for code in series_codes:
                value = obs.get(code, {}).get("v")
                if value is None:
                    continue
                records.append(
                    {
                        "observation_date": obs_date,
                        "bond_series": code,
                        "yield_value": float(value),
                    }
                )
        return records
