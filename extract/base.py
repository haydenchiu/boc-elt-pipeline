from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import date
from typing import Any

import requests

logger = logging.getLogger(__name__)

VALET_BASE_URL = "https://www.bankofcanada.ca/valet"


@dataclass
class ExtractionResult:
    source: str
    records: list[dict[str, Any]]
    fetched_at: str = field(default_factory=lambda: date.today().isoformat())

    @property
    def record_count(self) -> int:
        return len(self.records)


class BaseExtractor(ABC):
    """Template-method base class for Bank of Canada Valet API extractors."""

    def __init__(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
        timeout: int = 30,
    ):
        self.start_date = start_date
        self.end_date = end_date
        self.timeout = timeout

    @property
    @abstractmethod
    def source_name(self) -> str:
        """Human-readable source identifier."""

    @property
    @abstractmethod
    def endpoint(self) -> str:
        """Relative Valet API path (e.g. observations/group/FX_RATES_DAILY/json)."""

    @abstractmethod
    def parse(self, raw_json: dict[str, Any]) -> list[dict[str, Any]]:
        """Transform the raw API response into a flat list of row dicts."""

    def build_url(self) -> str:
        url = f"{VALET_BASE_URL}/{self.endpoint}"
        params: list[str] = []
        if self.start_date:
            params.append(f"start_date={self.start_date}")
        if self.end_date:
            params.append(f"end_date={self.end_date}")
        if params:
            url += "?" + "&".join(params)
        return url

    def fetch(self) -> dict[str, Any]:
        url = self.build_url()
        logger.info("Fetching %s from %s", self.source_name, url)
        response = requests.get(url, timeout=self.timeout)
        response.raise_for_status()
        return response.json()

    def validate(self, records: list[dict[str, Any]]) -> list[dict[str, Any]]:
        if not records:
            logger.warning("No records returned for %s", self.source_name)
        return records

    def run(self) -> ExtractionResult:
        """Template method: fetch -> parse -> validate."""
        raw = self.fetch()
        records = self.parse(raw)
        records = self.validate(records)
        logger.info(
            "Extracted %d records from %s", len(records), self.source_name
        )
        return ExtractionResult(source=self.source_name, records=records)
