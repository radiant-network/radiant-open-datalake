from datetime import datetime
from typing import override

from opendatalake.lib.domain.model.config import SourceConfig
from opendatalake.lib.utils.http import http_get


class ClingenDosageSourceConfig(SourceConfig):
    _HEADER_BYTES = 1024

    @override
    def get_latest_version(self) -> str:
        genes_url = self.download_configs[0].get_url("")
        text = http_get(genes_url, headers={"Range": f"bytes=0-{self._HEADER_BYTES - 1}"}).text
        return self._parse_version(text, genes_url)

    @staticmethod
    def _parse_version(header: str, url: str) -> str:
        # The second header line is the generation date, e.g. "#15 Dec,2026".
        lines = header.splitlines()
        try:
            return datetime.strptime(lines[1].lstrip("#").strip(), "%d %b,%Y").strftime("%Y-%m-%d")
        except (IndexError, ValueError) as e:
            raise ValueError(f"Could not parse the ClinGen header date at {url}") from e
