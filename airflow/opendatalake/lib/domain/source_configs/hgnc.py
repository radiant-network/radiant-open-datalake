import re
from dataclasses import dataclass
from datetime import datetime
from typing import override
from urllib.parse import quote

from opendatalake.lib.domain.model.config import SourceConfig
from opendatalake.lib.utils.http import http_get


@dataclass(frozen=True, kw_only=True)
class HgncSourceConfig(SourceConfig):
    listing_url: str
    _ARCHIVE_PATTERN = re.compile(r"^hgnc/archive/archive/monthly/tsv/hgnc_complete_set_(\d{4}-\d{2}-\d{2})\.txt$")
    _VERSION_DATE_FORMAT = "%Y-%m-%d"

    @override
    def get_latest_version(self) -> str:
        return self.list_versions()[-1]

    @override
    def list_versions(self) -> list[str]:
        versions = []
        page_token = None
        while True:
            url = (
                self.listing_url
                if page_token is None
                else f"{self.listing_url}&pageToken={quote(page_token, safe='')}"
            )
            page = http_get(url).json()
            for item in page.get("items", []):
                match = self._ARCHIVE_PATTERN.match(item["name"])
                if match:
                    versions.append(match.group(1))
            page_token = page.get("nextPageToken")
            if not page_token:
                break
        if not versions:
            raise ValueError(f"No HGNC archives found at {self.listing_url}")
        for version in versions:
            try:
                datetime.strptime(version, self._VERSION_DATE_FORMAT)
            except ValueError as e:
                raise ValueError(
                    f"HGNC version {version!r} is not a valid date (expected {self._VERSION_DATE_FORMAT})"
                ) from e
        return sorted(versions)
