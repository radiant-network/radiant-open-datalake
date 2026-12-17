from email.utils import parsedate_to_datetime
from typing import override

from opendatalake.lib.domain.model.config import SourceConfig
from opendatalake.lib.utils.http import http_get


class UcscSimpleRepeatSourceConfig(SourceConfig):
    @override
    def get_latest_version(self) -> str:
        url = self.download_configs[0].get_url("")
        # One byte is enough: only the Last-Modified header is read.
        last_modified = http_get(url, headers={"Range": "bytes=0-0"}).headers.get("Last-Modified")
        try:
            return parsedate_to_datetime(last_modified).strftime("%Y-%m-%d")
        except (TypeError, ValueError) as e:
            raise ValueError(f"Could not parse the Last-Modified header of {url}: {last_modified!r}") from e
