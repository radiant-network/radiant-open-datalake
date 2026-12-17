from unittest.mock import Mock, patch

import pytest

from opendatalake.lib.domain.model.sources import get_latest_version

_HTTP_GET = "opendatalake.lib.domain.source_configs.ucsc.http_get"
_URL = "https://hgdownload.soe.ucsc.edu/goldenPath/hg38/database/simpleRepeat.txt.gz"


def test_get_latest_version_is_the_last_modified_date():
    response = Mock(headers={"Last-Modified": "Wed, 19 Oct 2022 06:39:33 GMT"})
    with patch(_HTTP_GET, return_value=response) as mock_http_get:
        assert get_latest_version("ucsc_simple_repeat") == "2022-10-19"

    mock_http_get.assert_called_once_with(_URL, headers={"Range": "bytes=0-0"})


@pytest.mark.parametrize("headers", [{}, {"Last-Modified": "yesterday"}])
def test_get_latest_version_raises_without_a_valid_last_modified(headers):
    with (
        patch(_HTTP_GET, return_value=Mock(headers=headers)),
        pytest.raises(ValueError, match="Could not parse the Last-Modified header"),
    ):
        get_latest_version("ucsc_simple_repeat")
