from unittest.mock import Mock, patch

import pytest

_LISTING_URL = (
    "https://storage.googleapis.com/storage/v1/b/public-download-files/o"
    "?prefix=hgnc/archive/archive/monthly/tsv/hgnc_complete_set_&fields=items(name),nextPageToken"
)
_PREFIX = "hgnc/archive/archive/monthly/tsv/"
_HTTP_GET = "opendatalake.lib.domain.source_configs.hgnc.http_get"


def test_hgnc_get_latest_version(hgnc_source_config, hgnc_listing_json):
    with patch(_HTTP_GET, return_value=Mock(json=lambda: hgnc_listing_json)) as mock_http_get:
        version = hgnc_source_config.get_latest_version()

    assert version == "2026-12-04"
    mock_http_get.assert_called_once_with(_LISTING_URL)


def test_hgnc_get_latest_version_ignores_other_objects(hgnc_source_config):
    listing = {
        "items": [
            {"name": f"{_PREFIX}hgnc_complete_set_2027-01-05.json"},
            {"name": f"{_PREFIX}hgnc_complete_set_2027-01-05.txt.gz"},
            {"name": "hgnc/archive/archive/quarterly/tsv/hgnc_complete_set_2027-02-01.txt"},
            {"name": f"{_PREFIX}hgnc_complete_set_2025-12-05.txt"},
        ]
    }
    with patch(_HTTP_GET, return_value=Mock(json=lambda: listing)):
        assert hgnc_source_config.get_latest_version() == "2025-12-05"


def test_hgnc_get_latest_version_follows_pagination(hgnc_source_config):
    pages = [
        {"items": [{"name": f"{_PREFIX}hgnc_complete_set_2025-05-06.txt"}], "nextPageToken": "tok/1"},
        {"items": [{"name": f"{_PREFIX}hgnc_complete_set_2026-10-06.txt"}]},
    ]
    with patch(_HTTP_GET, side_effect=[Mock(json=lambda p=p: p) for p in pages]) as mock_http_get:
        assert hgnc_source_config.get_latest_version() == "2026-10-06"

    assert [call.args[0] for call in mock_http_get.call_args_list] == [
        _LISTING_URL,
        f"{_LISTING_URL}&pageToken=tok%2F1",
    ]


def test_hgnc_get_latest_version_no_match_raises(hgnc_source_config):
    with (
        patch(_HTTP_GET, return_value=Mock(json=lambda: {})),
        pytest.raises(ValueError) as excinfo,
    ):
        hgnc_source_config.get_latest_version()

    assert excinfo.value.args[0] == f"No HGNC archives found at {_LISTING_URL}"


def test_hgnc_get_latest_version_invalid_date_raises(hgnc_source_config):
    listing = {"items": [{"name": f"{_PREFIX}hgnc_complete_set_2026-13-45.txt"}]}
    with (
        patch(_HTTP_GET, return_value=Mock(json=lambda: listing)),
        pytest.raises(ValueError) as excinfo,
    ):
        hgnc_source_config.get_latest_version()

    assert excinfo.value.args[0] == "HGNC version '2026-13-45' is not a valid date (expected %Y-%m-%d)"


def test_hgnc_download_url_built_from_version(hgnc_source_config):
    url = hgnc_source_config.download_configs[0].get_url("2026-12-04")
    assert url == (
        "https://storage.googleapis.com/public-download-files/hgnc/archive/archive/monthly/tsv/"
        "hgnc_complete_set_2026-12-04.txt"
    )


def test_hgnc_local_file_name_is_version_independent(hgnc_source_config):
    assert hgnc_source_config.download_configs[0].name == "hgnc_complete_set.txt"


def test_hgnc_list_versions_is_sorted_oldest_first(hgnc_source_config):
    listing = {
        "items": [
            {"name": f"{_PREFIX}hgnc_complete_set_2026-12-04.txt"},
            {"name": f"{_PREFIX}hgnc_complete_set_2025-05-06.txt"},
            {"name": f"{_PREFIX}hgnc_complete_set_2026-01-06.txt"},
        ]
    }
    with patch(_HTTP_GET, return_value=Mock(json=lambda: listing)):
        assert hgnc_source_config.list_versions() == ["2025-05-06", "2026-01-06", "2026-12-04"]
