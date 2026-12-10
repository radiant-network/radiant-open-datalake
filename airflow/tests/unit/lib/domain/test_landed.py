from unittest.mock import MagicMock

import pytest

from opendatalake.lib.domain.landed import landed_file_key, latest_landed_version
from opendatalake.lib.domain.model.sources import get_download_configs

_ROOT = "raw/landing/hgnc/"


def _s3(folders, landed_keys):
    s3 = MagicMock()
    s3.list_prefixes.return_value = [f"{_ROOT}{v}/" for v in folders]
    s3.check_for_key.side_effect = lambda key, bucket_name: key in landed_keys
    return s3


def test_landed_file_key_uses_the_fixed_file_name():
    complete_set = get_download_configs("hgnc")[0]
    assert landed_file_key("hgnc", "2025-05-06", complete_set) == f"{_ROOT}2025-05-06/hgnc_complete_set.txt"


def test_latest_landed_version_is_the_highest_folder_holding_the_file():
    folders = ["2025-05-06", "2026-12-04", "2026-10-06"]
    s3 = _s3(folders, {f"{_ROOT}{v}/hgnc_complete_set.txt" for v in folders})
    assert latest_landed_version("hgnc", s3=s3) == "2026-12-04"


def test_latest_landed_version_skips_a_folder_without_the_file():
    s3 = _s3(["2026-10-06", "2026-12-04"], {f"{_ROOT}2026-10-06/hgnc_complete_set.txt"})
    assert latest_landed_version("hgnc", s3=s3) == "2026-10-06"


@pytest.mark.parametrize("folders", [[], ["2026-12-04"]])
def test_latest_landed_version_raises_when_nothing_is_landed(folders):
    s3 = _s3(folders, set())
    s3.list_prefixes.return_value = s3.list_prefixes.return_value or None
    with pytest.raises(ValueError, match="No version of source 'hgnc' is landed"):
        latest_landed_version("hgnc", s3=s3)
