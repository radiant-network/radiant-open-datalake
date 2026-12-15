from unittest.mock import Mock, patch

import pytest

from opendatalake.lib.domain.model.sources import get_latest_version

_HTTP_GET = "opendatalake.lib.domain.source_configs.clingen.http_get"
_GENE_URL = "https://ftp.clinicalgenome.org/ClinGen_gene_curation_list_GRCh38.tsv"


def _header(date_line: str) -> str:
    return (
        "#ClinGen Gene Curation Results\n"
        f"{date_line}\n"
        "#Genomic Locations are reported on GRCh38 (hg38): GCF_000001405.36\n"
    )


def test_get_latest_version_is_the_header_date():
    with patch(_HTTP_GET, return_value=Mock(text=_header("#15 Dec,2026"))) as mock_http_get:
        assert get_latest_version("clingen_dosage") == "2026-12-15"

    (called_url,), kwargs = mock_http_get.call_args
    assert called_url == _GENE_URL
    assert kwargs["headers"]["Range"].startswith("bytes=0-")


def test_get_latest_version_reads_a_single_digit_day():
    with patch(_HTTP_GET, return_value=Mock(text=_header("#9 Oct,2026"))):
        assert get_latest_version("clingen_dosage") == "2026-10-09"


@pytest.mark.parametrize("text", [_header("#Genomic Locations"), "#ClinGen Gene Curation Results\n"])
def test_get_latest_version_raises_without_a_header_date(text):
    with (
        patch(_HTTP_GET, return_value=Mock(text=text)),
        pytest.raises(ValueError, match="Could not parse the ClinGen header date"),
    ):
        get_latest_version("clingen_dosage")
