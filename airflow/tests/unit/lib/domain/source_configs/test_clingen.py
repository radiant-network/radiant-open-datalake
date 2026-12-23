from datetime import UTC, datetime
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


_GENE_VALIDITY_URL = "https://search.clinicalgenome.org/kb/gene-validity/download"


def _gene_validity_title(file_created_line: str) -> str:
    empty_cells = ',""' * 9
    return (
        f'"CLINGEN GENE DISEASE VALIDITY CURATIONS"{empty_cells}\n'
        f'"{file_created_line}"{empty_cells}\n'
        f'"WEBPAGE: https://search.clinicalgenome.org/kb/gene-validity"{empty_cells}\n'
    )


def test_gene_validity_version_is_the_file_created_date():
    response = Mock(text=_gene_validity_title("FILE CREATED: 2026-12-23"))
    with patch(_HTTP_GET, return_value=response) as mock_http_get:
        assert get_latest_version("clingen_gene_validity") == "2026-12-23"

    (called_url,), kwargs = mock_http_get.call_args
    assert called_url == _GENE_VALIDITY_URL
    assert kwargs["headers"]["Range"].startswith("bytes=0-")


@pytest.mark.parametrize("line", ["FILE CREATED: 23 Dec 2026", "WEBPAGE: https://search.clinicalgenome.org"])
def test_gene_validity_version_raises_without_a_file_created_date(line):
    with (
        patch(_HTTP_GET, return_value=Mock(text=_gene_validity_title(line))),
        pytest.raises(ValueError, match="Could not find the ClinGen FILE CREATED date"),
    ):
        get_latest_version("clingen_gene_validity")


def test_erepo_version_is_the_discovery_date_with_no_request():
    before = datetime.now(UTC).strftime("%Y-%m-%d")
    with patch(_HTTP_GET) as mock_http_get:
        version = get_latest_version("clingen_erepo")
    after = datetime.now(UTC).strftime("%Y-%m-%d")

    assert version in {before, after}
    mock_http_get.assert_not_called()
