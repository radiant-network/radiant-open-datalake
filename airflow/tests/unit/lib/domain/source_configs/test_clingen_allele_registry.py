from unittest.mock import MagicMock, Mock, patch

import pytest
import requests

from opendatalake.lib.domain.source_configs.clingen import ALLELE_REGISTRY_URL, land_allele_registry_clinvar

_SESSION = "opendatalake.lib.domain.source_configs.clingen.get_session"
_BUCKET = "bucket"
_PREFIX = "raw/landing/clingen_erepo/2026-12-23"

_HEADER = [
    "#Variation",
    "ClinVar Variation Id",
    "Allele Registry Id",
    "HGVS Expressions",
    "HGNC Gene Symbol",
    "Disease",
    "Mondo Id",
    "Mode of Inheritance",
    "Assertion",
    "Applied Evidence Codes (Met)",
    "Applied Evidence Codes (Not Met)",
    "Summary of interpretation",
    "PubMed Articles",
    "Expert Panel",
    "Guideline",
    "Approval Date",
    "Published Date",
    "Retracted",
    "Evidence Repo Link",
    "Uuid",
]


def _row(variation_id: str, caid: str) -> str:
    cells = dict.fromkeys(_HEADER, "x")
    cells["ClinVar Variation Id"] = variation_id
    cells["Allele Registry Id"] = caid
    return "\t".join(cells[c] for c in _HEADER)


_EXPORT = (
    "\n".join(
        [
            "\t".join(_HEADER),
            _row("13924", "CA114360"),
            _row("-", "CA16020846"),
            _row("-", "CA999"),
            _row("-", "CA16020846"),
            _row("-", "CA404"),
            _row("-", "CA777"),
            _row("-", "CA031062"),
            _row("123", "-"),
            _row("-", "-"),
        ]
    )
    + "\n"
)
_SENT = ["CA16020846", "CA999", "CA404", "CA777", "CA031062"]


def _allele(caid: str, *variation_ids: int) -> dict:
    element = {"@id": f"http://reg.genome.network/allele/{caid}"}
    if variation_ids:
        variations = [{"variationId": v, "RCV": [f"RCV{v}"]} for v in variation_ids]
        element["externalRecords"] = {"ClinVarVariations": variations}
    return element


_ANSWER = [
    _allele("CA16020846", 805819),
    _allele("CA999"),
    {"errorType": "NotFound", "description": "Allele not found", "inputLine": "CA404"},
    _allele("CA777", 42),
    {"@id": "_:CA"},
]


def _run(answer=_ANSWER, status_code=200, export=_EXPORT):
    s3 = MagicMock()
    s3.read_key.return_value = export
    session = Mock()
    session.post.return_value = Mock(status_code=status_code, text="error", json=Mock(return_value=answer))
    with patch(_SESSION, return_value=session):
        land_allele_registry_clinvar(s3, _BUCKET, _PREFIX)
    return s3, session


def _landed(s3) -> str:
    (content, key), kwargs = s3.load_string.call_args
    assert key == f"{_PREFIX}/allele_registry_clinvar.tsv"
    assert kwargs == {"bucket_name": _BUCKET, "replace": True}
    return content


def test_sends_the_distinct_ids_of_the_rows_without_variation_id_in_one_request():
    s3, session = _run()

    s3.read_key.assert_called_once_with(f"{_PREFIX}/erepo.tsv", bucket_name=_BUCKET)
    (url,), kwargs = session.post.call_args
    assert url == ALLELE_REGISTRY_URL
    assert kwargs["data"].decode("utf-8") == "\n".join(_SENT)
    assert kwargs["headers"] == {"Content-Type": "text/plain"}


def test_lands_one_row_per_id_linked_to_a_clinvar_variation():
    s3, _ = _run()

    assert _landed(s3) == "caid\tvariation_id\nCA16020846\t805819\nCA777\t42\n"


def test_lands_only_the_header_without_calling_the_registry_when_every_row_has_a_variation_id():
    export = "\n".join(["\t".join(_HEADER), _row("13924", "CA114360")]) + "\n"
    s3, session = _run(export=export)

    session.post.assert_not_called()
    assert _landed(s3) == "caid\tvariation_id\n"


@pytest.mark.parametrize("status_code", [500, 202])
def test_fails_on_a_status_other_than_200(status_code):
    with pytest.raises(ValueError, match=f"HTTP {status_code}"):
        _run(status_code=status_code)


@pytest.mark.parametrize("answer", [_ANSWER[:-1], [*_ANSWER, _allele("CA1")], {"errorType": "BadRequest"}])
def test_fails_when_the_answer_has_not_one_element_per_id_sent(answer):
    with pytest.raises(ValueError, match="elements for 5 ids sent"):
        _run(answer=answer)


def test_fails_when_the_answer_is_not_in_the_order_sent():
    answer = [_ANSWER[1], _ANSWER[0], *_ANSWER[2:]]
    with pytest.raises(ValueError, match="answered 'CA999' where 'CA16020846' was sent"):
        _run(answer=answer)


def test_fails_on_a_network_error():
    s3 = MagicMock()
    s3.read_key.return_value = _EXPORT
    session = Mock()
    session.post.side_effect = requests.ConnectionError("unreachable")
    with patch(_SESSION, return_value=session), pytest.raises(requests.ConnectionError):
        land_allele_registry_clinvar(s3, _BUCKET, _PREFIX)
    s3.load_string.assert_not_called()


def test_fails_when_the_export_lacks_a_column():
    export = _EXPORT.replace("Allele Registry Id", "CAid", 1)
    with pytest.raises(ValueError, match="lacks a column"):
        _run(export=export)


def test_warns_without_failing_when_no_id_is_linked(caplog):
    answer = [_allele(caid) for caid in _SENT]
    with caplog.at_level("INFO"):
        s3, _ = _run(answer=answer)

    assert _landed(s3) == "caid\tvariation_id\n"
    assert [r.levelname for r in caplog.records if "Allele Registry" in r.getMessage()] == ["WARNING"]
