import logging
import re
from datetime import UTC, datetime
from typing import TYPE_CHECKING, override

from opendatalake.lib.domain.model.config import SourceConfig
from opendatalake.lib.utils.http import get_session, http_get

if TYPE_CHECKING:
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook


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


class ClingenGeneValiditySourceConfig(SourceConfig):
    _HEADER_BYTES = 1024
    _FILE_CREATED = re.compile(r"FILE CREATED: (\d{4}-\d{2}-\d{2})")

    @override
    def get_latest_version(self) -> str:
        url = self.download_configs[0].get_url("")
        text = http_get(url, headers={"Range": f"bytes=0-{self._HEADER_BYTES - 1}"}).text
        return self._parse_version(text, url)

    @classmethod
    def _parse_version(cls, header: str, url: str) -> str:
        match = cls._FILE_CREATED.search(header)
        if not match:
            raise ValueError(f"Could not find the ClinGen FILE CREATED date at {url}")
        return match.group(1)


class ClingenErepoSourceConfig(SourceConfig):
    @override
    def get_latest_version(self) -> str:
        # The export carries no date or version of its own.
        return datetime.now(UTC).strftime("%Y-%m-%d")


EREPO_FILE = "erepo.tsv"
ALLELE_REGISTRY_CLINVAR_FILE = "allele_registry_clinvar.tsv"
ALLELE_REGISTRY_URL = "https://reg.genome.network/alleles?file=id&fields=none+@id+externalRecords.ClinVarVariations"
_ALLELE_REGISTRY_TIMEOUT = (10, 300)
_NO_VARIATION_ID = "-"


def _ids_without_variation_id(export: str) -> list[str]:
    """Distinct Allele Registry ids, in export order, of the export rows whose ClinVar Variation Id is `-`."""
    header, *rows = export.split("\n")
    columns = header.rstrip("\r").split("\t")
    try:
        variation_index = columns.index("ClinVar Variation Id")
        caid_index = columns.index("Allele Registry Id")
    except ValueError as e:
        raise ValueError(f"The Evidence Repository export header lacks a column: {columns}") from e
    ids = {}
    for row in rows:
        cells = row.rstrip("\r").split("\t")
        # A malformed row is left to the import, which fails on it.
        if len(cells) != len(columns) or cells[variation_index] != _NO_VARIATION_ID:
            continue
        if cells[caid_index] != _NO_VARIATION_ID:
            ids[cells[caid_index]] = None
    return list(ids)


def _variation_ids(caids: list[str], answer) -> dict[str, int]:
    """Maps each id sent to its ClinVar Variation ID; the answer has one element per id, in the order sent."""
    if not isinstance(answer, list) or len(answer) != len(caids):
        length = len(answer) if isinstance(answer, list) else type(answer).__name__
        raise ValueError(f"The Allele Registry answered {length} elements for {len(caids)} ids sent")
    linked, errors, unlinked = {}, 0, 0
    for caid, element in zip(caids, answer, strict=True):
        # The registry answers some ids it cannot resolve with a blank node (`_:CA`) rather than an errorType.
        if "errorType" in element or element.get("@id", "").startswith("_:"):
            errors += 1
            continue
        answered = element.get("@id", "").rsplit("/", 1)[-1]
        if answered != caid:
            raise ValueError(f"The Allele Registry answered {answered!r} where {caid!r} was sent")
        variations = element.get("externalRecords", {}).get("ClinVarVariations", [])
        if not variations:
            unlinked += 1
            continue
        linked[caid] = int(variations[0]["variationId"])
    # No link at all is possible, but rare enough to stand out: those rows are dropped by the import.
    logging.log(
        logging.WARNING if caids and not linked else logging.INFO,
        "Allele Registry: %d of %d ids linked to a ClinVar variation, %d without a link, %d in error",
        len(linked),
        len(caids),
        unlinked,
        errors,
    )
    return linked


def land_allele_registry_clinvar(s3: "S3Hook", bucket: str, prefix: str) -> None:
    """Lands the ClinVar Variation ID the ClinGen Allele Registry gives for each export row that has none."""
    caids = _ids_without_variation_id(s3.read_key(f"{prefix}/{EREPO_FILE}", bucket_name=bucket))
    linked = {}
    if caids:
        response = get_session().post(
            ALLELE_REGISTRY_URL,
            data="\n".join(caids).encode("utf-8"),
            headers={"Content-Type": "text/plain"},
            timeout=_ALLELE_REGISTRY_TIMEOUT,
        )
        if response.status_code != 200:
            raise ValueError(f"The Allele Registry answered HTTP {response.status_code}: {response.text[:500]}")
        linked = _variation_ids(caids, response.json())
    lines = ["caid\tvariation_id", *(f"{caid}\t{variation_id}" for caid, variation_id in linked.items())]
    key = f"{prefix}/{ALLELE_REGISTRY_CLINVAR_FILE}"
    s3.load_string("\n".join(lines) + "\n", key, bucket_name=bucket, replace=True)
