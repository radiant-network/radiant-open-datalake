from collections.abc import Callable
from enum import Enum
from typing import TYPE_CHECKING

from opendatalake.lib.domain.model.config import DownloadConfig, ImportConfig, SourceConfig, UpdateMode
from opendatalake.lib.domain.source_configs import (
    ClingenDosageSourceConfig,
    ClingenErepoSourceConfig,
    ClingenGeneValiditySourceConfig,
    ClinvarRcvSourceConfig,
    ClinvarSourceConfig,
    DBSNPSourceConfig,
    DDDSourceConfig,
    GnomadCnvSourceConfig,
    GnomadConstraintSourceConfig,
    GnomadJointSourceConfig,
    GnomadSVSourceConfig,
    HgncSourceConfig,
    HpoSourceConfig,
    MondoSourceConfig,
    OmimSourceConfig,
    OrphanetSourceConfig,
    SpliceAiSourceConfig,
    TopMedBravoSourceConfig,
    UcscSimpleRepeatSourceConfig,
)
from opendatalake.lib.domain.source_configs.clingen import EREPO_FILE, land_allele_registry_clinvar

if TYPE_CHECKING:
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

_VCF_LABEL = "vcf"
_TBI_LABEL = "tbi"
_OBO_LABEL = "obo"
_TSV_LABEL = "tsv"
_CSV_LABEL = "csv"
_XML_LABEL = "xml"
_VARIANT_LABEL = "variant"
_GFF3_LABEL = "gff3"

_DBNSFP_MEMBER_PATTERN = "*_variant.chr*.gz"


def _one_thousand_genomes_vcf_url(version: str) -> str:
    return (
        f"https://ftp.1000genomes.ebi.ac.uk/vol1/ftp/release/{version}/"
        f"ALL.wgs.phase3_shapeit2_mvncall_integrated_v5c.{version}.sites.vcf.gz"
    )


# As indicated by the underscore prefix, this enum is intended for internal use within this module only.
# In the future, we may switch to a configuration-based mechanism instead of using an enum.
class _Source(Enum):
    # The version is the 1000 Genomes FTP release directory. Only the phase 3 release (20130502) is supported:
    # the file name is that release's own, so another release would need its own URL, not just a version.
    OneThousandGenomes = SourceConfig(
        short_name="1000_Genomes",
        display_name="1000 Genomes Project",
        website="https://www.internationalgenome.org/home",
        download_configs=[
            DownloadConfig(
                download_url=_one_thousand_genomes_vcf_url,
                md5_present=False,
                label=_VCF_LABEL,
                use_stream_upload=True,
            ),
            DownloadConfig(
                download_url=lambda version: f"{_one_thousand_genomes_vcf_url(version)}.tbi",
                md5_present=False,
                label=_TBI_LABEL,
            ),
        ],
        update_mode=UpdateMode.MANUAL,
        import_config=ImportConfig(spark_command="1000genomes"),
        supported_versions=("20130502",),
    )
    # The version is read from the VCF. hgvs4variation is weekly and not archived: it is always the current file.
    CLINVAR = ClinvarSourceConfig(
        short_name="clinvar",
        display_name="NCBI Clinvar",
        website="https://www.ncbi.nlm.nih.gov/clinvar/",
        download_configs=[
            DownloadConfig(
                download_url="https://ftp.ncbi.nlm.nih.gov/pub/clinvar/vcf_GRCh38/clinvar.vcf.gz",
                md5_present=True,
                label=_VCF_LABEL,
            ),
            DownloadConfig(
                download_url="https://ftp.ncbi.nlm.nih.gov/pub/clinvar/tab_delimited/hgvs4variation.txt.gz",
                md5_present=True,
                label="hgvs",
            ),
        ],
        update_mode=UpdateMode.AUTO,
        import_config=ImportConfig(spark_command="clinvar"),
    )
    CLINVAR_RCV = ClinvarRcvSourceConfig(
        short_name="clinvar_rcv",
        display_name="NCBI ClinVar RCV",
        website="https://www.ncbi.nlm.nih.gov/clinvar/",
        listing_url="https://ftp.ncbi.nlm.nih.gov/pub/clinvar/xml/RCV_release/",
        download_configs=[
            DownloadConfig(
                download_url=lambda version: (
                    f"https://ftp.ncbi.nlm.nih.gov/pub/clinvar/xml/RCV_release/ClinVarRCVRelease_{version}.xml.gz"
                ),
                md5_present=True,
                label=_XML_LABEL,
                use_stream_upload=True,
            )
        ],
        update_mode=UpdateMode.AUTO,
        import_config=ImportConfig(
            spark_command="clinvar_rcv",
            spark_conf={
                "spark.dynamicAllocation.maxExecutors": "8",
                "spark.emr-serverless.executor.disk.type": "shuffle_optimized",
                "spark.emr-serverless.executor.disk": "60G",
            },
            waiter_max_attempts=960,  # ~16h
        ),
    )
    DBSNP = DBSNPSourceConfig(
        short_name="dbsnp",
        display_name="NCBI dbSNP",
        website="https://www.ncbi.nlm.nih.gov/snp/",
        listing_url="https://ftp.ncbi.nih.gov/snp/latest_release/VCF/",
        download_configs=[
            DownloadConfig(
                download_url=lambda version: f"https://ftp.ncbi.nih.gov/snp/latest_release/VCF/{version}.gz",
                md5_present=True,
                label=_VCF_LABEL,
                use_stream_upload=True,
            ),
            DownloadConfig(
                download_url=lambda version: f"https://ftp.ncbi.nih.gov/snp/latest_release/VCF/{version}.gz.tbi",
                md5_present=True,
                label=_TBI_LABEL,
            ),
        ],
        update_mode=UpdateMode.AUTO,
        import_config=ImportConfig(
            spark_command="dbsnp",
            spark_conf={
                "spark.dynamicAllocation.maxExecutors": "16",
                "spark.emr-serverless.executor.disk.type": "shuffle_optimized",
                "spark.emr-serverless.executor.disk": "60G",
            },
            waiter_max_attempts=960,  # ~16h
        ),
    )

    GNOMAD_JOINT = GnomadJointSourceConfig()

    GNOMAD_CNV = GnomadCnvSourceConfig()

    GNOMAD_SV = GnomadSVSourceConfig()

    GNOMAD_CONSTRAINT = GnomadConstraintSourceConfig()

    MONDO = MondoSourceConfig(
        short_name="mondo",
        display_name="Mondo Disease Ontology",
        website="https://mondo.monarchinitiative.org/",
        latest_release_url="https://github.com/monarch-initiative/mondo/releases/latest",
        download_configs=[
            DownloadConfig(
                download_url=lambda version: (
                    f"https://github.com/monarch-initiative/mondo/releases/download/{version}/mondo-base.obo"
                ),
                label=_OBO_LABEL,
            )
        ],
        update_mode=UpdateMode.AUTO,
        import_config=ImportConfig(spark_command="mondo"),
    )

    # The translations repository has no release: the French file is the one on `main` on the download day.
    HPO_TERMS = HpoSourceConfig(
        short_name="hpo_terms",
        display_name="Human Phenotype Ontology (Terms)",
        website="https://hpo.jax.org/",
        latest_release_url="https://github.com/obophenotype/human-phenotype-ontology/releases/latest",
        download_configs=[
            DownloadConfig(
                download_url=lambda version: (
                    f"https://github.com/obophenotype/human-phenotype-ontology/releases/download/{version}/hp.obo"
                ),
                label=_OBO_LABEL,
            ),
            DownloadConfig(
                download_url=(
                    "https://raw.githubusercontent.com/obophenotype/hpo-translations/main/babelon/hp-fr.babelon.tsv"
                ),
                label="fr-tsv",
            ),
        ],
        update_mode=UpdateMode.AUTO,
        import_config=ImportConfig(spark_command="hpo_terms"),
    )

    HPO_GENES = HpoSourceConfig(
        short_name="hpo_genes",
        display_name="Human Phenotype Ontology (Genes)",
        website="https://hpo.jax.org/",
        latest_release_url="https://github.com/obophenotype/human-phenotype-ontology/releases/latest",
        download_configs=[
            DownloadConfig(
                download_url=lambda version: (
                    "https://github.com/obophenotype/human-phenotype-ontology/releases/download/"
                    f"{version}/genes_to_phenotype.txt"
                ),
                label=_TSV_LABEL,
            )
        ],
        update_mode=UpdateMode.AUTO,
        import_config=ImportConfig(spark_command="hpo_genes"),
    )

    DDD = DDDSourceConfig(
        short_name="ddd",
        display_name="Gene2Phenotype",
        website="https://www.ebi.ac.uk/gene2phenotype/",
        listing_url="https://ftp.ebi.ac.uk/pub/databases/gene2phenotype/G2P_data_downloads/",
        download_configs=[
            DownloadConfig(
                download_url=lambda version: (
                    f"https://ftp.ebi.ac.uk/pub/databases/gene2phenotype/G2P_data_downloads/"
                    f"{version}/DDG2P_{version.replace('_', '-')}.csv.gz"
                ),
                name="DDG2P.csv.gz",
                md5_present=True,
                label=_CSV_LABEL,
            )
        ],
        update_mode=UpdateMode.AUTO,
        import_config=ImportConfig(spark_command="ddd"),
    )

    # The version is the date of the latest monthly archive; the file name in S3 stays fixed. `withdrawn.txt` is
    # cumulative and has no archive for every date, so it is always the live file.
    HGNC = HgncSourceConfig(
        short_name="hgnc",
        display_name="HGNC",
        website="https://www.genenames.org/",
        listing_url=(
            "https://storage.googleapis.com/storage/v1/b/public-download-files/o"
            "?prefix=hgnc/archive/archive/monthly/tsv/hgnc_complete_set_&fields=items(name),nextPageToken"
        ),
        download_configs=[
            DownloadConfig(
                download_url=lambda version: (
                    "https://storage.googleapis.com/public-download-files/hgnc/archive/archive/monthly/tsv/"
                    f"hgnc_complete_set_{version}.txt"
                ),
                name="hgnc_complete_set.txt",
                label="complete-set",
                keep_history=True,
            ),
            DownloadConfig(
                download_url="https://storage.googleapis.com/public-download-files/hgnc/tsv/tsv/withdrawn.txt",
                name="withdrawn.txt",
                label="withdrawn",
            ),
        ],
        update_mode=UpdateMode.AUTO,
        import_config=ImportConfig(spark_command="hgnc"),
        # The oldest monthly archive: migrated data can carry gene ids older than the VEP cache.
        history_start="2021-03-01",
    )

    SPLICEAI = SpliceAiSourceConfig()

    TOPMED_BRAVO = TopMedBravoSourceConfig()

    DBNSFP = SourceConfig(
        short_name="dbnsfp",
        display_name="dbNSFP",
        website="https://www.dbnsfp.org/",
        download_configs=[
            DownloadConfig(
                url_from_param=True,
                use_stream_unzip=True,
                member_pattern=_DBNSFP_MEMBER_PATTERN,
                label=_VARIANT_LABEL,
            )
        ],
        update_mode=UpdateMode.MANUAL,
        import_config=ImportConfig(
            spark_command="dbnsfp",
            spark_conf={
                "spark.dynamicAllocation.maxExecutors": "16",
                "spark.dynamicAllocation.initialExecutors": "5",
                "spark.executor.cores": "4",
                "spark.executor.memory": "16g",
                "spark.executor.memoryOverhead": "2g",
                "spark.emr-serverless.executor.disk.type": "shuffle_optimized",
                "spark.emr-serverless.executor.disk": "100G",
                "spark.sql.adaptive.enabled": "true",
                "spark.sql.adaptive.coalescePartitions.enabled": "true",
            },
            waiter_max_attempts=960,  # ~16h
        ),
    )

    # The `version` param is the Ensembl release number (e.g. `114`): it selects the FTP release and becomes
    # the published branch of the five ensembl_* tables, which the single `ensembl` Spark command builds.
    ENSEMBL = SourceConfig(
        short_name="ensembl",
        display_name="Ensembl",
        website="https://www.ensembl.org/",
        download_configs=[
            DownloadConfig(
                download_url=lambda version: (
                    f"https://ftp.ensembl.org/pub/release-{version}/gff3/homo_sapiens/Homo_sapiens.GRCh38.{version}.gff3.gz"
                ),
                md5_present=False,
                label=_GFF3_LABEL,
            )
        ],
        update_mode=UpdateMode.MANUAL,
        import_config=ImportConfig(spark_command="ensembl"),
    )

    # Each MANE release is built on one Ensembl release (1.4 on 114) and only joins that release's transcripts,
    # so only the release matching the Ensembl release the variants are annotated with is offered.
    MANE = SourceConfig(
        short_name="mane",
        display_name="NCBI MANE",
        website="https://www.ncbi.nlm.nih.gov/refseq/MANE/",
        download_configs=[
            DownloadConfig(
                download_url=lambda version: (
                    f"https://ftp.ncbi.nlm.nih.gov/refseq/MANE/MANE_human/release_{version}/"
                    f"MANE.GRCh38.v{version}.summary.txt.gz"
                ),
                md5_present=False,
                label=_TSV_LABEL,
            )
        ],
        update_mode=UpdateMode.MANUAL,
        import_config=ImportConfig(spark_command="mane"),
        supported_versions=("1.4",),
    )

    OMIM = OmimSourceConfig()

    ORPHANET = OrphanetSourceConfig(
        short_name="orphanet",
        display_name="Orphanet",
        website="https://www.orphadata.com/",
        download_configs=[
            DownloadConfig(
                download_url="https://www.orphadata.com/data/xml/en_product6.xml",  # gene-disorder associations
                name="en_product6.xml",
                label=_XML_LABEL,
            ),
            DownloadConfig(
                download_url="https://www.orphadata.com/data/xml/en_product9_ages.xml",  # disorder ages/inheritance
                name="en_product9_ages.xml",
                label=_XML_LABEL,
            ),
        ],
        update_mode=UpdateMode.AUTO,
        import_config=ImportConfig(spark_command="orphanet"),
    )

    # ClinGen regenerates both lists daily and keeps no archive: the version is the date in the gene list header.
    CLINGEN_DOSAGE = ClingenDosageSourceConfig(
        short_name="clingen_dosage",
        display_name="ClinGen Dosage Sensitivity",
        website="https://search.clinicalgenome.org/kb/gene-dosage",
        download_configs=[
            DownloadConfig(
                download_url="https://ftp.clinicalgenome.org/ClinGen_gene_curation_list_GRCh38.tsv",
                name="ClinGen_gene_curation_list_GRCh38.tsv",
                label="gene",
            ),
            DownloadConfig(
                download_url="https://ftp.clinicalgenome.org/ClinGen_region_curation_list_GRCh38.tsv",
                name="ClinGen_region_curation_list_GRCh38.tsv",
                label="region",
            ),
        ],
        update_mode=UpdateMode.AUTO,
        import_config=ImportConfig(spark_command="clingen_dosage"),
    )

    # The file is generated on each request: the version is the date on its FILE CREATED line.
    CLINGEN_GENE_VALIDITY = ClingenGeneValiditySourceConfig(
        short_name="clingen_gene_validity",
        display_name="ClinGen Gene-Disease Validity",
        website="https://search.clinicalgenome.org/kb/gene-validity",
        download_configs=[
            DownloadConfig(
                download_url="https://search.clinicalgenome.org/kb/gene-validity/download",
                name="gene-validity.csv",
                label=_CSV_LABEL,
            ),
        ],
        update_mode=UpdateMode.AUTO,
        import_config=ImportConfig(spark_command="clingen_gene_validity"),
    )

    # The export carries no version: the version is the discovery date. The rows without a ClinVar Variation ID get
    # one from the ClinGen Allele Registry, landed beside the export.
    CLINGEN_EREPO = ClingenErepoSourceConfig(
        short_name="clingen_erepo",
        display_name="ClinGen Evidence Repository",
        website="https://erepo.clinicalgenome.org/evrepo/",
        download_configs=[
            DownloadConfig(
                download_url=(
                    "https://erepo.clinicalgenome.org/evrepo/api/classifications/all?matchMode=exact&format=tabbed"
                ),
                name=EREPO_FILE,
                label=_TSV_LABEL,
            ),
        ],
        update_mode=UpdateMode.AUTO,
        import_config=ImportConfig(spark_command="clingen_erepo"),
        post_download=land_allele_registry_clinvar,
    )

    # UCSC keeps no dated copy of a database dump: the version is the file's Last-Modified date.
    UCSC_SIMPLE_REPEAT = UcscSimpleRepeatSourceConfig(
        short_name="ucsc_simple_repeat",
        display_name="UCSC Simple Repeats",
        website="https://genome.ucsc.edu/cgi-bin/hgTrackUi?db=hg38&g=simpleRepeat",
        download_configs=[
            DownloadConfig(
                download_url="https://hgdownload.soe.ucsc.edu/goldenPath/hg38/database/simpleRepeat.txt.gz",
                name="simpleRepeat.txt.gz",
                label="txt",
            ),
        ],
        update_mode=UpdateMode.AUTO,
        import_config=ImportConfig(spark_command="ucsc_simple_repeat"),
    )


###########################################################
# Use the functions below to access source configuration. #
###########################################################


def _normalize_source_id(source: str) -> str:
    return source.lower()


_SOURCE_BY_ID: dict[str, _Source] = {_normalize_source_id(member.value.short_name): member for member in _Source}
assert len(_SOURCE_BY_ID) == len(_Source), "source ids are not unique after normalization"


def _get_source(source: str) -> _Source:
    return _SOURCE_BY_ID[_normalize_source_id(source)]


def get_download_configs(source: str) -> list[DownloadConfig]:
    return _get_source(source).value.download_configs


def requires_download_url(source: str) -> bool:
    return any(c.url_from_param for c in get_download_configs(source))


def requires_headers_param(source: str) -> bool:
    return any(c.set_headers is not None for c in get_download_configs(source))


def get_download_config_at_index(source: str, index: int) -> DownloadConfig:
    download_configs = get_download_configs(source)
    if not 0 <= index < len(download_configs):
        raise IndexError(
            f"Download config index {index} invalid for '{source}' (allowed: 0–{len(download_configs) - 1})"
        )
    return download_configs[index]


def get_display_name(source: str) -> str:
    return _get_source(source).value.display_name


def get_import_config(source: str) -> ImportConfig:
    source_enum = _get_source(source)
    import_config = source_enum.value.import_config
    if import_config is None:
        raise ValueError(f"Source '{source}' has no import_config; declare one in sources.py to import it.")
    return import_config


def get_auto_update_source_ids() -> list[str]:
    return [_normalize_source_id(s.value.short_name) for s in _Source if s.value.update_mode == UpdateMode.AUTO]


def get_all_source_ids() -> list[str]:
    return [_normalize_source_id(s.value.short_name) for s in _Source]


def is_auto_update(source: str) -> bool:
    return _get_source(source).value.update_mode == UpdateMode.AUTO


def get_update_mode(source: str) -> str:
    return _get_source(source).value.update_mode.value


def get_latest_version(source: str) -> str:
    return _get_source(source).value.get_latest_version()


def tracks_history(source: str) -> bool:
    return _get_source(source).value.history_start is not None


def get_history_versions(source: str, before: str, start: str | None = None) -> list[str]:
    """Versions of a history source from `start` (default: its `history_start`) up to `before`, excluded."""
    config = _get_source(source).value
    if config.history_start is None:
        raise ValueError(f"Source '{source}' keeps no history; declare history_start in sources.py.")
    first = start or config.history_start
    return [v for v in config.list_versions() if first <= v < before]


def get_post_download(source: str) -> "Callable[[S3Hook, str, str], None] | None":
    """The step that lands files derived from a version's landed files, before its download is finalized."""
    return _get_source(source).value.post_download


def get_supported_versions(source: str) -> tuple[str, ...] | None:
    """The only versions the source can be processed at, oldest first; None when any version is accepted."""
    return _get_source(source).value.supported_versions
