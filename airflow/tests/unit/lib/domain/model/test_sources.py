from unittest.mock import Mock, patch

import pytest

from opendatalake.lib.domain.landed import landed_file_key
from opendatalake.lib.domain.model.config import DownloadConfig, SourceConfig, UpdateMode
from opendatalake.lib.domain.model.sources import (
    _get_source,
    get_all_source_ids,
    get_auto_update_source_ids,
    get_display_name,
    get_download_config_at_index,
    get_download_configs,
    get_history_versions,
    get_import_config,
    get_latest_version,
    get_post_download,
    get_supported_versions,
    get_update_mode,
    is_auto_update,
    requires_download_url,
    requires_headers_param,
    tracks_history,
)
from opendatalake.lib.domain.source_configs.clingen import land_allele_registry_clinvar


def test_dbnsfp_is_manual_url_source():
    assert get_update_mode("dbnsfp") == "manual"
    assert is_auto_update("dbnsfp") is False
    assert requires_download_url("dbnsfp") is True
    # fixed-URL sources do not take a runtime URL
    assert requires_download_url("clinvar") is False


def test_dbnsfp_download_config_stream_unzips_variant_members():
    (conf,) = get_download_configs("dbnsfp")
    assert conf.url_from_param is True
    assert conf.use_stream_unzip is True
    assert conf.download_url is None
    assert conf.member_pattern == "*_variant.chr*.gz"


def test_dbnsfp_import_config():
    import_config = get_import_config("dbnsfp")
    assert import_config.spark_command == "dbnsfp"
    assert import_config.waiter_max_attempts == 960
    assert import_config.spark_conf == {
        "spark.dynamicAllocation.maxExecutors": "16",
        "spark.dynamicAllocation.initialExecutors": "5",
        "spark.executor.cores": "4",
        "spark.executor.memory": "16g",
        "spark.executor.memoryOverhead": "2g",
        "spark.emr-serverless.executor.disk.type": "shuffle_optimized",
        "spark.emr-serverless.executor.disk": "100G",
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
    }


def test_orphanet_is_auto_source():
    assert get_update_mode("orphanet") == "auto"
    assert is_auto_update("orphanet") is True
    assert requires_download_url("orphanet") is False
    assert "orphanet" in get_auto_update_source_ids()


def test_orphanet_download_configs_are_two_fixed_url_xml_files():
    configs = get_download_configs("orphanet")
    assert [c.name for c in configs] == ["en_product6.xml", "en_product9_ages.xml"]
    assert all(c.url_from_param is False for c in configs)
    assert configs[0].get_url("") == "https://www.orphadata.com/data/xml/en_product6.xml"
    assert configs[1].get_url("") == "https://www.orphadata.com/data/xml/en_product9_ages.xml"


def test_orphanet_import_config():
    assert get_import_config("orphanet").spark_command == "orphanet"


def test_clingen_dosage_is_auto_source():
    assert is_auto_update("clingen_dosage") is True
    assert requires_download_url("clingen_dosage") is False
    assert get_import_config("clingen_dosage").spark_command == "clingen_dosage"


def test_clingen_dosage_download_configs_are_the_two_grch38_lists():
    gene, region = get_download_configs("clingen_dosage")
    assert gene.get_url("") == "https://ftp.clinicalgenome.org/ClinGen_gene_curation_list_GRCh38.tsv"
    assert region.get_url("") == "https://ftp.clinicalgenome.org/ClinGen_region_curation_list_GRCh38.tsv"
    assert (gene.name, region.name) == (
        "ClinGen_gene_curation_list_GRCh38.tsv",
        "ClinGen_region_curation_list_GRCh38.tsv",
    )


def test_clingen_gene_validity_is_auto_source():
    assert is_auto_update("clingen_gene_validity") is True
    assert requires_download_url("clingen_gene_validity") is False
    assert get_import_config("clingen_gene_validity").spark_command == "clingen_gene_validity"
    assert get_post_download("clingen_gene_validity") is None


def test_clingen_gene_validity_downloads_the_csv_under_its_own_name():
    (download,) = get_download_configs("clingen_gene_validity")
    assert download.get_url("") == "https://search.clinicalgenome.org/kb/gene-validity/download"
    assert download.name == "gene-validity.csv"


def test_clingen_erepo_is_auto_source_with_the_allele_registry_step():
    assert is_auto_update("clingen_erepo") is True
    assert requires_download_url("clingen_erepo") is False
    assert get_import_config("clingen_erepo").spark_command == "clingen_erepo"
    assert get_post_download("clingen_erepo") is land_allele_registry_clinvar


def test_clingen_erepo_downloads_the_tabbed_export_under_its_own_name():
    (download,) = get_download_configs("clingen_erepo")
    assert download.get_url("") == (
        "https://erepo.clinicalgenome.org/evrepo/api/classifications/all?matchMode=exact&format=tabbed"
    )
    assert download.name == "erepo.tsv"


def test_other_sources_have_no_post_download_step():
    assert get_post_download("clinvar") is None


def test_ucsc_simple_repeat_is_auto_source():
    assert is_auto_update("ucsc_simple_repeat") is True
    assert requires_download_url("ucsc_simple_repeat") is False
    assert get_import_config("ucsc_simple_repeat").spark_command == "ucsc_simple_repeat"


def test_ucsc_simple_repeat_downloads_the_hg38_dump_under_its_own_name():
    (download,) = get_download_configs("ucsc_simple_repeat")
    assert download.get_url("") == "https://hgdownload.soe.ucsc.edu/goldenPath/hg38/database/simpleRepeat.txt.gz"
    assert download.name == "simpleRepeat.txt.gz"


def test_ddd_is_auto_source():
    assert get_update_mode("ddd") == "auto"
    assert is_auto_update("ddd") is True
    assert requires_download_url("ddd") is False
    assert "ddd" in get_auto_update_source_ids()


def test_ddd_download_config():
    (conf,) = get_download_configs("ddd")
    assert conf.md5_present is True
    assert conf.name == "DDG2P.csv.gz"
    assert conf.get_url("2026_07_28") == (
        "https://ftp.ebi.ac.uk/pub/databases/gene2phenotype/G2P_data_downloads/2026_07_28/DDG2P_2026-07-28.csv.gz"
    )


def test_ddd_import_config():
    assert get_import_config("ddd").spark_command == "ddd"


def test_hgnc_is_auto_source():
    assert get_update_mode("hgnc") == "auto"
    assert is_auto_update("hgnc") is True
    assert requires_download_url("hgnc") is False
    assert "hgnc" in get_auto_update_source_ids()


def test_hgnc_download_configs():
    complete_set, withdrawn = get_download_configs("hgnc")
    assert (complete_set.label, withdrawn.label) == ("complete-set", "withdrawn")
    assert complete_set.name == "hgnc_complete_set.txt"
    assert complete_set.get_url("2026-12-04") == (
        "https://storage.googleapis.com/public-download-files/hgnc/archive/archive/monthly/tsv/"
        "hgnc_complete_set_2026-12-04.txt"
    )
    # live cumulative file: same URL whatever the version
    assert withdrawn.name == "withdrawn.txt"
    assert withdrawn.get_url("2026-12-04") == withdrawn.get_url("2025-05-06")
    assert withdrawn.get_url("2026-12-04") == (
        "https://storage.googleapis.com/public-download-files/hgnc/tsv/tsv/withdrawn.txt"
    )


def test_hgnc_import_config():
    assert get_import_config("hgnc").spark_command == "hgnc"


def test_hpo_terms_download_configs():
    obo, fr = get_download_configs("hpo_terms")
    assert (obo.label, fr.label) == ("obo", "fr-tsv")
    # Spark reads the French file at hpo_terms/{{VERSION}}/hp-fr.babelon.tsv
    assert landed_file_key("hpo_terms", "v2026-12-09", fr) == "raw/landing/hpo_terms/v2026-12-09/hp-fr.babelon.tsv"
    assert fr.get_url("v2026-12-09") == (
        "https://raw.githubusercontent.com/obophenotype/hpo-translations/main/babelon/hp-fr.babelon.tsv"
    )


def test_topmed_bravo_requires_headers_param():
    assert requires_headers_param("topmed_bravo") is True
    assert requires_headers_param("clinvar") is False


def test_omim_is_manual_source():
    assert get_update_mode("omim") == "manual"
    assert is_auto_update("omim") is False
    assert requires_download_url("omim") is False


def test_omim_download_config_declares_the_key_secret():
    (conf,) = get_download_configs("omim")
    assert conf.name == "genemap2.txt"
    # the plaintext key env var is the secret to redact; the ARN env var only names its Secrets Manager
    # ARN (not itself secret) and is forwarded to ECS so the container can self-resolve it
    assert conf.secret_env_vars == ("OPENDATALAKE_OMIM_DOWNLOAD_KEY",)
    assert conf.secret_arn_env_vars == ("OPENDATALAKE_OMIM_DOWNLOAD_KEY_ARN",)


def test_omim_import_config():
    assert get_import_config("omim").spark_command == "omim"


def test_ensembl_is_manual_source():
    assert get_update_mode("ensembl") == "manual"
    assert is_auto_update("ensembl") is False
    assert requires_download_url("ensembl") is False
    assert requires_headers_param("ensembl") is False


def test_ensembl_download_url_is_built_from_the_release():
    (conf,) = get_download_configs("ensembl")
    assert (
        conf.get_url("114")
        == "https://ftp.ensembl.org/pub/release-114/gff3/homo_sapiens/Homo_sapiens.GRCh38.114.gff3.gz"
    )
    assert conf.md5_present is False


def test_ensembl_import_config():
    assert get_import_config("ensembl").spark_command == "ensembl"


def test_mane_is_manual_source():
    assert get_update_mode("mane") == "manual"
    assert is_auto_update("mane") is False
    assert requires_download_url("mane") is False
    assert requires_headers_param("mane") is False


def test_mane_download_url_is_built_from_the_release():
    (conf,) = get_download_configs("mane")
    assert (
        conf.get_url("1.4")
        == "https://ftp.ncbi.nlm.nih.gov/refseq/MANE/MANE_human/release_1.4/MANE.GRCh38.v1.4.summary.txt.gz"
    )
    assert conf.md5_present is False


def test_mane_import_config():
    assert get_import_config("mane").spark_command == "mane"


def test_get_download_configs_with_string_lowercase():
    configs = get_download_configs("clinvar")
    assert isinstance(configs, list)
    assert configs
    assert configs[0].download_url == "https://ftp.ncbi.nlm.nih.gov/pub/clinvar/vcf_GRCh38/clinvar.vcf.gz"


def test_clinvar_downloads_hgvs4variation_with_the_vcf():
    _, hgvs = get_download_configs("clinvar")
    assert hgvs.get_url("20261215") == ("https://ftp.ncbi.nlm.nih.gov/pub/clinvar/tab_delimited/hgvs4variation.txt.gz")
    assert hgvs.md5_present is True


def test_get_download_configs_with_string_uppercase():
    configs = get_download_configs("CLINVAR")
    assert isinstance(configs, list)
    assert configs
    assert configs[0].download_url == "https://ftp.ncbi.nlm.nih.gov/pub/clinvar/vcf_GRCh38/clinvar.vcf.gz"


def test_get_download_configs_invalid_string():
    with pytest.raises(KeyError):
        get_download_configs("not_a_source")


def test_get_auto_update_source_ids():
    result = get_auto_update_source_ids()
    assert result
    for identifier in result:
        assert identifier.lower() == identifier
        assert not identifier.startswith("_")
        assert _get_source(identifier).value.update_mode == UpdateMode.AUTO


def test_source_id_derived_from_short_name():
    assert get_display_name("1000_genomes") == "1000 Genomes Project"
    assert "1000_genomes" not in get_auto_update_source_ids()


def test_get_all_source_ids_includes_manual():
    ids = get_all_source_ids()
    assert "1000_genomes" in ids
    assert set(get_auto_update_source_ids()).issubset(set(ids))
    assert len(ids) == len(set(ids)), "source ids must be unique"


def test_is_auto_update():
    assert is_auto_update("clinvar") is True
    assert is_auto_update("1000_genomes") is False


def test_get_update_mode():
    assert get_update_mode("clinvar") == "auto"
    assert get_update_mode("1000_genomes") == "manual"
    assert get_update_mode("gnomad_joint") == "manual"


def test_reverse_lookup_is_case_insensitive():
    for alias in ("1000_genomes", "1000_GENOMES"):
        assert get_display_name(alias) == "1000 Genomes Project"


def test_get_latest_version():
    mock_response = Mock()
    mock_response.text = "sometext clinvar_20240327.vcf"
    with patch("opendatalake.lib.domain.source_configs.clinvar.http_get", return_value=mock_response):
        assert get_latest_version("clinvar") == "20240327"
        assert get_latest_version("Clinvar") == "20240327"


def test_get_download_config_at_index_valid():
    config = get_download_config_at_index("clinvar", 0)
    assert isinstance(config, DownloadConfig)
    assert config.label == "vcf"


def test_get_download_config_at_index_invalid():
    # Assuming 'clinvar' is a valid source and has two configs (indexes 0 and 1)
    with pytest.raises(IndexError) as exc:
        get_download_config_at_index("clinvar", 2)
    assert "invalid for 'clinvar'" in str(exc.value)

    with pytest.raises(IndexError) as exc:
        get_download_config_at_index("clinvar", -1)
    assert "invalid for 'clinvar'" in str(exc.value)


def test_get_download_config_at_index_invalid_source():
    with pytest.raises(KeyError):
        get_download_config_at_index("not_a_source", 0)


def test_pinned_sources_declare_their_supported_versions():
    assert get_supported_versions("gnomad_joint") == ("4.1",)
    assert get_supported_versions("gnomad_cnv") == ("4.1",)
    assert get_supported_versions("gnomad_sv") == ("4.1",)
    assert get_supported_versions("gnomad_constraint") == ("4.1.2",)
    assert get_supported_versions("1000_genomes") == ("20130502",)
    assert get_latest_version("1000_genomes") == "20130502"
    assert get_supported_versions("mane") == ("1.4",)
    assert get_latest_version("mane") == "1.4"


def test_discovered_and_open_sources_accept_any_version():
    for source in ("clinvar", "dbsnp", "ensembl", "dbnsfp", "topmed_bravo"):
        assert get_supported_versions(source) is None, source


def test_1000_genomes_url_follows_the_version():
    vcf, tbi = get_download_configs("1000_genomes")
    root = "https://ftp.1000genomes.ebi.ac.uk/vol1/ftp/release/20130502"
    assert vcf.get_url("20130502") == f"{root}/ALL.wgs.phase3_shapeit2_mvncall_integrated_v5c.20130502.sites.vcf.gz"
    assert tbi.get_url("20130502") == vcf.get_url("20130502") + ".tbi"


_HGNC_LIST_VERSIONS = "opendatalake.lib.domain.source_configs.hgnc.HgncSourceConfig.list_versions"
_HGNC_VERSIONS = ["2021-02-01", "2021-03-01", "2021-04-01", "2021-05-01"]


def test_only_hgnc_tracks_history():
    assert [s for s in get_all_source_ids() if tracks_history(s)] == ["hgnc"]


def test_get_history_versions_runs_from_the_source_start_to_the_version_excluded():
    with patch(_HGNC_LIST_VERSIONS, return_value=_HGNC_VERSIONS):
        assert get_history_versions("hgnc", before="2021-05-01") == ["2021-03-01", "2021-04-01"]


def test_get_history_versions_honours_an_explicit_start():
    with patch(_HGNC_LIST_VERSIONS, return_value=_HGNC_VERSIONS):
        assert get_history_versions("hgnc", before="2021-05-01", start="2021-01-01") == _HGNC_VERSIONS[:3]
        assert get_history_versions("hgnc", before="2021-05-01", start="2021-06-01") == []


def test_get_history_versions_rejects_a_source_without_history():
    with pytest.raises(ValueError, match="keeps no history"):
        get_history_versions("clinvar", before="20260101")


def test_hgnc_keeps_history_of_the_complete_set_only():
    hgnc = _get_source("hgnc").value
    assert hgnc.history_start == "2021-03-01"
    assert [c.name for c in hgnc.download_configs if c.keep_history] == ["hgnc_complete_set.txt"]


def test_history_start_needs_a_keep_history_download_config():
    with pytest.raises(ValueError, match="history_start needs a download config with keep_history"):
        SourceConfig(
            short_name="x",
            display_name="X",
            website="https://example.org",
            download_configs=[DownloadConfig(download_url="https://example.org/file.txt")],
            history_start="2025-01-01",
        )
