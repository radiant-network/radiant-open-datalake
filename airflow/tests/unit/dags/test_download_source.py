from unittest.mock import MagicMock, patch

import pytest
from airflow.exceptions import AirflowException

# Airflow 3.3 DAGs hold the Task SDK timetables, not the airflow.timetables (core) classes.
from airflow.sdk.definitions.timetables.assets import AssetTriggeredTimetable
from airflow.sdk.definitions.timetables.simple import NullTimetable

from opendatalake.dags.download_source import (
    _parse_headers_param,
    direct_upload,
    download_history,
    post_download,
    stream_unzip_download,
)
from opendatalake.lib import config


def test_dag_loads_without_errors(dag_bag):
    dag = dag_bag.get_dag(dag_id="opendatalake-download-clinvar")
    assert dag is not None
    assert not dag_bag.import_errors
    assert dag.tags == {"opendatalake", "opendatalake_download", "opendatalake_clinvar", "opendatalake_auto"}


def test_auto_source_download_dag_is_asset_scheduled_with_version_param(dag_bag):
    dag = dag_bag.get_dag(dag_id="opendatalake-download-clinvar")
    assert isinstance(dag.timetable, AssetTriggeredTimetable)
    assert "version" in dag.params
    assert "opendatalake_auto" in dag.tags


def test_manual_source_download_dag_is_trigger_only(dag_bag):
    dag = dag_bag.get_dag(dag_id="opendatalake-download-1000_genomes")
    assert dag is not None
    assert not dag_bag.import_errors
    assert isinstance(dag.timetable, NullTimetable)
    assert "version" in dag.params
    assert "opendatalake_manual" in dag.tags


def test_dag_has_expected_tasks(dag_bag):
    dag = dag_bag.get_dag(dag_id="opendatalake-download-clinvar")
    expected_tasks = [
        "get_version",
        "get_prefix",
        "download_files.1_local_upload_vcf",
        "download_files.2_local_upload_hgvs",
        "finalize_download",
    ]
    assert expected_tasks == dag.task_ids


def test_manual_url_source_download_dag_stream_unzips(dag_bag):
    dag = dag_bag.get_dag(dag_id="opendatalake-download-dbnsfp")
    assert dag is not None
    assert not dag_bag.import_errors
    # Manual source: no schedule, triggered by hand with a pasted URL.
    assert isinstance(dag.timetable, NullTimetable)
    assert "version" in dag.params
    assert "download_url" in dag.params
    assert "opendatalake_manual" in dag.tags
    assert "download_files.1_stream_unzip_variant" in dag.task_ids


def test_fixed_url_source_download_dag_has_no_download_url_param(dag_bag):
    dag = dag_bag.get_dag(dag_id="opendatalake-download-clinvar")
    assert "download_url" not in dag.params


def test_topmed_bravo_download_dag_has_headers_param(dag_bag):
    dag = dag_bag.get_dag(dag_id="opendatalake-download-topmed_bravo")
    assert dag is not None
    assert not dag_bag.import_errors
    assert isinstance(dag.timetable, NullTimetable)
    assert "headers" in dag.params


def test_fixed_url_source_download_dag_has_no_headers_param(dag_bag):
    dag = dag_bag.get_dag(dag_id="opendatalake-download-clinvar")
    assert "headers" not in dag.params


def test_direct_upload_applies_headers_from_param_when_required():
    source = "topmed_bravo"
    prefix = "raw/topmed_bravo/freeze8"
    version = "freeze8"
    download_index = 0

    fake_download_conf = MagicMock()
    fake_downloader = MagicMock()
    with (
        patch("opendatalake.dags.download_source.get_download_config_at_index", return_value=fake_download_conf),
        patch("opendatalake.dags.download_source.S3Downloader", return_value=fake_downloader),
    ):
        direct_upload.function(source, prefix, version, download_index, params={"headers": "Cookie=session-cookie"})

        fake_download_conf.set_headers.assert_called_once_with({"Cookie": "session-cookie"})
        fake_downloader.direct_upload.assert_called_once()


def test_parse_headers_param_splits_name_value_lines():
    assert _parse_headers_param(None) == {}
    assert _parse_headers_param("") == {}
    assert _parse_headers_param("Cookie=session=abc123") == {"Cookie": "session=abc123"}
    assert _parse_headers_param("Cookie=ck\nX-Api-Key=xyz\n") == {"Cookie": "ck", "X-Api-Key": "xyz"}


def test_parse_headers_param_rejects_line_without_equals():
    with pytest.raises(AirflowException, match="Invalid 'headers' param line"):
        _parse_headers_param("not-a-header-line")


def test_manual_secret_backed_source_download_dag(dag_bag):
    dag = dag_bag.get_dag(dag_id="opendatalake-download-omim")
    assert dag is not None
    assert not dag_bag.import_errors
    # Manual source: no schedule, triggered by hand with a version. The download key's ARN is forwarded
    # to the container by the operator (secret_arn_env_vars), so there is no key/ARN param on the DAG.
    assert isinstance(dag.timetable, NullTimetable)
    assert "version" in dag.params
    assert "download_url" not in dag.params
    assert "opendatalake_manual" in dag.tags
    assert "download_files.1_local_upload_tsv" in dag.task_ids


def test_secret_backed_local_copy_does_not_pass_the_key_as_a_script_arg():
    from opendatalake.dags.download_source import upload_via_local_copy

    secret_arn_env_vars = ("OPENDATALAKE_OMIM_DOWNLOAD_KEY_ARN",)
    operator = upload_via_local_copy(
        task_id="test_task",
        source="omim",
        prefix="raw/landing/omim/2026_08_12",
        version="2026_08_12",
        download_index=0,
        label="tsv",
        secret_arn_env_vars=secret_arn_env_vars,
    )
    assert set(operator.script_args) == {"source", "prefix", "version", "download_index"}


def test_auto_multi_file_source_download_dag(dag_bag):
    dag = dag_bag.get_dag(dag_id="opendatalake-download-orphanet")
    assert dag is not None
    assert not dag_bag.import_errors
    assert isinstance(dag.timetable, AssetTriggeredTimetable)
    assert "download_url" not in dag.params
    assert "opendatalake_auto" in dag.tags
    assert "download_files.1_local_upload_xml" in dag.task_ids
    assert "download_files.2_local_upload_xml" in dag.task_ids


def test_manual_source_get_version_has_no_asset_inlet(dag_bag):
    # MANUAL sources: the input asset is inactive (never produced/scheduled), so get_version must
    # not declare it as an inlet -- otherwise AirflowInactiveAssetInInletOrOutletException at runtime.
    dag = dag_bag.get_dag(dag_id="opendatalake-download-dbnsfp")
    assert dag.get_task("get_version").inlets == []


def test_auto_source_get_version_has_asset_inlet(dag_bag):
    dag = dag_bag.get_dag(dag_id="opendatalake-download-clinvar")
    assert dag.get_task("get_version").inlets  # asset-scheduled: inlet present


def test_stream_unzip_download_builds_container_operator_with_templated_url():
    # The transfer runs in the task-operator container, not the worker; the URL is rendered from the
    # `download_url` param at runtime (templated script arg).
    operator = stream_unzip_download(
        task_id="test_task",
        source="dbnsfp",
        prefix="raw/landing/dbnsfp/4.9a",
        version="4.9a",
        download_index=0,
        label="variant",
    )
    assert operator.task_id == "test_task"
    assert operator.script_name == "/opt/opendatalake/stream_unzip_download.py"
    assert operator.script_args == {
        "source": "dbnsfp",
        "prefix": "raw/landing/dbnsfp/4.9a",
        "version": "4.9a",
        "download_index": 0,
        "download_url": "{{ params.download_url }}",
    }
    assert "variant" in operator.task_display_name


def test_direct_upload_calls_s3_downloader():
    source = "clinvar"
    prefix = "raw/clinvar/v1"
    version = "v1"
    download_index = 0

    fake_download_conf = MagicMock()
    fake_downloader = MagicMock()
    with (
        patch(
            "opendatalake.dags.download_source.get_download_config_at_index", return_value=fake_download_conf
        ) as mock_get_download_conf,
        patch(
            "opendatalake.dags.download_source.S3Downloader", return_value=fake_downloader
        ) as mock_downloader_constructor,
    ):
        direct_upload.function(source, prefix, version, download_index)

        mock_get_download_conf.assert_called_once_with(source, download_index)
        mock_downloader_constructor.assert_called_once_with(
            s3_prefix=prefix, version=version, download_conf=fake_download_conf
        )
        fake_downloader.direct_upload.assert_called_once()


def test_get_prefix_uses_raw_landing(dag_bag):
    dag = dag_bag.get_dag(dag_id="opendatalake-download-clinvar")
    get_prefix = dag.get_task("get_prefix").python_callable
    assert get_prefix("v1") == "raw/landing/clinvar/v1"


def test_upload_via_local_copy_task_build_python_script_operator():
    from opendatalake.dags.download_source import upload_via_local_copy

    operator = upload_via_local_copy(
        task_id="test_task",
        source="test_source",
        prefix="test_prefix",
        version="test_version",
        download_index=0,
        label="test_label",
    )
    assert operator.task_id == "test_task"
    assert operator.script_name == "/opt/opendatalake/upload_via_local_copy.py"
    assert operator.script_args == {
        "source": "test_source",
        "prefix": "test_prefix",
        "version": "test_version",
        "download_index": 0,
    }
    assert "test_label" in operator.task_display_name


def test_pinned_source_download_dag_offers_only_supported_versions(dag_bag):
    param = dag_bag.get_dag(dag_id="opendatalake-download-gnomad_constraint").params.get_param("version")
    assert param.schema["enum"] == ["4.1.2"]
    assert param.value == "4.1.2"


def test_mane_download_dag_offers_only_the_release_matching_ensembl(dag_bag):
    param = dag_bag.get_dag(dag_id="opendatalake-download-mane").params.get_param("version")
    assert param.schema["enum"] == ["1.4"]
    assert param.value == "1.4"


def test_open_source_download_dag_keeps_a_free_text_version(dag_bag):
    param = dag_bag.get_dag(dag_id="opendatalake-download-ensembl").params.get_param("version")
    assert "enum" not in param.schema


def test_history_source_download_dag_has_history_start_and_task(dag_bag):
    dag = dag_bag.get_dag(dag_id="opendatalake-download-hgnc")
    assert "history_start" in dag.params
    assert "download_history" in dag.task_ids
    assert dag.get_task("download_history").downstream_task_ids == {"finalize_download"}
    description = dag.params.get_param("version").description
    assert "Empty on a manual run processes the latest version published" in description


def test_other_source_download_dag_has_no_history(dag_bag):
    dag = dag_bag.get_dag(dag_id="opendatalake-download-clinvar")
    assert "history_start" not in dag.params
    assert "download_history" not in dag.task_ids
    assert "Required only when triggering this DAG manually" in dag.params.get_param("version").description


def _run_download_history(landed_keys, params=None):
    versions = ["2021-02-01", "2021-03-01", "2021-04-01", "2021-05-01", "2021-06-01"]
    s3 = MagicMock()
    s3.check_for_key.side_effect = lambda key, bucket_name: key in landed_keys
    with (
        patch("opendatalake.dags.download_source.S3Hook", return_value=s3),
        patch("opendatalake.dags.download_source.S3Downloader") as downloader,
        patch("opendatalake.lib.domain.source_configs.hgnc.HgncSourceConfig.list_versions", return_value=versions),
    ):
        download_history.function("hgnc", "2021-06-01", params=params)
    return [
        (call.kwargs["version"], call.kwargs["s3_prefix"], call.kwargs["download_conf"].name)
        for call in downloader.call_args_list
    ]


def test_download_history_lands_missing_versions_oldest_first():
    downloads = _run_download_history(landed_keys={"raw/landing/hgnc/2021-04-01/hgnc_complete_set.txt"})
    assert downloads == [
        ("2021-03-01", "raw/landing/hgnc/2021-03-01", "hgnc_complete_set.txt"),
        ("2021-05-01", "raw/landing/hgnc/2021-05-01", "hgnc_complete_set.txt"),
    ]


def test_download_history_starts_at_the_history_start_param():
    downloads = _run_download_history(landed_keys=set(), params={"history_start": "2021-04-15"})
    assert [version for version, _, _ in downloads] == ["2021-05-01"]


def test_download_history_does_nothing_when_all_is_landed():
    landed = {f"raw/landing/hgnc/{v}/hgnc_complete_set.txt" for v in ("2021-03-01", "2021-04-01", "2021-05-01")}
    assert _run_download_history(landed_keys=landed) == []


def test_post_download_source_runs_its_step_after_the_files_and_before_finalize(dag_bag):
    dag = dag_bag.get_dag(dag_id="opendatalake-download-clingen_erepo")
    assert not dag_bag.import_errors
    step = dag.get_task("post_download")
    assert step.upstream_task_ids == {"get_prefix", "download_files.1_local_upload_tsv"}
    assert step.downstream_task_ids == {"finalize_download"}


def test_other_source_download_dag_has_no_post_download_task(dag_bag):
    assert "post_download" not in dag_bag.get_dag(dag_id="opendatalake-download-clinvar").task_ids
    assert "post_download" not in dag_bag.get_dag(dag_id="opendatalake-download-clingen_gene_validity").task_ids


def test_post_download_calls_the_source_step_on_the_version_folder():
    step = MagicMock()
    s3 = MagicMock()
    with (
        patch("opendatalake.dags.download_source.get_post_download", return_value=step) as get_step,
        patch("opendatalake.dags.download_source.S3Hook", return_value=s3),
    ):
        post_download.function("clingen_erepo", "raw/landing/clingen_erepo/2026-12-23")

    get_step.assert_called_once_with("clingen_erepo")
    step.assert_called_once_with(s3, config.raw_datalake_bucket, "raw/landing/clingen_erepo/2026-12-23")
