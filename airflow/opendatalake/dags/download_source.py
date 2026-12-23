import logging
import re
from datetime import timedelta
from pathlib import Path

from airflow.exceptions import AirflowException
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.sdk import Metadata, dag, task, task_group

from opendatalake.lib import config
from opendatalake.lib.assets import downloaded_source_asset, new_source_version_asset
from opendatalake.lib.domain.download import S3Downloader
from opendatalake.lib.domain.landed import landed_file_key
from opendatalake.lib.domain.model.config import DownloadConfig
from opendatalake.lib.domain.model.sources import (
    get_all_source_ids,
    get_display_name,
    get_download_config_at_index,
    get_download_configs,
    get_history_versions,
    get_latest_version,
    get_post_download,
    get_supported_versions,
    get_update_mode,
    is_auto_update,
    requires_download_url,
    requires_headers_param,
    tracks_history,
)
from opendatalake.lib.operators.ecs import PythonScriptOperator
from opendatalake.lib.tasks import (
    download_url_param,
    get_version,
    headers_param,
    history_start_param,
    version_param,
)


def _parse_headers_param(raw: str | None) -> dict:
    """Parse the `headers` DAG param: one 'Name=value' header per line."""
    headers = {}
    for line in (raw or "").splitlines():
        line = line.strip()
        if not line:
            continue
        name, sep, value = line.partition("=")
        if not sep:
            raise AirflowException(f"Invalid 'headers' param line (expected 'Name=value'): {line!r}")
        headers[name.strip()] = value.strip()
    return headers


@task(pool=config.DIRECT_UPLOAD_TASKS_POOL)
def direct_upload(source: str, prefix: str, version: str, download_index: int, params: dict | None = None):
    """
    Runs a direct upload for a given source and download config.
    Note: We pass only source and download config index (not the DownloadConfig object)
    to avoid serialization  issues and prevent exposing sensitive info in the Airflow UI.
    """
    download_conf = get_download_config_at_index(source, download_index)
    if download_conf.set_headers:
        download_conf.set_headers(_parse_headers_param((params or {}).get("headers")))
    downloader = S3Downloader(s3_prefix=prefix, version=version, download_conf=download_conf)
    downloader.direct_upload()


@task(pool=config.DIRECT_UPLOAD_TASKS_POOL, task_display_name="[PyOp] Download Missing History")
def download_history(source: str, version: str, params: dict | None = None):
    """Lands the `keep_history` files of every version older than `version` that raw does not hold yet."""
    s3 = S3Hook(config.s3_conn_id)
    history_configs = [c for c in get_download_configs(source) if c.keep_history]
    start = (params or {}).get("history_start")
    for past_version in get_history_versions(source, before=version, start=start):
        prefix = config.raw_landing_prefix(source, past_version)
        for download_conf in history_configs:
            key = landed_file_key(source, past_version, download_conf)
            if s3.check_for_key(key, bucket_name=config.raw_datalake_bucket):
                continue
            logging.info("Version %s of source %s is missing from raw, downloading it", past_version, source)
            S3Downloader(s3_prefix=prefix, version=past_version, download_conf=download_conf, s3=s3).direct_upload()


@task(pool=config.DIRECT_UPLOAD_TASKS_POOL, task_display_name="[PyOp] Post Download")
def post_download(source: str, prefix: str):
    """Runs the source's post-download step on the version folder, once its files have landed."""
    get_post_download(source)(S3Hook(config.s3_conn_id), config.raw_datalake_bucket, prefix)


def upload_via_local_copy(
    task_id: str,
    source: str,
    prefix: str,
    version: str,
    download_index: int,
    label: str,
    secret_arn_env_vars: tuple[str, ...] = (),
):
    """
    Creates a PythonScriptOperator to upload files via a local copy.
    Note: We pass only source and download config index (not the DownloadConfig object)
    to avoid serialization issues and prevent exposing sensitive info in the Airflow UI.
    `secret_arn_env_vars` names the worker env vars holding Secrets Manager ARNs; the operator forwards
    the ARN (not the secret value) to the ECS container, which self-resolves it via its task role, so the
    secret itself never travels in the RunTask call.
    """
    script_args = {
        "source": source,
        "prefix": prefix,
        "version": version,
        "download_index": download_index,
    }
    return PythonScriptOperator(
        script_name="/opt/opendatalake/upload_via_local_copy.py",
        script_args=script_args,
        pool=config.DOWNLOAD_TASKS_POOL,
        task_id=task_id,
        task_display_name=f"[ECS] Local Copy Upload {label}/{download_index}",
        secret_arn_env_vars=secret_arn_env_vars,
    )


def stream_unzip_download(
    task_id: str,
    source: str,
    prefix: str,
    version: str,
    download_index: int,
    label: str,
):
    script_args = {
        "source": source,
        "prefix": prefix,
        "version": version,
        "download_index": download_index,
        "download_url": "{{ params.download_url }}",
    }
    return PythonScriptOperator(
        script_name="/opt/opendatalake/stream_unzip_download.py",
        script_args=script_args,
        pool=config.DOWNLOAD_TASKS_POOL,
        task_id=task_id,
        task_display_name=f"[ECS] Stream Unzip {label}/{download_index}",
    )


def _generate_download_task_id(download_conf: DownloadConfig, rank: int) -> str:
    description = ""
    if download_conf.label:
        description = download_conf.label
    elif isinstance(download_conf.name, str):
        description = download_conf.name
    elif isinstance(download_conf.download_url, str):
        description = Path(download_conf.download_url).name

    max_length = 50
    sanitized_description = re.sub(r"[^A-Za-z0-9]+", "-", description).strip("-")[:max_length]
    description_part = f"_{sanitized_description}" if sanitized_description else ""

    if download_conf.use_stream_unzip:
        mode = "stream_unzip"
    elif download_conf.use_stream_upload:
        mode = "direct_upload"
    else:
        mode = "local_upload"

    return f"{rank}_{mode}{description_part}"


def _make_download_source_dag(source_id: str):
    input_asset = new_source_version_asset(source_id)
    output_asset = downloaded_source_asset(source_id)
    display_name = get_display_name(source_id)

    schedule = input_asset if is_auto_update(source_id) else None

    # Manual URL-based sources (e.g. dbNSFP) take the archive URL at trigger time.
    supported_versions = get_supported_versions(source_id)
    keeps_history = tracks_history(source_id)
    when_empty = "Empty on a manual run processes the latest version published" if keeps_history else None
    params = version_param(supported_versions, when_empty=when_empty)
    if requires_download_url(source_id):
        params = {**params, **download_url_param()}

    # Never persisted, only at trigger time
    if requires_headers_param(source_id):
        params = {**params, **headers_param()}

    # A history source run with no version processes the latest one.
    default_version = (lambda: get_latest_version(source_id)) if keeps_history else None
    if keeps_history:
        params = {**params, **history_start_param()}

    @dag(
        dag_id=f"{config.DAG_ID_PREFIX}-download-{source_id}",
        dag_display_name=f"{config.DAG_DISPLAY_NAME_PREFIX} - Download {display_name}",
        schedule=schedule,
        params=params,
        tags=config.DAG_DEFAULT_TAGS
        + [f"{config.DAG_ID_PREFIX}_{t}" for t in [source_id, "download", get_update_mode(source_id)]],
        catchup=False,
        # Retries let direct uploads (multipart) resume automatically: a new attempt only
        # downloads the parts that were not already uploaded to S3.
        default_args={"retries": 3, "retry_delay": timedelta(minutes=1)},
    )
    def _download():
        @task(task_display_name="[PyOp] Get S3 Prefix")
        def get_prefix(version):
            return config.raw_landing_prefix(source_id, version)

        @task_group(group_id="download_files")
        def download_files(prefix, version):
            """
            Creates upload tasks for each download config.
            Note: We use a loop (not dynamic mapping) for better UI clarity.
            """
            tasks = []
            for i, download_conf in enumerate(get_download_configs(source_id)):
                task_id = _generate_download_task_id(download_conf, i + 1)
                if download_conf.use_stream_unzip:
                    task = stream_unzip_download(
                        task_id,
                        source_id,
                        prefix,
                        version,
                        i,
                        download_conf.label or "",
                    )
                elif download_conf.use_stream_upload:
                    task = direct_upload.override(
                        task_id=task_id,
                        task_display_name=f"[PyOp] Direct Upload {download_conf.label}/{i}",
                    )(source_id, prefix, version, i)
                else:
                    task = upload_via_local_copy(
                        task_id,
                        source_id,
                        prefix,
                        version,
                        i,
                        download_conf.label or "",
                        download_conf.secret_arn_env_vars,
                    )
                tasks.append(task)
            return tasks

        @task(outlets=[output_asset], task_display_name="[PyOp] Finalize Download")
        def finalize_download(version, prefix):
            s3_client = S3Hook(config.s3_conn_id).get_conn()
            s3_client.delete_object(Bucket=config.raw_datalake_bucket, Key=f"{prefix}/.in_progress")
            yield Metadata(asset=output_asset, extra={"version": version})

        version = get_version(
            input_asset,
            asset_active=is_auto_update(source_id),
            supported_versions=supported_versions,
            default_version=default_version,
        )
        prefix = get_prefix(version)
        landed = download_files(prefix, version)
        if get_post_download(source_id):
            landed = landed >> post_download(source_id, prefix)
        finalize_download_task = finalize_download(version, prefix)
        landed >> finalize_download_task
        if keeps_history:
            download_history(source_id, version) >> finalize_download_task

    _download()


for source_id in get_all_source_ids():
    _make_download_source_dag(source_id)
