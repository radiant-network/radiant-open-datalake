from pathlib import Path

from airflow.providers.amazon.aws.hooks.s3 import S3Hook

from opendatalake.lib import config
from opendatalake.lib.domain.model.config import DownloadConfig
from opendatalake.lib.domain.model.sources import get_download_configs


def landed_file_key(source: str, version: str, download_conf: DownloadConfig) -> str:
    file_name = download_conf.get_name(version) or Path(download_conf.get_url(version)).name
    return f"{config.raw_landing_prefix(source, version)}/{file_name}"


def latest_landed_version(source: str, s3: S3Hook | None = None) -> str:
    """Highest version of a history source whose `keep_history` files are all in raw."""
    s3 = s3 or S3Hook(config.s3_conn_id)
    bucket = config.raw_datalake_bucket
    root = f"{config.raw_landing_root}/{source}/"
    history_configs = [c for c in get_download_configs(source) if c.keep_history]
    folders = s3.list_prefixes(bucket_name=bucket, prefix=root, delimiter="/") or []
    # A folder can exist with no data yet: discovery writes its marker before the download starts.
    for version in sorted((f.removeprefix(root).strip("/") for f in folders), reverse=True):
        if all(s3.check_for_key(landed_file_key(source, version, c), bucket_name=bucket) for c in history_configs):
            return version
    raise ValueError(f"No version of source '{source}' is landed under {root}; run its download first.")
