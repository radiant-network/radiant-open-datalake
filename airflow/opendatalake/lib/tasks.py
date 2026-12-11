import logging
from collections.abc import Callable

from airflow.sdk import Asset, task
from airflow.sdk.definitions.param import Param


def version_param(supported_versions: tuple[str, ...] | None = None, when_empty: str | None = None) -> dict:
    """The `version` DAG param: free text, or a drop-down when the source declares its supported versions.

    With `supported_versions`, the param is an `enum` (Airflow renders it as a select list) that defaults to the
    latest one. The default does not affect asset-triggered runs: they read the version from the event first.

    `when_empty` says what a manual run with no version processes, for a DAG that resolves one by itself.
    """
    if supported_versions:
        return {
            "version": Param(
                supported_versions[-1],
                type="string",
                enum=list(supported_versions),
                title="Source version",
                description=(
                    "Only the versions this code supports. Asset-triggered runs read the version from the "
                    "upstream event, which must also be one of these."
                ),
            )
        }
    when_empty = when_empty or "Required only when triggering this DAG manually"
    # To ensure one different version param per DAG
    return {
        "version": Param(
            None,
            type=["null", "string"],
            title="Source version",
            description=(
                f"Version to process. {when_empty}; asset-triggered runs read the version from the upstream event."
            ),
        )
    }


def download_url_param() -> dict:
    return {
        "download_url": Param(
            None,
            type=["null", "string"],
            title="Download URL",
            description=(
                "Direct URL of the archive to download. Required when triggering a manual "
                "URL-based source (e.g. dbNSFP), whose URL is not derivable from the version."
            ),
        )
    }


def headers_param() -> dict:
    return {
        "headers": Param(
            None,
            type=["null", "string"],
            title="HTTP headers",
            description=(
                "One 'Name=value' header per line (e.g. Cookie=session=...), supplied at trigger time. "
                "Required only when triggering this DAG manually; never stored as an env var or secret."
            ),
        )
    }


def history_start_param() -> dict:
    return {
        "history_start": Param(
            None,
            type=["null", "string"],
            pattern=r"^\d{4}-\d{2}-\d{2}$",
            title="History start",
            description=(
                "Oldest version to keep, YYYY-MM-DD. Every version from that date up to the one processed is "
                "downloaded when missing. Empty uses the start date declared for the source."
            ),
        )
    }


def _version_from_param(params) -> str | None:
    """The `version` DAG param, or None when it was not supplied."""
    return (params or {}).get("version")


def _resolve_version_from_events(
    asset: Asset, triggering_asset_events, params, default_version: Callable[[], str] | None = None
) -> str:
    """Version from the latest triggering asset event; fall back to the `version` param (manual trigger),
    then to `default_version`."""
    events = triggering_asset_events[asset]
    if events:
        if len(events) > 1:
            logging.warning(
                f"Multiple triggering events found for asset {asset}, using the latest one. Events: {events}"
            )
        return events[-1].extra["version"]
    version = _version_from_param(params)
    if version:
        return version
    if default_version:
        return default_version()
    raise ValueError(
        f"No triggering events found for asset {asset} and no 'version' param supplied; "
        "provide a version when triggering this DAG manually."
    )


def _resolve_version_from_param(params, default_version: Callable[[], str] | None = None) -> str:
    """Version from the `version` param only (inactive/MANUAL input asset -- the task takes no inlet)."""
    version = _version_from_param(params)
    if version:
        return version
    if default_version:
        return default_version()
    raise ValueError("No 'version' param supplied; provide a version when triggering this DAG manually.")


def _check_supported(version: str, supported_versions: tuple[str, ...] | None) -> str:
    """Reject a version the source does not support. The param's enum only guards the trigger form and API;
    an asset event, or a run created before the list changed, carries its version past it."""
    if supported_versions is not None and version not in supported_versions:
        raise ValueError(f"Version '{version}' is not supported; supported versions: {', '.join(supported_versions)}")
    return version


def get_version(
    asset: Asset,
    asset_active: bool = True,
    supported_versions: tuple[str, ...] | None = None,
    default_version: Callable[[], str] | None = None,
    **kwargs,
):
    """`default_version` is called only when neither an asset event nor the `version` param gives a version."""
    if asset_active:

        @task(task_id="get_version", task_display_name="[PyOp] Get Version", inlets=[asset])
        def _get_version(triggering_asset_events, params=None):
            version = _resolve_version_from_events(asset, triggering_asset_events, params, default_version)
            return _check_supported(version, supported_versions)

    else:

        @task(task_id="get_version", task_display_name="[PyOp] Get Version")
        def _get_version(params=None):
            return _check_supported(_resolve_version_from_param(params, default_version), supported_versions)

    return _get_version(**kwargs)
