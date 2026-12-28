# radiant-open-datalake airflow

This directory contains Airflow DAGs and related code for orchestrating workflows associated to public datasets.


## Runtime Requirements

### ECS Operator

- All required Airflow variables and environment variables must be set. See [opendatalake.lib.config](opendatalake/lib/config.py) for details.

- The ECS container must be pre-configured so that S3 credentials and connection info are available at runtime (e.g., via environment variables or IAM roles) to allow the S3 hook to function properly.

### Source credentials (SpliceAI)

The `spliceai` source downloads from an authenticated API and needs an access token, stored in AWS Secrets Manager. 

> It's possible to test locally by setting the `OPENDATALAKE_SPLICEAI_ACCESS_TOKEN` in the `airflow/sandbox/airflow-values.yaml` file.
However, make sure this is not commited. 

### Airflow pools

The download and import DAGs limit their concurrency through Airflow pools. Pools live in the Airflow
database, not in this repository, so they must exist in the target environment. **Tasks referencing a
pool that does not exist will not run.** Create them from the Airflow UI, under **Admin -> Pools**.

| Pool name                               | Used by                                        | Suggested slots |
|-----------------------------------------|------------------------------------------------|-----------------|
| `opendatalake_download_tasks_pool`      | `upload_via_local_copy` and `stream_unzip_download` (transfer runs in the task-operator container) | - |
| `opendatalake_direct_upload_tasks_pool` | `direct_upload` (transfer runs on the worker)  | 3               |
| `opendatalake_import_tasks_pool`        | `run_spark_import` in every import DAG (EMR Serverless job) | 1               |

**`opendatalake_import_tasks_pool` must be created with `include_deferred` enabled** ("Include
deferred tasks in slot calculation" in the UI). The EMR operator is deferrable: it submits the job and
then defers to poll for completion. A deferred task holds its pool slot *only* when the pool counts
deferred tasks — otherwise the task submits, defers, releases the slot, and the next import starts
immediately, so multiple EMR jobs run at once and the 1-slot limit does nothing. With `include_deferred`
on and `slots = 1`, exactly one import runs at a time; raise the slot count to allow more concurrency.

## DAG topology

Per source: a **Download** and an **Import** DAG, plus the shared **Discover New Source Versions** DAG.
Chain is `discover → download → import`, wired by assets.

- **AUTO** (`update_mode=AUTO`): New versions are discovered automatically.
- **MANUAL** (`update_mode=MANUAL`, e.g. `1000_genomes`): No automatic discovery. Versions download need manual input.

### Sources that keep their history (HGNC)

A source with `history_start` in `sources.py` keeps every version since that date in raw, because its import
reads all of them up to the version it imports. Each **Download** run, discovered or manual, also lands the `keep_history` files of the versions
still missing between `history_start` and the version it processes. One import follows, for that version only.

- `version`: the version to import. Empty on a manual run means the latest one: the latest published for
  **Download**, the latest landed in raw for **Import**. An older version moves the `latest` tag back to it: run
  again with no version afterwards.
- `history_start`: optional, replaces the start date of the source for that run.

### Sources with a post-download step (ClinGen Evidence Repository)

A source with `post_download` in `sources.py` runs that step in the worker once its files have landed, before
the download is finalized. The step lands files derived from the landed ones in the same version folder; its
failure fails the download, so the version is not imported. `clingen_erepo` uses it to land
`allele_registry_clinvar.tsv`: the ClinVar Variation ID that the ClinGen Allele Registry gives for each export
row that has none, from one bulk query.

### Manual URL-based sources (dbNSFP)

`dbnsfp` is a MANUAL source whose archive URL is not derivable from a version, so the triggerer
supplies it directly. When triggering **Download dbNSFP**, set two params:

- `version` — e.g. `4.9a`; names the landing folder `raw/landing/dbnsfp/<version>/`.
- `download_url` — the direct URL of the dbNSFP `.zip`.

## Operations

Manual deployment (no CI automation yet). 

### Deploy DAGs + library to MWAA

From `airflow/`:

(Make sure your AWS credentials for CHOP's Cloud are loaded into your environment.)
```sh
# Login into CHOP's Cloud, example with SSO login
aws sso login --{Your Radiant-TST Profile}

# MWAA DAGs bucket — confirm name with infra
aws s3 sync opendatalake s3://radiant-tst-airflow-qa/dags/opendatalake --exclude "__pycache__/*" --exclude "*.pyc"
```

- [ ] Target is `dags/opendatalake/` — required so `from opendatalake.lib ...`
      imports resolve. Same layout as the sandbox mount.
- [ ] `opendatalake/lib/` ships in the same sync — no separate step.
- [ ] MWAA picks up changes in ~30s, no restart.

### Deploy Spark JAR (for the EMR operator)

From repo root:

```sh
(cd spark && sbt assembly)   # -> spark/target/scala-2.12/radiant-open-datalake-spark.jar

aws s3 cp spark/target/scala-2.12/radiant-open-datalake-spark.jar \
  s3://<bucket>/<prefix>/   # path must equal OPENDATALAKE_EMR_JAR_S3_PATH
```

## Developpers

### Run unit tests

1) Create a virtual environment with dependencies installed.
```sh
python -m venv .venv
source .venv/bin/activate
export AIRFLOW_HOME=$(pwd)/.airflow_home
pip install --upgrade pip
make install-dev
```

Note: we strongly to use python 3.12 as will be used in the AWS environment.

2) Run the tests:
```sh
make test
```

### Sandbox for local integration testing

A local sandbox is available to run DAGs locally with Airflow.

AWS-dependent operators are not supported, but this can still be useful for testing some DAGs.

See [sandbox/README.md](sandbox/README.md) for instructions.
