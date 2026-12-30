# radiant-open-datalake

**radiant-open-datalake** centralizes and automates the ingestion, management, and versioning of public third-party datasets (e.g., ClinVar, Ensembl, gnomAD) to be reused across all Radiant deployments and related projects.

## Overview

The project is organized as a monorepo:

- [**airflow**](airflow/README.md): Contains airflow code for orchestrating data ingestion, processing and publication workflows.
- [**spark**](spark/README.md): Contains Spark jobs for data transformation and normalization.

## Data sources

The following sources are currently included in the available data sources:

### Automatic

New versions are discovered and imported automatically.

| Source | Table | Release notes |
|--------|-------|---------------|
| [NCBI ClinVar](https://www.ncbi.nlm.nih.gov/clinvar/) | `clinvar_v1` | [v1](spark/doc/release-notes/clinvar/v1.md) |
| [NCBI ClinVar](https://ftp.ncbi.nlm.nih.gov/pub/clinvar/tab_delimited/README) (missense changes) | `clinvar_missense_v1` | [v1](spark/doc/release-notes/clinvar_missense/v1.md) |
| [NCBI ClinVar RCV](https://ftp.ncbi.nlm.nih.gov/pub/clinvar/xml/RCV_release/) | `clinvar_rcv_v1` | [v1](spark/doc/release-notes/clinvar_rcv/v1.md) |
| [NCBI dbSNP](https://www.ncbi.nlm.nih.gov/snp/) | `dbsnp_v1` | [v1](spark/doc/release-notes/dbsnp/v1.md) |
| [Mondo Disease Ontology](https://mondo.monarchinitiative.org/) | `mondo_v1` | [v1](spark/doc/release-notes/mondo/v1.md) |
| [Human Phenotype Ontology (Terms)](https://hpo.jax.org/) | `hpo_terms_v1` | [v1](spark/doc/release-notes/hpo_terms/v1.md) |
| [Human Phenotype Ontology (Genes)](https://hpo.jax.org/) | `hpo_genes_v1` | [v1](spark/doc/release-notes/hpo_genes/v1.md) |
| [Gene2Phenotype (DDD)](https://www.ebi.ac.uk/gene2phenotype/) | `ddd_v1` | [v1](spark/doc/release-notes/ddd/v1.md) |
| [Orphanet](https://www.orphadata.com/) | `orphanet_v2` | [v2](spark/doc/release-notes/orphanet/v2.md), [v1](spark/doc/release-notes/orphanet/v1.md) (frozen) |
| [HGNC](https://www.genenames.org/) (genes) | `hgnc_v1` | [v1](spark/doc/release-notes/hgnc/v1.md) |
| [HGNC](https://www.genenames.org/) (withdrawn genes) | `hgnc_withdrawn_v1` | [v1](spark/doc/release-notes/hgnc_withdrawn/v1.md) |
| [HGNC](https://www.genenames.org/) (identifier history) | `hgnc_xref_v1` | [v1](spark/doc/release-notes/hgnc_xref/v1.md) |
| [ClinGen Dosage Sensitivity](https://search.clinicalgenome.org/kb/gene-dosage) (genes) | `clingen_dosage_gene_v1` | [v1](spark/doc/release-notes/clingen_dosage_gene/v1.md) |
| [ClinGen Dosage Sensitivity](https://search.clinicalgenome.org/kb/gene-dosage) (regions) | `clingen_dosage_region_v1` | [v1](spark/doc/release-notes/clingen_dosage_region/v1.md) |
| [ClinGen Gene-Disease Validity](https://search.clinicalgenome.org/kb/gene-validity) | `clingen_gene_validity_v1` | [v1](spark/doc/release-notes/clingen_gene_validity/v1.md) |
| [ClinGen Evidence Repository](https://erepo.clinicalgenome.org/evrepo/) (variant classifications) | `clingen_variant_classification_v1` | [v1](spark/doc/release-notes/clingen_variant_classification/v1.md) |
| [UCSC Simple Repeats](https://genome.ucsc.edu/cgi-bin/hgTrackUi?db=hg38&g=simpleRepeat) | `ucsc_simple_repeat_v1` | [v1](spark/doc/release-notes/ucsc_simple_repeat/v1.md) |

### Manual

Imported on demand.

| Source | Table | Release notes |
|--------|-------|---------------|
| [1000 Genomes Project](https://www.internationalgenome.org/home) | `1000_genomes_v1` | [v1](spark/doc/release-notes/1000_genomes/v1.md) |
| [gnomAD Joint Frequency](https://gnomad.broadinstitute.org/) | `gnomad_joint_v1` | [v1](spark/doc/release-notes/gnomad_joint/v1.md) |
| [gnomAD Exome CNV](https://gnomad.broadinstitute.org/) | `gnomad_cnv_v1` | [v1](spark/doc/release-notes/gnomad_cnv/v1.md) |
| [gnomAD Structural Variants](https://gnomad.broadinstitute.org/data#v4-structural-variants) | `gnomad_sv_v1` | [v1](spark/doc/release-notes/gnomad_sv/v1.md) |
| [SpliceAI](https://github.com/Illumina/SpliceAI) | `spliceai_v1` | [v1](spark/doc/release-notes/spliceai/v1.md) |
| [dbNSFP](https://www.dbnsfp.org/) | `dbnsfp_v1` | [v1](spark/doc/release-notes/dbnsfp/v1.md) |
| [OMIM](https://www.omim.org/) | `omim_v1` | [v1](spark/doc/release-notes/omim/v1.md) |
| [Ensembl](https://www.ensembl.org/) (genes) | `ensembl_gene_v1` | [v1](spark/doc/release-notes/ensembl_gene/v1.md) |
| [Ensembl](https://www.ensembl.org/) (transcripts) | `ensembl_transcript_v1` | [v1](spark/doc/release-notes/ensembl_transcript/v1.md) |
| [Ensembl](https://www.ensembl.org/) (exons) | `ensembl_exon_v1` | [v1](spark/doc/release-notes/ensembl_exon/v1.md) |
| [Ensembl](https://www.ensembl.org/) (exons by gene) | `ensembl_exon_by_gene_v1` | [v1](spark/doc/release-notes/ensembl_exon_by_gene/v1.md) |
| [Ensembl](https://www.ensembl.org/) (coding sequences) | `ensembl_cds_v1` | [v1](spark/doc/release-notes/ensembl_cds/v1.md) |
| [NCBI MANE](https://www.ncbi.nlm.nih.gov/refseq/MANE/) | `mane_v1` | [v1](spark/doc/release-notes/mane/v1.md) |

#### Downloading dbNSFP

Unlike the other sources, dbNSFP has no stable, predictable download URL: each release is distributed
through the official site behind an access/registration process, and the link is not derivable from a
version. So the exact archive URL is supplied **by hand** at trigger time.

To ingest a dbNSFP release:

1. **Get the download URL** from the official site ([dbnsfp.org](https://www.dbnsfp.org/)): complete
   their registration/access process and copy the download link they give you. The link may or may
   not end in `.zip` (it can be a signed or redirect link) — that's fine, as long as it resolves to
   the release's zip archive. Paste it **exactly as provided**, don't rewrite it.
2. **Trigger the _Download dbNSFP_ DAG** with two params:
   - `version` — the release, e.g. `4.9a` (names the landing folder `raw/landing/dbnsfp/<version>/`
     and the published branch of `dbnsfp_v1`).
   - `download_url` — the link from step 1, pasted verbatim (paste only the URL).
3. The download **stream-unzips** the archive directly to the landing zone (no local disk; it keeps
   only the per-chromosome `*_variant.chr*.gz` members). When it finishes, the **Import dbNSFP** DAG
   builds `dbnsfp_v1` automatically.

> A failed download restarts from the beginning — a zip stream cannot be resumed mid-archive.

See [airflow/README.md](airflow/README.md#manual-url-based-sources-dbnsfp) for the param mechanics and
[the release notes](spark/doc/release-notes/dbnsfp/v1.md) for the published schema.

Example for version `4.3` with link extracted from: https://sites.google.com/site/jpopgen/dbNSFP:

![dbnsfp_configuration](./doc/images/dbnsfp_configuration.png)

#### Downloading OMIM

OMIM has no public listing and gates downloads behind a per-account **download key** — a rotating secret
that is part of the download URL (`https://data.omim.org/downloads/<key>/genemap2.txt`). The key is never
handled by Airflow, and follows the same **deploy-time secret** pattern as SpliceAI: it is configured
once via environment variables (`OPENDATALAKE_OMIM_DOWNLOAD_KEY` / `OPENDATALAKE_OMIM_DOWNLOAD_KEY_ARN`),
not entered at trigger time.

- **Production (ECS):** set `OPENDATALAKE_OMIM_DOWNLOAD_KEY_ARN` (at deploy time, e.g. Terraform) to the
  AWS Secrets Manager ARN holding the key. The ECS operator injects the key into the download task **at
  launch** (`secrets`/`valueFrom`); the ARN is not sensitive and the key never appears in task args,
  rendered templates, or logs.
- **Local (K8s sandbox):** there is no Secrets Manager — set the key value directly in the worker env var
  `OPENDATALAKE_OMIM_DOWNLOAD_KEY` (see `airflow/sandbox/values/airflow-values.yaml`).

The key is long-lived but expires; renew it from [omim.org/api](https://omim.org/api/) and update the
secret (or env var) in place when OMIM rotates it.

To ingest an OMIM release, **trigger the _Download OMIM_ DAG** with a single param:

- `version` — the release label, e.g. `2026_08_13` (names the landing folder `raw/landing/omim/<version>/`
  and the published branch of `omim_v1`). OMIM exposes no version, so you choose the label.

The download fetches `genemap2.txt` into the landing zone; the URL is built inside the task from the
injected key. When it finishes, the **Import OMIM** DAG builds `omim_v1` automatically.

#### Downloading Ensembl

The five Ensembl tables are built from one file, the GRCh38 GFF3 annotation of an Ensembl release. To
ingest a release, **trigger the _Download Ensembl_ DAG** with a single param:

- `version` — the Ensembl release number, e.g. `114`. The DAG fetches
  `https://ftp.ensembl.org/pub/release-<version>/gff3/homo_sapiens/Homo_sapiens.GRCh38.<version>.gff3.gz`
  into `raw/landing/ensembl/<version>/`.

When it finishes, the **Import Ensembl** DAG builds `ensembl_gene_v1`, `ensembl_transcript_v1`,
`ensembl_exon_v1`, `ensembl_exon_by_gene_v1` and `ensembl_cds_v1`, each on a branch named after the release. Several
releases can coexist, one branch each. The release number is all digits, so read a branch with the
backtick-quoted identifier, e.g. ``SELECT * FROM reference.ensembl_gene_v1.`branch_114` ``;
`VERSION AS OF '114'` fails because Spark reads it as a snapshot id.

#### Downloading MANE

`mane_v1` maps each MANE transcript (MANE Select and MANE Plus Clinical) to its RefSeq and Ensembl ids.
Each MANE release is built on one Ensembl release, named in its
[`README_versions.txt`](https://ftp.ncbi.nlm.nih.gov/refseq/MANE/MANE_human/release_1.4/README_versions.txt)
(1.4 on Ensembl 114), and only joins that release's transcripts on transcript id and version. So the DAGs
offer only the MANE release that matches the Ensembl release the variants are annotated with: `1.4`, set
in `supported_versions` in `sources.py`. Moving to a new Ensembl release means adding its MANE release
there. To ingest it, **trigger the _Download NCBI MANE_ DAG** with a single param:

- `version` — the MANE release, picked from the drop-down (`1.4`). The DAG fetches
  `https://ftp.ncbi.nlm.nih.gov/refseq/MANE/MANE_human/release_<version>/MANE.GRCh38.v<version>.summary.txt.gz`
  into `raw/landing/mane/<version>/`.

When it finishes, the **Import NCBI MANE** DAG builds `mane_v1` on a branch named after the release.

## Architecture diagram

![Architecture diagram](doc/images/public_datalake_architecture_graph.png)

## Links

[Chosen architecture ADR](https://github.com/radiant-network/architecture/blob/main/decisions/0010-public-datalake-architecture.md)
