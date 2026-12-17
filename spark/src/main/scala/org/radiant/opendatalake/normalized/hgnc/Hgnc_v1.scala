package org.radiant.opendatalake.normalized.hgnc

import bio.ferlab.datalake.commons.config.{Coalesce, DatasetConf, RuntimeETLContext}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.{Column, DataFrame}
import org.radiant.opendatalake.contracts.ContractETLP
import org.radiant.opendatalake.normalized.io.RawInput

import java.time.LocalDateTime

/** One row per approved gene of the HGNC complete set. Columns the contract does not carry are not loaded. */
case class Hgnc_v1(rc: RuntimeETLContext, version: String, rawStorage: String, tablePrefix: String, database: Option[String] = None, override val warehouse: Option[String] = None)
  extends ContractETLP(rc, sourceDatasetId = "normalized_hgnc", tablePrefix, major = 1, database) {

  private val raw_hgnc_complete_set: DatasetConf = conf.getDataset("raw_hgnc_complete_set")

  override def extract(lastRunValue: LocalDateTime = minValue,
                       currentRunValue: LocalDateTime = LocalDateTime.now()): Map[String, DataFrame] =
    Map(raw_hgnc_complete_set.id -> RawInput.readVersioned(raw_hgnc_complete_set.id, version, rawStorage))

  private def list(name: String): Column = split(col(name), "\\|")

  override def transformSingle(data: Map[String, DataFrame],
                               lastRunValue: LocalDateTime = minValue,
                               currentRunValue: LocalDateTime = LocalDateTime.now()): DataFrame = {
    val raw = data(raw_hgnc_complete_set.id)

    val unexpectedStatuses = raw.filter(col("status").isNull || col("status") =!= "Approved")
      .select("status").distinct().collect().map(_.getString(0)).sorted
    require(unexpectedStatuses.isEmpty, s"raw HGNC complete set holds genes that are not Approved: ${unexpectedStatuses.mkString(", ")}")

    // Consumers key on hgnc_id and would silently keep one row of a duplicate.
    val duplicatedIds = raw.filter(col("hgnc_id").isNotNull).groupBy("hgnc_id").count().filter(col("count") > 1)
      .select("hgnc_id").collect().map(_.getString(0)).sorted
    require(duplicatedIds.isEmpty, s"raw HGNC complete set holds an hgnc_id more than once: ${duplicatedIds.mkString(", ")}")

    raw.select(
      col("hgnc_id"),
      col("symbol"),
      col("name"),
      col("locus_group"),
      col("locus_type"),
      col("status"),
      col("location") as "cytoband",
      list("prev_symbol") as "prev_symbol",
      list("alias_symbol") as "alias_symbol",
      list("prev_name") as "prev_name",
      list("alias_name") as "alias_name",
      list("gene_group") as "gene_group",
      list("gene_group_id").cast("array<int>") as "gene_group_id",
      col("entrez_id").cast("int") as "entrez_id",
      col("ensembl_gene_id"),
      // mane_select is one ENST|NM pair, not a list
      list("mane_select").getItem(0) as "mane_select_ensembl_id",
      list("mane_select").getItem(1) as "mane_select_refseq_id",
      list("refseq_accession") as "refseq_accession",
      list("omim_id") as "omim_id",
      list("uniprot_ids") as "uniprot_ids",
      list("ccds_id") as "ccds_id",
      col("orphanet").cast("int") as "orphanet",
      to_date(col("date_approved_reserved")) as "date_approved_reserved",
      to_date(col("date_modified")) as "date_modified"
    )
  }

  override val defaultRepartition: DataFrame => DataFrame = Coalesce()
}
