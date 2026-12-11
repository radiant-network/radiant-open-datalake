package org.radiant.opendatalake.normalized.hgnc

import bio.ferlab.datalake.commons.config.{Coalesce, DatasetConf, RuntimeETLContext}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.{Column, DataFrame, functions}
import org.radiant.opendatalake.contracts.ContractETLP
import org.radiant.opendatalake.normalized.io.RawInput

import java.time.LocalDateTime

/** One row per withdrawn HGNC id, with the gene(s) it was merged or split into. */
case class HgncWithdrawn_v1(rc: RuntimeETLContext, version: String, rawStorage: String, tablePrefix: String, database: Option[String] = None, override val warehouse: Option[String] = None)
  extends ContractETLP(rc, sourceDatasetId = "normalized_hgnc_withdrawn", tablePrefix, major = 1, database) {

  private val raw_hgnc_withdrawn: DatasetConf = conf.getDataset("raw_hgnc_withdrawn")

  private val mergedIntoColumn = "MERGED_INTO_REPORT(S) (i.e HGNC_ID|SYMBOL|STATUS)"
  private val expectedHeader = Seq("HGNC_ID", "STATUS", "WITHDRAWN_SYMBOL", mergedIntoColumn)
  private val expectedStatuses = Seq("Merged/Split", "Entry Withdrawn")

  override def extract(lastRunValue: LocalDateTime = minValue,
                       currentRunValue: LocalDateTime = LocalDateTime.now()): Map[String, DataFrame] =
    Map(raw_hgnc_withdrawn.id -> RawInput.readVersioned(raw_hgnc_withdrawn.id, version, rawStorage))

  override def transformSingle(data: Map[String, DataFrame],
                               lastRunValue: LocalDateTime = minValue,
                               currentRunValue: LocalDateTime = LocalDateTime.now()): DataFrame = {
    val raw = data(raw_hgnc_withdrawn.id)
    require(raw.columns.toSeq == expectedHeader, s"raw HGNC withdrawn header is ${raw.columns.mkString("[", ", ", "]")}, expected ${expectedHeader.mkString("[", ", ", "]")}")

    val unexpectedStatuses = raw.filter(col("STATUS").isNull || !col("STATUS").isin(expectedStatuses: _*))
      .select("STATUS").distinct().collect().map(_.getString(0)).sorted
    require(unexpectedStatuses.isEmpty, s"raw HGNC withdrawn holds unexpected statuses: ${unexpectedStatuses.mkString(", ")}")

    // each destination is "HGNC_ID|SYMBOL|STATUS", the destinations are joined by ", "
    val destinations = split(col(s"`$mergedIntoColumn`"), ", ")
    def part(index: Int): Column = functions.transform(destinations, destination => split(destination, "\\|").getItem(index))

    raw.select(
      col("HGNC_ID") as "hgnc_id",
      col("STATUS") as "status",
      col("WITHDRAWN_SYMBOL") as "withdrawn_symbol",
      part(0) as "merged_into_hgnc_ids",
      part(1) as "merged_into_symbols"
    )
  }

  override val defaultRepartition: DataFrame => DataFrame = Coalesce()
}
