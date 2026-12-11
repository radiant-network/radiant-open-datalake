package org.radiant.opendatalake.normalized.hgnc

import bio.ferlab.datalake.commons.config.{Coalesce, DatasetConf, RuntimeETLContext}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.radiant.opendatalake.contracts.ContractETLP
import org.radiant.opendatalake.normalized.io.RawInput

import java.sql.Date
import java.time.LocalDate
import java.time.LocalDateTime

/**
  * One row per (id_type, id, hgnc_id) pair seen in a raw release of the complete set up to `version`, with the
  * first and the last release it appeared in. It reads all those raw versions: the table is rebuilt from them.
  */
case class HgncXref_v1(rc: RuntimeETLContext, version: String, rawStorage: String, tablePrefix: String, database: Option[String] = None, override val warehouse: Option[String] = None)
  extends ContractETLP(rc, sourceDatasetId = "normalized_hgnc_xref", tablePrefix, major = 1, database) {

  private val raw_hgnc_complete_set: DatasetConf = conf.getDataset("raw_hgnc_complete_set")

  // Releases do not share a column order (an old one has an extra column), so each is read with its own header.
  override def extract(lastRunValue: LocalDateTime = minValue,
                       currentRunValue: LocalDateTime = LocalDateTime.now()): Map[String, DataFrame] = {
    // A release newer than `version` can be in raw (re-import of an older one, or a download in progress).
    // Every folder name is parsed before the filter, so one that is not a date fails the job whatever its rank.
    val launched = LocalDate.parse(version)
    val versions = RawInput.listVersions(raw_hgnc_complete_set.id, rawStorage)
      .map(releaseVersion => releaseVersion -> LocalDate.parse(releaseVersion))
      .filterNot { case (_, releaseDate) => releaseDate.isAfter(launched) }
    require(versions.nonEmpty, s"no raw HGNC complete set up to $version found under $rawStorage")

    val releases = versions.map { case (releaseVersion, releaseDate) =>
      RawInput.readVersioned(raw_hgnc_complete_set.id, releaseVersion, rawStorage)
        .select(
          col("hgnc_id"),
          col("ensembl_gene_id"),
          col("entrez_id"),
          lit(Date.valueOf(releaseDate)) as "release_date"
        )
    }
    Map(raw_hgnc_complete_set.id -> releases.reduce(_ unionByName _))
  }

  override def transformSingle(data: Map[String, DataFrame],
                               lastRunValue: LocalDateTime = minValue,
                               currentRunValue: LocalDateTime = LocalDateTime.now()): DataFrame = {
    val releases = data(raw_hgnc_complete_set.id)

    def pairs(idType: String, idColumn: String): DataFrame =
      releases
        .where(col(idColumn).isNotNull)
        .select(lit(idType) as "id_type", col(idColumn).cast("string") as "id", col("hgnc_id"), col("release_date"))

    pairs("ensembl", "ensembl_gene_id")
      .unionByName(pairs("entrez", "entrez_id"))
      .groupBy("id_type", "id", "hgnc_id")
      .agg(min("release_date") as "first_release", max("release_date") as "last_release")
  }

  override val defaultRepartition: DataFrame => DataFrame = Coalesce()
}
