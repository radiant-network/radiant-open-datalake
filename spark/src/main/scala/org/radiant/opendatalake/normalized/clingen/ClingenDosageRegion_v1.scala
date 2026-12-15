package org.radiant.opendatalake.normalized.clingen

import bio.ferlab.datalake.commons.config.{Coalesce, DatasetConf, RuntimeETLContext}
import org.apache.spark.sql.DataFrame
import org.radiant.opendatalake.contracts.ContractETLP
import org.radiant.opendatalake.normalized.io.RawInput

import java.sql.Date
import java.time.LocalDateTime

case class ClingenDosageRegion(isca_id: String,
                               name: String,
                               cytoband: Option[String],
                               chromosome: String,
                               start: Long,
                               end: Long,
                               hi_score: Option[Int],
                               ts_score: Option[Int],
                               date_last_evaluated: Option[Date])

/** One row per located region of the ClinGen dosage sensitivity region list; `tbd` regions are dropped. */
case class ClingenDosageRegion_v1(rc: RuntimeETLContext, version: String, rawStorage: String, tablePrefix: String, database: Option[String] = None, override val warehouse: Option[String] = None)
  extends ContractETLP(rc, sourceDatasetId = "normalized_clingen_dosage_region", tablePrefix, major = 1, database) {

  import spark.implicits._

  private val raw_clingen_dosage_region: DatasetConf = conf.getDataset("raw_clingen_dosage_region")

  override def extract(lastRunValue: LocalDateTime = minValue,
                       currentRunValue: LocalDateTime = LocalDateTime.now()): Map[String, DataFrame] =
    Map(raw_clingen_dosage_region.id -> RawInput.readVersioned(raw_clingen_dosage_region.id, version, rawStorage))

  override def transformSingle(data: Map[String, DataFrame],
                               lastRunValue: LocalDateTime = minValue,
                               currentRunValue: LocalDateTime = LocalDateTime.now()): DataFrame =
    ClingenDosage.read(data(raw_clingen_dosage_region.id), Seq("ISCA ID", "ISCA Region Name"), "region")
      .map(r => ClingenDosageRegion(r.ids.head, r.ids(1), r.cytoband, r.chromosome, r.start, r.end, r.hiScore, r.tsScore, r.dateLastEvaluated))
      .toDF()

  override val defaultRepartition: DataFrame => DataFrame = Coalesce()
}
