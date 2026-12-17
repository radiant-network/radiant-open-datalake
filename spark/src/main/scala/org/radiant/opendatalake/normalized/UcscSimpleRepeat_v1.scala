package org.radiant.opendatalake.normalized

import bio.ferlab.datalake.commons.config.{Coalesce, DatasetConf, RuntimeETLContext}
import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions._
import org.radiant.opendatalake.contracts.ContractETLP
import org.radiant.opendatalake.normalized.io.RawInput

import java.time.LocalDateTime

case class UcscSimpleRepeat(chromosome: String, start: Long, end: Long, period: Int, copy_number: Double)

/** One row per line of the UCSC simpleRepeat dump (hg38): a tandem repeat found by Tandem Repeats Finder. */
case class UcscSimpleRepeat_v1(rc: RuntimeETLContext, version: String, rawStorage: String, tablePrefix: String, database: Option[String] = None, override val warehouse: Option[String] = None)
  extends ContractETLP(rc, sourceDatasetId = "normalized_ucsc_simple_repeat", tablePrefix, major = 1, database) {

  private val raw_ucsc_simple_repeat: DatasetConf = conf.getDataset("raw_ucsc_simple_repeat")

  private val columnCount = 17

  // The dump has no header: its 17 columns are those of simpleRepeat.sql. A line with another column count, or a
  // non-numeric chromStart, chromEnd, period or copyNum, fails the job.
  private def number(cell: Column, name: String, sparkType: String): Column = {
    val parsed = cell.cast(sparkType)
    when(parsed.isNull, raise_error(concat(lit(s"simpleRepeat $name is not a number: '"), cell, lit("'")))).otherwise(parsed)
  }

  override def extract(lastRunValue: LocalDateTime = minValue,
                       currentRunValue: LocalDateTime = LocalDateTime.now()): Map[String, DataFrame] =
    Map(raw_ucsc_simple_repeat.id -> RawInput.readVersionedText(raw_ucsc_simple_repeat.id, version, rawStorage))

  override def transformSingle(data: Map[String, DataFrame],
                               lastRunValue: LocalDateTime = minValue,
                               currentRunValue: LocalDateTime = LocalDateTime.now()): DataFrame = {
    val cells = split(col("value"), "\t", -1)
    data(raw_ucsc_simple_repeat.id)
      .select(when(size(cells) =!= columnCount, raise_error(concat(lit(s"simpleRepeat line does not have $columnCount columns: "), col("value")))).otherwise(cells) as "cells")
      .select(
        regexp_replace(col("cells")(1), "^chr", "") as "chromosome",
        // UCSC is 0-based, half-open: the first base is chromStart + 1 and the last is chromEnd.
        number(col("cells")(2), "chromStart", "long") + 1 as "start",
        number(col("cells")(3), "chromEnd", "long") as "end",
        number(col("cells")(5), "period", "int") as "period",
        number(col("cells")(6), "copyNum", "double") as "copy_number"
      )
  }

  override val defaultRepartition: DataFrame => DataFrame = Coalesce()
}
