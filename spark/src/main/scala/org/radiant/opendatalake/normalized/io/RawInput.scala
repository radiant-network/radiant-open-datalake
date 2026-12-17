package org.radiant.opendatalake.normalized.io

import bio.ferlab.datalake.commons.config.{Configuration, DatalakeConf, DatasetConf, SimpleConfiguration}
import bio.ferlab.datalake.spark3.implicits.DatasetConfImplicits._
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.{DataFrame, SparkSession}

object RawInput {

  private val VersionToken = "{{VERSION}}"

  /**
  	Read a raw dataset for a specific source version, injecting the raw storage root at runtime.
    */
  def readVersioned(datasetId: String, version: String, rawStorage: String)(
      implicit conf: Configuration,
      spark: SparkSession
  ): DataFrame = {
    val (dataset, overridden) = resolve(datasetId, version, rawStorage)
    dataset.read(overridden, spark)
  }

  /**
    Same source resolution as [[readVersioned]], but reads the lines as they are, in a `value` column. For a
    headerless dump whose column count the job checks itself: the CSV reader only checks the columns it parses.
    */
  def readVersionedText(datasetId: String, version: String, rawStorage: String)(
      implicit conf: Configuration,
      spark: SparkSession
  ): DataFrame = {
    val (dataset, overridden) = resolve(datasetId, version, rawStorage)
    spark.read.text(dataset.location(overridden))
  }

  /**
    The versions present under the raw storage root, oldest first: every match of the dataset's `{{VERSION}}`
    segment, so a job can read all of them through [[readVersioned]].
    */
  def listVersions(datasetId: String, rawStorage: String)(
      implicit conf: Configuration,
      spark: SparkSession
  ): Seq[String] = {
    val (dataset, overridden) = resolve(datasetId, "*", rawStorage)
    val pattern = new Path(dataset.location(overridden))
    val template = conf.getDataset(datasetId).path
    val suffix = template.substring(template.indexOf(VersionToken) + VersionToken.length)
    val matches = Option(pattern.getFileSystem(spark.sparkContext.hadoopConfiguration).globStatus(pattern)).getOrElse(Array.empty)
    matches.map(_.getPath.toString.stripSuffix(suffix).split("/").last).sorted.toSeq
  }

  /**
    Same source resolution as [[readVersioned]], but reads with an explicit schema instead of letting the
    reader infer one.

    Schema inference costs a full extra pass over the input, which is why this exists: a reader such as
    spark-xml would otherwise parse the whole release once to derive a schema and again to produce rows.
    It also pins the columns the job depends on, so a new element appearing upstream cannot change the
    shape of the extracted DataFrame.
    */
  def readVersionedWithSchema(datasetId: String, version: String, rawStorage: String, schema: StructType)(
      implicit conf: Configuration,
      spark: SparkSession
  ): DataFrame = {
    val (dataset, overridden) = resolve(datasetId, version, rawStorage)
    spark.read
      .format(dataset.format.sparkFormat)
      .schema(schema)
      .options(dataset.readoptions)
      .load(dataset.location(overridden))
  }

  /** The versioned dataset and a configuration whose raw storage root is the runtime-supplied one. */
  private def resolve(datasetId: String, version: String, rawStorage: String)(
      implicit conf: Configuration
  ): (DatasetConf, SimpleConfiguration) = {
    val dataset = conf.getDataset(datasetId)
    val overridden = SimpleConfiguration(
      DatalakeConf(
        storages = conf.storages.map { storage =>
          if (storage.id == dataset.storageid) storage.copy(path = rawStorage) else storage
        },
        sources = conf.sources,
        args = conf.args,
        sparkconf = conf.sparkconf
      )
    )
    (dataset.replacePath(VersionToken, version), overridden)
  }
}
