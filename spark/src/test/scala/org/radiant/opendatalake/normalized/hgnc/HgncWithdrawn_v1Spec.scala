package org.radiant.opendatalake.normalized.hgnc

import bio.ferlab.datalake.commons.config.DatasetConf
import bio.ferlab.datalake.testutils.TestETLContext
import org.apache.spark.sql.functions.lit
import org.radiant.opendatalake.testutils.{CleanUpBeforeAll, CreateDatabasesBeforeAll, SparkSpec}

case class NormalizedHgncWithdrawn(hgnc_id: Option[String] = Some("HGNC:10458"),
                                   status: Option[String] = Some("Merged/Split"),
                                   withdrawn_symbol: Option[String] = Some("RSC1A1"),
                                   merged_into_hgnc_ids: Option[Seq[String]] = Some(Seq("HGNC:24578")),
                                   merged_into_symbols: Option[Seq[String]] = Some(Seq("DDI2")))

class HgncWithdrawn_v1Spec extends SparkSpec with CreateDatabasesBeforeAll with CleanUpBeforeAll {

  import spark.implicits._

  private val source: DatasetConf = conf.getDataset("raw_hgnc_withdrawn")

  private def job(version: String = "2026-12-04") =
    HgncWithdrawn_v1(TestETLContext(), version = version, rawStorage = getClass.getResource("/raw/landing").getPath, tablePrefix = "hgnc_withdrawn")

  private val destination: DatasetConf = job().mainDestination
  assert(destination.table.map(_.name).contains("hgnc_withdrawn_v1"), s"MAJOR 1 must publish to hgnc_withdrawn_v1, not ${destination.table}")

  override val dbToCreate: List[String] = List(destination.table.map(_.database).get)
  override val dsToClean: List[DatasetConf] = List(destination)

  "transform" should "give the merge destination, the several destinations of a split and nothing for a withdrawal" in {
    val j = job()

    val result = j.transformSingle(j.extract()).as[NormalizedHgncWithdrawn].collect()

    result should contain theSameElementsAs Seq(
      NormalizedHgncWithdrawn(),
      NormalizedHgncWithdrawn(
        hgnc_id = Some("HGNC:1871"),
        withdrawn_symbol = Some("CFAG"),
        merged_into_hgnc_ids = Some(Seq("HGNC:10498", "HGNC:10499")),
        merged_into_symbols = Some(Seq("S100A8", "S100A9"))
      ),
      NormalizedHgncWithdrawn(
        hgnc_id = Some("HGNC:1531"),
        withdrawn_symbol = Some("CBBM"),
        merged_into_hgnc_ids = Some(Seq("HGNC:4206", "HGNC:9936")),
        merged_into_symbols = Some(Seq("OPN1MW", "OPN1LW"))
      ),
      NormalizedHgncWithdrawn(
        hgnc_id = Some("HGNC:1"),
        status = Some("Entry Withdrawn"),
        withdrawn_symbol = Some("A12M1"),
        merged_into_hgnc_ids = None,
        merged_into_symbols = None
      )
    )
  }

  it should "fail when the header is not the expected one" in {
    val raw = job().extract()(source.id).withColumnRenamed("STATUS", "status")

    val e = intercept[IllegalArgumentException](job().transformSingle(Map(source.id -> raw)))

    e.getMessage should include("header")
  }

  it should "fail when a column is missing" in {
    val raw = job().extract()(source.id).drop("WITHDRAWN_SYMBOL")

    intercept[IllegalArgumentException](job().transformSingle(Map(source.id -> raw)))
  }

  it should "fail when a status is not Merged/Split or Entry Withdrawn" in {
    val raw = job().extract()(source.id).withColumn("STATUS", lit("Approved"))

    val e = intercept[IllegalArgumentException](job().transformSingle(Map(source.id -> raw)))

    e.getMessage should include("Approved")
  }

  private val tableName: String = destination.table.map(_.fullName).get
  private def onBranch(branch: String) = spark.read.option("branch", branch).table(tableName).as[NormalizedHgncWithdrawn]

  "load" should "publish the version to its own branch and leave main empty" in {
    val firstLoad = Seq(NormalizedHgncWithdrawn())
    val secondLoad = Seq(NormalizedHgncWithdrawn(), NormalizedHgncWithdrawn(hgnc_id = Some("HGNC:1")))

    job("test").loadSingle(firstLoad.toDF())
    onBranch("test").collect() should contain theSameElementsAs firstLoad

    job("test").loadSingle(secondLoad.toDF())
    onBranch("test").collect() should contain theSameElementsAs secondLoad

    withClue("main must stay empty, consumers read the dataset_version branch: ") {
      spark.table(tableName).count() shouldBe 0
    }
  }
}
