package org.radiant.opendatalake.normalized.clingen

import bio.ferlab.datalake.commons.config.DatasetConf
import bio.ferlab.datalake.testutils.TestETLContext
import org.apache.spark.sql.DataFrame
import org.radiant.opendatalake.testutils.{CleanUpBeforeAll, CreateDatabasesBeforeAll, SparkSpec}

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.sql.Date

class ClingenDosageRegion_v1Spec extends SparkSpec with CreateDatabasesBeforeAll with CleanUpBeforeAll {

  import spark.implicits._

  private val source: DatasetConf = conf.getDataset("raw_clingen_dosage_region")
  private val rawStorage = getClass.getResource("/raw/landing").getPath

  private def job(version: String = "2026-12-15") =
    ClingenDosageRegion_v1(TestETLContext(), version = version, rawStorage = rawStorage, tablePrefix = "clingen_dosage_region")

  private val destination: DatasetConf = job().mainDestination
  assert(destination.table.map(_.name).contains("clingen_dosage_region_v1"), s"MAJOR 1 must publish to clingen_dosage_region_v1, not ${destination.table}")

  override val dbToCreate: List[String] = List(destination.table.map(_.database).get)
  override val dsToClean: List[DatasetConf] = List(destination)

  private val fixture = new String(Files.readAllBytes(Paths.get(rawStorage, "clingen_dosage/2026-12-15/ClinGen_region_curation_list_GRCh38.tsv")), StandardCharsets.UTF_8)
  private def rawOf(content: String): Map[String, DataFrame] = Map(source.id -> Seq(content.getBytes(StandardCharsets.UTF_8)).toDF("content"))

  private def regions = {
    val j = job()
    j.transformSingle(j.extract()).as[ClingenDosageRegion].collect().map(r => r.isca_id -> r).toMap
  }

  "transform" should "keep one row per located region and drop the tbd ones" in {
    regions.keySet shouldBe Set("ISCA-46294", "ISCA-46757", "ISCA-46287", "ISCA-46758")
    regions("ISCA-46294") shouldBe ClingenDosageRegion(
      "ISCA-46294",
      "22q11.2 recurrent region (distal type III, D-G, D-H, E-H, F-H, or F-G) (includes SMARCB1)",
      Some("22q11.23"), "22", 23489015L, 24236853L, Some(3), Some(1), Some(Date.valueOf("2025-12-08"))
    )
  }

  it should "give null for an empty score or cytoband and keep a 0 score" in {
    regions("ISCA-46287").hi_score shouldBe None
    regions("ISCA-46758").cytoband shouldBe None
    regions("ISCA-46757").hi_score shouldBe Some(0)
  }

  it should "fail when the header differs from the expected columns" in {
    val e = intercept[IllegalArgumentException](job().transformSingle(rawOf(fixture.replace("#ISCA ID\t", "#ISCA\t"))))

    e.getMessage should include("header")
  }

  it should "fail on a location that is neither tbd nor chr:start-end" in {
    val e = intercept[IllegalArgumentException](job().transformSingle(rawOf(fixture.replace("\ttbd\t", "\tchr19:unknown\t"))))

    e.getMessage should include("chr19:unknown")
  }

  private val tableName: String = destination.table.map(_.fullName).get
  private def onBranch(branch: String) = spark.read.option("branch", branch).table(tableName).as[ClingenDosageRegion]

  "load" should "publish the version to its own branch and leave main empty" in {
    val region = ClingenDosageRegion("ISCA-46757", "21q21.3 region (includes APP)", Some("21q21.3"), "21", 25734570L, 26573286L, Some(0), Some(3), None)
    val firstLoad = Seq(region)
    val secondLoad = Seq(region, region.copy(isca_id = "ISCA-46294"))

    job("test").loadSingle(firstLoad.toDF())
    onBranch("test").collect() should contain theSameElementsAs firstLoad

    job("test").loadSingle(secondLoad.toDF())
    onBranch("test").collect() should contain theSameElementsAs secondLoad

    withClue("main must stay empty, consumers read the dataset_version branch: ") {
      spark.table(tableName).count() shouldBe 0
    }
  }
}
