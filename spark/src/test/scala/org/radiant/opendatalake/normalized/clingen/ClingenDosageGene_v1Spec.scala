package org.radiant.opendatalake.normalized.clingen

import bio.ferlab.datalake.commons.config.DatasetConf
import bio.ferlab.datalake.testutils.TestETLContext
import org.apache.spark.sql.DataFrame
import org.radiant.opendatalake.testutils.{CleanUpBeforeAll, CreateDatabasesBeforeAll, SparkSpec}

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.sql.Date

class ClingenDosageGene_v1Spec extends SparkSpec with CreateDatabasesBeforeAll with CleanUpBeforeAll {

  import spark.implicits._

  private val source: DatasetConf = conf.getDataset("raw_clingen_dosage_gene")
  private val rawStorage = getClass.getResource("/raw/landing").getPath

  private def job(version: String = "2026-12-15") =
    ClingenDosageGene_v1(TestETLContext(), version = version, rawStorage = rawStorage, tablePrefix = "clingen_dosage_gene")

  private val destination: DatasetConf = job().mainDestination
  assert(destination.table.map(_.name).contains("clingen_dosage_gene_v1"), s"MAJOR 1 must publish to clingen_dosage_gene_v1, not ${destination.table}")

  override val dbToCreate: List[String] = List(destination.table.map(_.database).get)
  override val dsToClean: List[DatasetConf] = List(destination)

  private val fixture = new String(Files.readAllBytes(Paths.get(rawStorage, "clingen_dosage/2026-12-15/ClinGen_gene_curation_list_GRCh38.tsv")), StandardCharsets.UTF_8)
  private def rawOf(content: String): Map[String, DataFrame] = Map(source.id -> Seq(content.getBytes(StandardCharsets.UTF_8)).toDF("content"))

  private def genes = {
    val j = job()
    j.transformSingle(j.extract()).as[ClingenDosageGene].collect().map(g => g.symbol -> g).toMap
  }

  "transform" should "keep one row per gene, remove chr and type the positions, scores and date" in {
    genes should have size 6
    genes("A4GALT") shouldBe ClingenDosageGene("A4GALT", 53947, Some("22q13.2"), "22", 42692121L, 42721301L, Some(30), Some(0), Some(Date.valueOf("2014-12-11")))
    genes("MECP2").chromosome shouldBe "X"
  }

  it should "give null for Not yet evaluated and keep 0, 40 and -1" in {
    genes("AARS2").ts_score shouldBe None
    genes("AAGAB").ts_score shouldBe Some(0)
    genes("BPHL").hi_score shouldBe Some(40)
    genes("VCAN").ts_score shouldBe Some(-1)
  }

  it should "fail when the header differs from the expected columns" in {
    val e = intercept[IllegalArgumentException](job().transformSingle(rawOf(fixture.replace("\tGene ID\t", "\tNCBI Gene ID\t"))))

    e.getMessage should include("header")
  }

  it should "fail when a column is added" in {
    val added = fixture.replace("\tTriplosensitivity Disease ID\n", "\tTriplosensitivity Disease ID\tNew\n")

    intercept[IllegalArgumentException](job().transformSingle(rawOf(added)))
  }

  private val tableName: String = destination.table.map(_.fullName).get
  private def onBranch(branch: String) = spark.read.option("branch", branch).table(tableName).as[ClingenDosageGene]

  "load" should "publish the version to its own branch and leave main empty" in {
    val gene = ClingenDosageGene("MECP2", 4204, Some("Xq28"), "X", 154021573L, 154097717L, Some(3), Some(0), Some(Date.valueOf("2021-02-22")))
    val firstLoad = Seq(gene)
    val secondLoad = Seq(gene, gene.copy(symbol = "VCAN", ncbi_gene_id = 1462))

    job("test").loadSingle(firstLoad.toDF())
    onBranch("test").collect() should contain theSameElementsAs firstLoad

    job("test").loadSingle(secondLoad.toDF())
    onBranch("test").collect() should contain theSameElementsAs secondLoad

    withClue("main must stay empty, consumers read the dataset_version branch: ") {
      spark.table(tableName).count() shouldBe 0
    }
  }
}
