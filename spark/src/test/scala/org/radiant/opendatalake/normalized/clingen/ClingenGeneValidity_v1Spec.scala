package org.radiant.opendatalake.normalized.clingen

import bio.ferlab.datalake.commons.config.DatasetConf
import bio.ferlab.datalake.testutils.TestETLContext
import org.apache.spark.sql.DataFrame
import org.radiant.opendatalake.testutils.{CleanUpBeforeAll, CreateDatabasesBeforeAll, SparkSpec}

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.sql.Date

class ClingenGeneValidity_v1Spec extends SparkSpec with CreateDatabasesBeforeAll with CleanUpBeforeAll {

  import spark.implicits._

  private val source: DatasetConf = conf.getDataset("raw_clingen_gene_validity")
  private val rawStorage = getClass.getResource("/raw/landing").getPath

  private def job(version: String = "2026-12-23") =
    ClingenGeneValidity_v1(TestETLContext(), version = version, rawStorage = rawStorage, tablePrefix = "clingen_gene_validity")

  private val destination: DatasetConf = job().mainDestination
  assert(destination.table.map(_.name).contains("clingen_gene_validity_v1"), s"MAJOR 1 must publish to clingen_gene_validity_v1, not ${destination.table}")

  override val dbToCreate: List[String] = List(destination.table.map(_.database).get)
  override val dsToClean: List[DatasetConf] = List(destination)

  private val fixture = new String(Files.readAllBytes(Paths.get(rawStorage, "clingen_gene_validity/2026-12-23/gene-validity.csv")), StandardCharsets.UTF_8)
  private def rawOf(content: String): Map[String, DataFrame] = Map(source.id -> Seq(content.getBytes(StandardCharsets.UTF_8)).toDF("content"))

  private def curations: Seq[ClingenGeneValidity] = {
    val j = job()
    j.transformSingle(j.extract()).as[ClingenGeneValidity].collect().toSeq
  }

  "transform" should "keep one row per curation, from the row after the header" in {
    val rows = curations
    rows should have size 12
    rows.map(_.curation_id).distinct should have size 12
    rows.head shouldBe ClingenGeneValidity(
      curation_id = "CGGV:assertion_92de3832-c272-4993-8586-288c6331dec2-2024-03-14T160000.000Z",
      symbol = "AARS1",
      hgnc_id = "HGNC:20",
      disease_label = "Charcot-Marie-Tooth disease axonal type 2N",
      mondo_id = "MONDO:0013212",
      moi = "AD",
      sop = "SOP10",
      classification = "Definitive",
      classification_date = Date.valueOf("2024-03-14"),
      expert_panel = "Charcot-Marie-Tooth Disease Gene Curation Expert Panel",
      report_url = "https://search.clinicalgenome.org/kb/gene-validity/CGGV:assertion_92de3832-c272-4993-8586-288c6331dec2-2024-03-14T160000.000Z"
    )
  }

  it should "keep every curation of a gene with several" in {
    curations.filter(_.symbol == "AARS1").map(c => (c.mondo_id, c.classification)) should contain theSameElementsAs Seq(
      ("MONDO:0013212", "Definitive"),
      ("MONDO:1010132", "Limited"),
      ("MONDO:0014593", "Definitive")
    )
  }

  it should "read the date of both timestamp formats and keep quoted commas" in {
    val alms1 = curations.find(_.symbol == "ALMS1").get
    alms1.classification_date shouldBe Date.valueOf("2017-02-10")
    alms1.curation_id shouldBe "CGGCIEX:assertion_6238"
    curations.find(_.symbol == "ACAT2").get.classification_date shouldBe Date.valueOf("2021-01-25")
    curations.find(_.symbol == "ABCB6").get.disease_label shouldBe "microphthalmia, isolated, with coloboma 7"
  }

  it should "fail when the header differs from the expected columns" in {
    val e = intercept[IllegalArgumentException](job().transformSingle(rawOf(fixture.replace("\"GCEP\"", "\"EXPERT PANEL\""))))

    e.getMessage should include("header")
  }

  it should "fail when a column is added to the header" in {
    val e = intercept[IllegalArgumentException](job().transformSingle(rawOf(fixture.replace("\"GCEP\"\n", "\"GCEP\",\"NEW\"\n"))))

    e.getMessage should include("header")
  }

  it should "fail when a row has another number of cells" in {
    val added = fixture.replace("\"Hearing Loss Gene Curation Expert Panel\"\n", "\"Hearing Loss Gene Curation Expert Panel\",\"extra\"\n")
    val e = intercept[IllegalArgumentException](job().transformSingle(rawOf(added)))

    e.getMessage should include("does not have 10 cells")
  }

  it should "fail on a classification date that is not a date" in {
    val e = intercept[IllegalArgumentException](job().transformSingle(rawOf(fixture.replace("\"2017-02-10T00:00:00\"", "\"Feb 10, 2017\""))))

    e.getMessage should include("Feb 10, 2017")
  }

  it should "fail when the file has no curation" in {
    val headerOnly = fixture.split("\n").take(6).mkString("", "\n", "\n")
    val e = intercept[IllegalArgumentException](job().transformSingle(rawOf(headerOnly)))

    e.getMessage should include("has no curation")
  }

  it should "fail when two rows have the same curation id" in {
    val lines = fixture.split("\n")
    val duplicated = (lines :+ lines(6)).mkString("", "\n", "\n")
    val e = intercept[IllegalArgumentException](job().transformSingle(rawOf(duplicated)))

    e.getMessage should include("curation id is not unique: CGGV:assertion_92de3832")
  }

  private val tableName: String = destination.table.map(_.fullName).get
  private def onBranch(branch: String) = spark.read.option("branch", branch).table(tableName).as[ClingenGeneValidity]

  "load" should "publish the version to its own branch and leave main empty" in {
    val firstLoad = curations.take(1)
    val secondLoad = curations.take(3)

    job("test").loadSingle(firstLoad.toDF())
    onBranch("test").collect() should contain theSameElementsAs firstLoad

    job("test").loadSingle(secondLoad.toDF())
    onBranch("test").collect() should contain theSameElementsAs secondLoad

    withClue("main must stay empty, consumers read the dataset_version branch: ") {
      spark.table(tableName).count() shouldBe 0
    }
  }
}
