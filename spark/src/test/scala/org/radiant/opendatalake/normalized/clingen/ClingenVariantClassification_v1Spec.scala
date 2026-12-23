package org.radiant.opendatalake.normalized.clingen

import bio.ferlab.datalake.commons.config.DatasetConf
import bio.ferlab.datalake.testutils.TestETLContext
import org.apache.spark.sql.DataFrame
import org.radiant.opendatalake.testutils.{CleanUpBeforeAll, CreateDatabasesBeforeAll, SparkSpec}

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.sql.Date

class ClingenVariantClassification_v1Spec extends SparkSpec with CreateDatabasesBeforeAll with CleanUpBeforeAll {

  import spark.implicits._

  private val erepo: DatasetConf = conf.getDataset("raw_clingen_erepo")
  private val registry: DatasetConf = conf.getDataset("raw_clingen_allele_registry_clinvar")
  private val rawStorage = getClass.getResource("/raw/landing").getPath

  private def job(version: String = "2026-12-23") =
    ClingenVariantClassification_v1(TestETLContext(), version = version, rawStorage = rawStorage, tablePrefix = "clingen_variant_classification")

  private val destination: DatasetConf = job().mainDestination
  assert(destination.table.map(_.name).contains("clingen_variant_classification_v1"), s"MAJOR 1 must publish to clingen_variant_classification_v1, not ${destination.table}")

  override val dbToCreate: List[String] = List(destination.table.map(_.database).get)
  override val dsToClean: List[DatasetConf] = List(destination)

  private def fixture(file: String) =
    new String(Files.readAllBytes(Paths.get(rawStorage, s"clingen_erepo/2026-12-23/$file")), StandardCharsets.UTF_8)
  private val exportFixture = fixture("erepo.tsv")
  private val registryFixture = fixture("allele_registry_clinvar.tsv")
  private def bytes(content: String) = Seq(content.getBytes(StandardCharsets.UTF_8)).toDF("content")
  private def rawOf(exportContent: String = exportFixture, registryContent: String = registryFixture): Map[String, DataFrame] =
    Map(erepo.id -> bytes(exportContent), registry.id -> bytes(registryContent))

  private def classifications: Map[String, ClingenVariantClassification] = {
    val j = job()
    j.transformSingle(j.extract()).as[ClingenVariantClassification].collect().map(c => c.uuid -> c).toMap
  }

  "transform" should "keep one row per classification with a Variation ID and type every column" in {
    classifications should have size 11
    classifications("89f04437-ed5d-4735-8c4a-a9b1d91d10ea") shouldBe ClingenVariantClassification(
      uuid = "89f04437-ed5d-4735-8c4a-a9b1d91d10ea",
      variation_id = 586,
      caid = Some("CA114360"),
      variation_name = Some("NM_000277.2(PAH):c.1A>G (p.Met1Val)"),
      hgvs = Seq("NM_000277.2:c.1A>G", "NC_000012.12:g.102917130T>C", "CM000674.2:g.102917130T>C"),
      symbol = "PAH",
      disease = "phenylketonuria",
      mondo_id = "MONDO:0009861",
      moi = Some("Autosomal recessive inheritance"),
      classification = "Pathogenic",
      criteria = Seq("PM3", "PS3", "PP4_Moderate", "PM2"),
      pmids = Seq(2574002L, 9450897L),
      expert_panel = "Phenylketonuria VCEP",
      approval_date = Date.valueOf("2019-03-23"),
      published_date = Date.valueOf("2019-05-10"),
      retracted = false,
      url = "https://erepo.genome.network/evrepo/ui/classification/CA114360/MONDO:0009861/006"
    )
  }

  it should "keep the criteria as published, strengths included" in {
    classifications("a0f4f502-3d14-496e-92b6-b2160d5d9013").criteria shouldBe Seq("PM3_Very Strong", "PP4_Moderate", "PVS1")
    classifications("88dbea59-2fc0-49e6-9200-9a675d39f17a").criteria shouldBe Seq("BS1", "BS2_Stand Alone")
    classifications("1c091a56-7fdb-41a4-9573-e48254ef08b7").criteria shouldBe empty
  }

  it should "give empty pmids when none and keep the order of first appearance" in {
    classifications("88dbea59-2fc0-49e6-9200-9a675d39f17a").pmids shouldBe empty
    classifications("a0f4f502-3d14-496e-92b6-b2160d5d9013").pmids shouldBe Seq(26322415L, 15503242L, 9860305L, 1301187L, 2816939L)
    classifications("d17e80c8-80c5-44fe-99c2-89e6417eb017").pmids shouldBe Seq(11102979L)
  }

  it should "keep retracted classifications with their flag" in {
    classifications.values.filter(_.retracted).map(_.uuid) should contain theSameElementsAs Seq(
      "88dbea59-2fc0-49e6-9200-9a675d39f17a",
      "d17e80c8-80c5-44fe-99c2-89e6417eb017"
    )
  }

  it should "give null for a - Allele Registry Id, an empty variation name and an empty mode of inheritance" in {
    classifications("3e2a9116-5417-4772-b792-45d0463dc138").caid shouldBe None
    classifications("99c1aff1-c37d-4471-90f9-86d122e11e34").variation_name shouldBe None
    classifications("458d2d78-e20e-4916-a70b-7ea43611edcf").moi shouldBe None
  }

  it should "take the Variation ID of the Allele Registry for a - row and drop a row with neither" in {
    val resolved = classifications("deb05865-1cb0-4972-95ae-59e2da8df3a4")
    resolved.variation_id shouldBe 1065381
    resolved.caid shouldBe Some("CA16020876")
    classifications should not contain key("9ffeebb5-c4e1-48c9-8640-d8d6b0df1676")
  }

  it should "keep every classification of a variant with several" in {
    classifications.values.filter(_.variation_id == 133207).map(_.mondo_id) should contain theSameElementsAs Seq(
      "MONDO:0007783",
      "MONDO:0100150"
    )
  }

  it should "fail when the export header differs from the expected columns" in {
    val e = intercept[IllegalArgumentException](job().transformSingle(rawOf(exportContent = exportFixture.replace("\tUuid\n", "\tUUID\n"))))

    e.getMessage should include("header")
  }

  it should "fail when a column is added to the export" in {
    val e = intercept[IllegalArgumentException](job().transformSingle(rawOf(exportContent = exportFixture.replace("\tUuid\n", "\tUuid\tNew\n"))))

    e.getMessage should include("header")
  }

  it should "fail when an export row has another number of cells" in {
    val removed = exportFixture.replace("\t89f04437-ed5d-4735-8c4a-a9b1d91d10ea", "")
    val e = intercept[IllegalArgumentException](job().transformSingle(rawOf(exportContent = removed)))

    e.getMessage should include("does not have 20 cells")
  }

  it should "fail when the Allele Registry file header differs" in {
    val e = intercept[IllegalArgumentException](job().transformSingle(rawOf(registryContent = registryFixture.replace("caid\t", "allele\t"))))

    e.getMessage should include("header")
  }

  it should "fail on a Retracted value other than true or false" in {
    val e = intercept[IllegalArgumentException](
      job().transformSingle(rawOf(exportContent = exportFixture.replace("\ttrue\thttps://erepo.genome.network/evrepo/ui/classification/CA199322", "\tyes\thttps://erepo.genome.network/evrepo/ui/classification/CA199322")))
    )

    e.getMessage should include("'yes'")
  }

  it should "fail when the export has no classification" in {
    val headerOnly = exportFixture.split("\n").head + "\n"
    val e = intercept[IllegalArgumentException](job().transformSingle(rawOf(exportContent = headerOnly)))

    e.getMessage should include("has no classification")
  }

  it should "fail when two classifications have the same Uuid" in {
    val lines = exportFixture.split("\n")
    val duplicated = (lines :+ lines(1)).mkString("", "\n", "\n")
    val e = intercept[IllegalArgumentException](job().transformSingle(rawOf(exportContent = duplicated)))

    e.getMessage should include("Uuid is not unique: 89f04437-ed5d-4735-8c4a-a9b1d91d10ea")
  }

  private val tableName: String = destination.table.map(_.fullName).get
  private def onBranch(branch: String) = spark.read.option("branch", branch).table(tableName).as[ClingenVariantClassification]

  "load" should "publish the version to its own branch and leave main empty" in {
    val all = classifications.values.toSeq.sortBy(_.uuid)
    val firstLoad = all.take(1)
    val secondLoad = all.take(3)

    job("test").loadSingle(firstLoad.toDF())
    onBranch("test").collect() should contain theSameElementsAs firstLoad

    job("test").loadSingle(secondLoad.toDF())
    onBranch("test").collect() should contain theSameElementsAs secondLoad

    withClue("main must stay empty, consumers read the dataset_version branch: ") {
      spark.table(tableName).count() shouldBe 0
    }
  }
}
