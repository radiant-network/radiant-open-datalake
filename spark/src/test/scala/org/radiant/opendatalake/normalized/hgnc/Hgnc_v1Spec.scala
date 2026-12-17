package org.radiant.opendatalake.normalized.hgnc

import bio.ferlab.datalake.commons.config.DatasetConf
import bio.ferlab.datalake.testutils.TestETLContext
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.functions.lit
import org.radiant.opendatalake.testutils.{CleanUpBeforeAll, CreateDatabasesBeforeAll, SparkSpec}

import java.sql.Date

case class NormalizedHgnc(hgnc_id: Option[String] = Some("HGNC:5"),
                          symbol: Option[String] = Some("A1BG"),
                          name: Option[String] = Some("alpha-1-B glycoprotein"),
                          locus_group: Option[String] = Some("protein-coding gene"),
                          locus_type: Option[String] = Some("gene with protein product"),
                          status: Option[String] = Some("Approved"),
                          cytoband: Option[String] = Some("19q13.43"),
                          prev_symbol: Option[Seq[String]] = None,
                          alias_symbol: Option[Seq[String]] = None,
                          prev_name: Option[Seq[String]] = None,
                          alias_name: Option[Seq[String]] = None,
                          gene_group: Option[Seq[String]] = None,
                          gene_group_id: Option[Seq[Int]] = None,
                          entrez_id: Option[Int] = Some(1),
                          ensembl_gene_id: Option[String] = Some("ENSG00000121410"),
                          mane_select_ensembl_id: Option[String] = Some("ENST00000263100.8"),
                          mane_select_refseq_id: Option[String] = Some("NM_130786.4"),
                          refseq_accession: Option[Seq[String]] = None,
                          omim_id: Option[Seq[String]] = None,
                          uniprot_ids: Option[Seq[String]] = None,
                          ccds_id: Option[Seq[String]] = None,
                          orphanet: Option[Int] = None,
                          date_approved_reserved: Option[Date] = None,
                          date_modified: Option[Date] = None)

class Hgnc_v1Spec extends SparkSpec with CreateDatabasesBeforeAll with CleanUpBeforeAll {

  import spark.implicits._

  private val source: DatasetConf = conf.getDataset("raw_hgnc_complete_set")
  private val rawStorage = getClass.getResource("/raw/landing").getPath

  private def job(version: String = "2026-12-04") = Hgnc_v1(TestETLContext(), version = version, rawStorage = rawStorage, tablePrefix = "hgnc")

  private val destination: DatasetConf = job().mainDestination
  assert(destination.table.map(_.name).contains("hgnc_v1"), s"MAJOR 1 must publish to hgnc_v1, not ${destination.table}")

  override val dbToCreate: List[String] = List(destination.table.map(_.database).get)
  override val dsToClean: List[DatasetConf] = List(destination)

  private def transformed(version: String) = {
    val j = job(version)
    j.transformSingle(j.extract()).as[NormalizedHgnc].collect().map(g => g.hgnc_id.get -> g).toMap
  }

  "transform" should "type the columns, split the lists and the MANE pair" in {
    val genes = transformed("2026-12-04")

    genes should have size 8
    genes("HGNC:5") shouldBe NormalizedHgnc(
      date_approved_reserved = Some(Date.valueOf("1989-06-30")),
      date_modified = Some(Date.valueOf("2023-01-20")),
      gene_group = Some(Seq("Immunoglobulin like domain containing")),
      gene_group_id = Some(Seq(594)),
      refseq_accession = Some(Seq("NM_130786")),
      omim_id = Some(Seq("138670")),
      uniprot_ids = Some(Seq("P04217")),
      ccds_id = Some(Seq("CCDS12976"))
    )
    genes("HGNC:34").orphanet shouldBe Some(117623)
  }

  it should "keep every previous symbol of a gene" in {
    transformed("2026-12-04")("HGNC:37133").prev_symbol shouldBe Some(Seq("NCRNA00181", "A1BGAS", "A1BG-AS"))
  }

  it should "leave the Ensembl id and the MANE pair null for a gene without them" in {
    val aavs1 = transformed("2026-12-04")("HGNC:22")

    aavs1.ensembl_gene_id shouldBe None
    aavs1.mane_select_ensembl_id shouldBe None
    aavs1.mane_select_refseq_id shouldBe None
    aavs1.entrez_id shouldBe Some(17)
  }

  it should "read a release whose header has an extra column, by name" in {
    val genes = transformed("2025-05-06")

    genes should have size 9
    genes("HGNC:31038").ensembl_gene_id shouldBe Some("ENSG00000002079")
    genes("HGNC:31038").entrez_id shouldBe Some(84176)
  }

  it should "fail when a gene is not Approved" in {
    val raw = job().extract()(source.id).withColumn("status", lit("Entry Withdrawn"))

    val e = intercept[IllegalArgumentException](job().transformSingle(Map(source.id -> raw)))

    e.getMessage should include("Entry Withdrawn")
  }

  it should "fail when an hgnc_id occurs more than once" in {
    val raw = job().extract()(source.id)
    val duplicated = raw.union(raw.filter($"hgnc_id".isin("HGNC:5", "HGNC:34")))

    val e = intercept[IllegalArgumentException](job().transformSingle(Map(source.id -> duplicated)))

    e.getMessage should include("more than once: HGNC:34, HGNC:5")
    e.getMessage should not include "HGNC:22"
  }

  it should "fail when a loaded column is missing from the file" in {
    val raw = job().extract()(source.id).drop("mane_select")

    intercept[AnalysisException](job().transformSingle(Map(source.id -> raw)).collect())
  }

  private val tableName: String = destination.table.map(_.fullName).get
  private def onBranch(branch: String) = spark.read.option("branch", branch).table(tableName).as[NormalizedHgnc]

  "load" should "publish the version to its own branch and leave main empty" in {
    val firstLoad = Seq(NormalizedHgnc(symbol = Some("GENE1")))
    val secondLoad = Seq(NormalizedHgnc(symbol = Some("GENE1")), NormalizedHgnc(symbol = Some("GENE2")))

    job("test").loadSingle(firstLoad.toDF())
    onBranch("test").collect() should contain theSameElementsAs firstLoad

    job("test").loadSingle(secondLoad.toDF())
    onBranch("test").collect() should contain theSameElementsAs secondLoad

    withClue("main must stay empty, consumers read the dataset_version branch: ") {
      spark.table(tableName).count() shouldBe 0
    }
  }
}
