package org.radiant.opendatalake.normalized.orphanet

import bio.ferlab.datalake.commons.config.DatasetConf
import bio.ferlab.datalake.testutils.TestETLContext
import org.apache.spark.sql.DataFrame
import org.radiant.opendatalake.testutils.{CleanUpBeforeAll, CreateDatabasesBeforeAll, SparkSpec}

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}

class Orphanet_v2Spec extends SparkSpec with CreateDatabasesBeforeAll with CleanUpBeforeAll {

  import spark.implicits._

  private val geneAssociation: DatasetConf = conf.getDataset("raw_orphanet_gene_association")
  private val diseaseHistory: DatasetConf = conf.getDataset("raw_orphanet_disease_history")
  private val rawStorage = getClass.getResource("/raw/landing").getPath
  private val release = "1.15_2026-12-13"

  private def job = Orphanet_v2(TestETLContext(), version = release, rawStorage = rawStorage, tablePrefix = "orphanet")

  private val destination: DatasetConf = job.mainDestination
  assert(
    destination.table.map(_.name).contains("orphanet_v2"),
    s"MAJOR 2 must publish to orphanet_v2, not ${destination.table}"
  )

  override val dbToCreate: List[String] = List(destination.table.map(_.database).get)
  override val dsToClean: List[DatasetConf] = List(destination)

  private def fixture(file: String) =
    new String(Files.readAllBytes(Paths.get(rawStorage, "orphanet", release, file)), StandardCharsets.UTF_8)
  private val product6 = fixture("en_product6.xml")
  private val product9 = fixture("en_product9_ages.xml")

  private def transform(product6: String = product6, product9: String = product9): Seq[OrphanetGeneDisorder] = {
    def raw(content: String): DataFrame = Seq(content.getBytes(StandardCharsets.UTF_8)).toDF("content")
    job.transformSingle(Map(geneAssociation.id -> raw(product6), diseaseHistory.id -> raw(product9)))
      .as[OrphanetGeneDisorder].collect().toSeq
  }

  private def failure(product6: String = product6, product9: String = product9): String =
    intercept[IllegalArgumentException](transform(product6, product9)).getMessage

  private def replaced(text: String, from: String, to: String): String = {
    text should include(from)
    text.replace(from, to)
  }

  private val withoutDisorders = """<NJDBOR version="1.15 [2026-12-13]"><DisorderList count="0"></DisorderList></NJDBOR>"""

  "transform" should "read every column of an association from the landed files" in {
    val j = job
    val rows = j.transformSingle(j.extract()).as[OrphanetGeneDisorder].collect()

    rows.filter(_.orpha_code == 447) shouldBe Array(OrphanetGeneDisorder(
      orpha_code = 447,
      disorder_id = 401231,
      expert_link = "https://www.orpha.net/consor/cgi-bin/OC_Exp.php?lng=en&Expert=447",
      name = "Paroxysmal nocturnal hemoglobinuria",
      disorder_type_id = 358,
      disorder_type_name = "Disease",
      disorder_group_id = 394,
      disorder_group_name = "Disorder",
      gene_source_of_validation = "22305531[PMID]",
      gene_id = 663407,
      gene_symbol = "PIGA",
      gene_name = "phosphatidylinositol glycan anchor biosynthesis class A",
      gene_synonym_list = Seq(
        "paroxysmal nocturnal hemoglobinuria",
        "GPI3 (SPT14) homolog (S. cerevisiae)",
        "PIG-A",
        "GPI3",
        "Phosphatidylinositol N-acetylglucosaminyltransferase subunit A"
      ),
      ensembl_gene_id = Some("ENSG00000165195"),
      HGNC_gene_id = Some("8957"),
      omim_gene_id = Some("311770"),
      reactome_gene_id = Some("P37287"),
      swiss_prot_gene_id = Some("P37287"),
      association_type = "Disease-causing somatic mutation(s) in",
      association_type_id = 204,
      gene_locus_id = Some(652504),
      gene_locus = Some("Xp22.2"),
      average_age_of_onset = Some(Seq("All ages")),
      type_of_inheritance = Some(Seq("Not applicable"))
    ))
  }

  it should "keep one row per association and skip those without a gene" in {
    transform().map(r => (r.orpha_code, r.gene_symbol, r.association_type_id)) should contain theSameElementsAs Seq(
      (447L, "PIGA", 204L),
      (562L, "GNAS", 204L),
      (1040L, "MMP9", 206L),
      (1040L, "MMP13", 214L),
      (1040L, "MMP13", 206L),
      (251601L, "IDH2", 210L)
    )
  }

  it should "keep every onset age and inheritance of a disorder, and null when product9 lacks it" in {
    val rows = transform()

    val several = rows.find(_.orpha_code == 1040).get
    several.average_age_of_onset shouldBe Some(Seq("Infancy", "Neonatal"))
    several.type_of_inheritance shouldBe Some(Seq("Autosomal dominant", "Autosomal recessive"))

    val absent = rows.find(_.orpha_code == 251601).get
    absent.average_age_of_onset shouldBe None
    absent.type_of_inheritance shouldBe None
  }

  it should "keep the first reference of a source, and null without one" in {
    transform().find(_.gene_symbol == "GNAS").get.swiss_prot_gene_id shouldBe Some("P84996")
    transform(product6 = replaced(product6, "<Source>HGNC</Source>", "<Source>Other</Source>")).flatMap(_.HGNC_gene_id) shouldBe empty
  }

  it should "publish the synonym symbols and names, not the previous ones" in {
    val rows = transform(product6 = """<NJDBOR><DisorderList><Disorder id=":1"><Name>d</Name><OrphaCode>2</OrphaCode>
      <DisorderType id=":3"/><DisorderGroup id=":4"/><DisorderGeneAssociationList><DisorderGeneAssociation>
      <Type id=":5"><Name>t</Name></Type><Gene id=":6"><Smb>G</Smb>
      <SynonymSymbolList><SynonymSymbol>S1</SynonymSymbol></SynonymSymbolList>
      <SynonymNameList><SynonymName>n1</SynonymName></SynonymNameList>
      <PreviousSymbolList><PreviousSymbol>P1</PreviousSymbol></PreviousSymbolList>
      <PreviousNameList><PreviousName>p1</PreviousName></PreviousNameList>
      </Gene></DisorderGeneAssociation></DisorderGeneAssociationList></Disorder></DisorderList></NJDBOR>""")

    rows.map(_.gene_synonym_list) shouldBe Seq(Seq("S1", "n1"))
    rows.map(_.gene_locus) shouldBe Seq(None)
  }

  it should "fail on the old root element in either file" in {
    failure(product6 = product6.replace("NJDBOR", "JDBOR")) should include("root element is <JDBOR>")
    failure(product9 = product9.replace("NJDBOR", "JDBOR")) should include("root element is <JDBOR>")
  }

  it should "fail when either file has no disorder" in {
    failure(product6 = withoutDisorders) should include("raw_orphanet_gene_association has no disorder")
    failure(product9 = withoutDisorders) should include("raw_orphanet_disease_history has no disorder")
  }

  it should "fail when no association names a gene" in {
    failure(product6 = product6.replace("DisorderGeneAssociationList", "Renamed")) should include("no gene association")
  }

  it should "fail on an id that is not numeric after its prefix" in {
    failure(product6 = replaced(product6, "\":663407\"", "\":x663407\"")) should include("Gene id ':x663407' is not numeric")
  }

  it should "fail when a gene has no symbol" in {
    failure(product6 = replaced(product6, "<Smb>PIGA</Smb>", "")) should include("Gene symbol is missing")
  }

  "load" should "publish the version to its own branch and leave main empty" in {
    val j = job
    val rows = j.transformSingle(j.extract())
    j.loadSingle(rows)

    val table = destination.table.map(_.fullName).get
    spark.read.option("branch", release).table(table).as[OrphanetGeneDisorder].collect() should
      contain theSameElementsAs rows.as[OrphanetGeneDisorder].collect()
    withClue("main must stay empty — consumers read the dataset_version branch: ") {
      spark.table(table).count() shouldBe 0
    }
  }
}
