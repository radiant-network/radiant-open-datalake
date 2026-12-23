package org.radiant.opendatalake.normalized

import bio.ferlab.datalake.commons.config.DatasetConf
import bio.ferlab.datalake.testutils.TestETLContext
import org.apache.spark.sql.DataFrame
import org.radiant.opendatalake.testutils.{CleanUpBeforeAll, CreateDatabasesBeforeAll, SparkSpec}

/** The fixture is a sample of the real hgvs4variation file of 2026-12-15. */
class ClinvarMissense_v1Spec extends SparkSpec with CreateDatabasesBeforeAll with CleanUpBeforeAll {

  import spark.implicits._

  private val source: DatasetConf = conf.getDataset("raw_clinvar_hgvs")
  private val rawStorage = getClass.getResource("/raw/landing").getPath

  private def job(version: String = "20261215") =
    ClinvarMissense_v1(TestETLContext(), version = version, rawStorage = rawStorage, tablePrefix = "clinvar_missense")

  private val destination: DatasetConf = job().mainDestination
  assert(destination.table.map(_.name).contains("clinvar_missense_v1"), s"MAJOR 1 must publish to clinvar_missense_v1, not ${destination.table}")

  override val dbToCreate: List[String] = List(destination.table.map(_.database).get)
  override val dsToClean: List[DatasetConf] = List(destination)

  private lazy val fixture: Seq[String] = job().extract()(source.id).as[String].collect().toSeq
  private def transform(lines: Seq[String]): DataFrame = job().transformSingle(Map(source.id -> lines.toDF("value")))
  private lazy val rows: Seq[ClinvarMissense] = transform(fixture).as[ClinvarMissense].collect().toSeq

  private val onMane = ClinvarMissense(18172, "NP_000005.3", "p.Cys972Tyr", "Cys", 972, "Tyr")
  private val header = "#Symbol\tGeneID\tVariationID\tAlleleID\tType\tAssembly\tNucleotideExpression\tNucleotideChange\tProteinExpression\tProteinChange\tUsedForNaming\tSubmitted\tOnRefSeqGene"

  private def line(variationId: String, change: String) =
    s"A2M\t2\t$variationId\t33211\tcoding\tna\tNM_000014.6:c.1A>G\tc.1A>G\tNP_000005.3:$change\t$change\tYes\tNo\tNo"

  "transform" should "give the contract columns in order" in {
    transform(fixture).columns shouldBe Array("variation_id", "refseq_protein_id", "aa_change", "ref_aa", "protein_position", "alt_aa")
  }

  it should "give one row per RefSeq protein, on MANE Select or not, and none on another protein" in {
    // The fixture also has this change on P01023 (UniProt) and LRG_591p1.
    rows.filter(_.variation_id == 18172) should contain theSameElementsAs Seq(
      onMane,
      onMane.copy(refseq_protein_id = "NP_001334352.2"),
      ClinvarMissense(18172, "NP_001334353.2", "p.Cys872Tyr", "Cys", 872, "Tyr"),
      ClinvarMissense(18172, "NP_001334354.2", "p.Cys822Tyr", "Cys", 822, "Tyr")
    )
  }

  it should "give a single row for a change listed twice" in {
    fixture.count(l => l.contains("\t242897\t") && l.contains("\tNP_056326.2:p.Val174Met\t")) should be > 1
    rows.filter(r => r.variation_id == 242897 && r.refseq_protein_id == "NP_056326.2") shouldBe
      Seq(ClinvarMissense(242897, "NP_056326.2", "p.Val174Met", "Val", 174, "Met"))
  }

  it should "give no row for any other protein change or an absent one" in {
    val changes = fixture.map(_.split("\t", -1)).collect { case cells if cells.length == 13 => cells(9) }
    // synonymous, stop gain, stop loss, frameshift, in-frame deletion, absent
    changes should contain allOf ("p.Ala844=", "p.Gly51Ter", "p.Ter400Gln", "p.Ser539Argfs*8", "p.Leu22_Leu25del", "-")
    exactly(1, changes) should include("Xaa")

    rows.map(_.variation_id).toSet shouldBe Set(18172, 242897)
  }

  it should "give no row when the residue does not change" in {
    transform(Seq(header, line("1", "p.Cys972Cys"), line("18172", "p.Cys972Tyr"))).as[ClinvarMissense].collect() shouldBe Array(onMane)
  }

  it should "give no row for a protein change that ClinVar did not translate" in {
    // Real case: CFTR variation 7120 is p.Gly551Asp, and a line with no nucleotide expression says p.Glu551Asp.
    val translated = "CFTR\t1080\t7120\t22159\tcoding\tna\tNM_000492.4:c.1652G>A\tc.1652G>A\tNP_000483.3:p.Gly551Asp\tp.Gly551Asp\tYes\tNo\tNo"
    val untranslated = "CFTR\t1080\t7120\t22159\tprotein\tna\t-\t-\tNP_000483.3:p.Glu551Asp\tp.Glu551Asp\tNo\tNo\tNo"

    transform(Seq(header, translated, untranslated)).as[ClinvarMissense].collect() shouldBe
      Array(ClinvarMissense(7120, "NP_000483.3", "p.Gly551Asp", "Gly", 551, "Asp"))
  }

  it should "keep a change on a mitochondrial protein, which has a YP_ accession" in {
    val mitochondrial = "MT-ND5\t4540\t9698\t24737\tgenomic\tGRCh38\tNC_012920.1:m.12706T>C\tm.12706T>C\tYP_003024036.1:p.Phe124Leu\tp.Phe124Leu\tYes\tCurrent\tYes"

    transform(Seq(header, mitochondrial)).as[ClinvarMissense].collect() shouldBe
      Array(ClinvarMissense(9698, "YP_003024036.1", "p.Phe124Leu", "Phe", 124, "Leu"))
  }

  it should "fail when the header changes, gains a column or is missing" in {
    val data = line("18172", "p.Cys972Tyr")
    Seq(Seq(header.replace("ProteinChange", "Protein"), data), Seq(header + "\tNew", data), Seq(data)).foreach { lines =>
      intercept[IllegalArgumentException](transform(lines)).getMessage should include("header")
    }
  }

  it should "fail when the file has no missense change" in {
    val e = intercept[IllegalArgumentException](transform(Seq(header, line("714506", "p.Ala844="))))

    e.getMessage should include("no missense change")
  }

  it should "fail when a VariationID is not a number" in {
    val e = intercept[RuntimeException](transform(Seq(header, line("VCV1", "p.Cys972Tyr"))).collect())

    e.getMessage should include("VariationID is not a number")
  }

  private val tableName: String = destination.table.map(_.fullName).get
  private def onBranch(branch: String) = spark.read.option("branch", branch).table(tableName).as[ClinvarMissense]

  "load" should "publish the version to its own branch and leave main empty" in {
    val firstLoad = Seq(onMane)
    val secondLoad = Seq(onMane, onMane.copy(variation_id = 1))

    job("test").loadSingle(firstLoad.toDF())
    onBranch("test").collect() should contain theSameElementsAs firstLoad

    job("test").loadSingle(secondLoad.toDF())
    onBranch("test").collect() should contain theSameElementsAs secondLoad

    withClue("main must stay empty, consumers read the dataset_version branch: ") {
      spark.table(tableName).count() shouldBe 0
    }
  }
}
