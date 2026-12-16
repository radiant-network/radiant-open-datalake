package org.radiant.opendatalake.normalized

import bio.ferlab.datalake.commons.config.DatasetConf
import bio.ferlab.datalake.testutils.TestETLContext
import org.apache.spark.sql.DataFrame
import org.radiant.opendatalake.testutils.{CleanUpBeforeAll, CreateDatabasesBeforeAll, SparkSpec}

class HpoTermsV1Spec extends SparkSpec with CreateDatabasesBeforeAll with CleanUpBeforeAll {

  import spark.implicits._

  private val source: DatasetConf = conf.getDataset("raw_hpo_terms")
  private val frSource: DatasetConf = conf.getDataset("raw_hpo_terms_fr")

  private def job = new HpoTerms_v1(TestETLContext(), version = "test", rawStorage = "", tablePrefix = "hpo_terms")

  private val destination: DatasetConf = job.mainDestination
  assert(
    destination.table.map(_.name).contains("hpo_terms_v1"),
    s"MAJOR 1 must publish to hpo_terms_v1, not ${destination.table}"
  )

  override val dbToCreate: List[String] = List(destination.table.map(_.database).get)
  override val dsToClean: List[DatasetConf] = List(destination)

  private val obo =
    """format-version: 1.2
      |
      |[Term]
      |id: HP:0000001
      |name: All
      |alt_id: HP:0000000
      |
      |[Term]
      |id: HP:0000118
      |name: Phenotypic abnormality
      |is_a: HP:0000001 ! All
      |
      |[Typedef]
      |id: part_of
      |name: part of
      |""".stripMargin

  // Read with the raw dataset's own options, as the job reads the landed file.
  private def tsv(rows: String*): DataFrame = {
    val header = "subject_id\tsource_language\ttranslation_language\tpredicate_id\tsource_value\ttranslation_status\ttranslation_value"
    spark.read.options(frSource.readoptions).csv((header +: rows).toDS())
  }

  private val frenchTsv = tsv("HP:0000001\ten\tfr\trdfs:label\tAll\tOFFICIAL\tTous")

  "transform" should "parse the .obo via obo-parser into flat HPO terms with their French name, skipping non-Term stanzas" in {
    val inputData = Map(source.id -> Seq(obo.getBytes("UTF-8")).toDF("content"), frSource.id -> frenchTsv)

    val result = job.transformSingle(inputData).as[HpoTerm].collect()

    result should contain theSameElementsAs Seq(
      HpoTerm("HP:0000001", "All", Nil, Seq("HP:0000000"), Some("Tous")),
      HpoTerm("HP:0000118", "Phenotypic abnormality", Seq("HP:0000001"), Nil)
    )
  }

  it should "keep only the official French translation of the current English name, whatever its case or punctuation, and count the terms per outcome" in {
    val terms = Seq("All", "Eye of the tiger", "Seizure", "Ataxia", "Tremor", "Hypotonia", "Fever", "Vestibular schwannoma",
      "Anti-centromere antibody positivity", "Square tips").zipWithIndex
      .map { case (name, i) => HpoTerm(s"HP:$i", name, Nil, Nil) }
    val labels = tsv(
      "HP:0\ten\tfr\trdfs:label\tAll\tOFFICIAL\tTous",
      "HP:0\ten\tfr\trdfs:label\t All \tOFFICIAL\t Tous ",
      "HP:1\ten\tfr\trdfs:label\tEye of the tiger\tOFFICIAL\t\"Oeil de tigre\"",
      "HP:2\ten\tfr\trdfs:label\tSeizures\tOFFICIAL\tCrises",
      "HP:3\ten\tfr\trdfs:label\tAtaxia\tCANDIDATE\tAtaxie",
      "HP:4\ten\tfr\trdfs:label\tTremor\tOFFICIAL\tTremblement",
      "HP:4\ten\tfr\trdfs:label\tTremor\tOFFICIAL\tTrémulation",
      "HP:5\ten\tfr\tIAO:0000115\tLow muscle tone\tOFFICIAL\tTonus musculaire faible",
      "HP:6\ten\tfr\trdfs:label\tFever\tOFFICIAL\t",
      "HP:7\ten\tfr\trdfs:label\tVestibular Schwannoma\tOFFICIAL\tSchwannome vestibulaire",
      "HP:8\ten\tfr\trdfs:label\tAnticentromere antibody positivity\tOFFICIAL\tAnticorps anticentromères positifs",
      "HP:9\ten\tfr\trdfs:label\tSquare tips\tOFFICIAL\textrémités carrées",
      "HP:9\ten\tfr\trdfs:label\tSquare tips\tOFFICIAL\tExtrémités carrées"
    )

    val (named, outcomes) = job.withFrenchNames(terms, labels)

    named.map(t => t.id -> t.name_fr) should contain theSameElementsInOrderAs Seq(
      "HP:0" -> Some("Tous"),
      "HP:1" -> Some("\"Oeil de tigre\""),
      "HP:2" -> None,
      "HP:3" -> None,
      "HP:4" -> None,
      "HP:5" -> None,
      "HP:6" -> None,
      "HP:7" -> Some("Schwannome vestibulaire"),
      "HP:8" -> Some("Anticorps anticentromères positifs"),
      "HP:9" -> Some("Extrémités carrées")
    )
    outcomes shouldBe Map("translated" -> 5, "stale" -> 1, "candidate" -> 1, "conflicting" -> 1, "untranslated" -> 2)
  }

  it should "refuse to publish when nothing parses" in {
    val cases = Seq(
      ("not OBO at all", Seq("this is not an ontology".getBytes("UTF-8")), frenchTsv, "No HPO term parsed"),
      ("OBO with no [Term] stanza", Seq("format-version: 1.2\n".getBytes("UTF-8")), frenchTsv, "No HPO term parsed"),
      ("no file matched the raw glob", Seq.empty[Array[Byte]], frenchTsv, "found 0"),
      ("two files matched the raw glob", Seq(obo.getBytes("UTF-8"), obo.getBytes("UTF-8")), frenchTsv, "found 2"),
      ("French file with no label", Seq(obo.getBytes("UTF-8")), tsv(), "No French label")
    )

    cases.foreach { case (clue, content, french, expected) =>
      withClue(s"$clue: ") {
        val ex = the[IllegalArgumentException] thrownBy
          job.transformSingle(Map(source.id -> content.toDF("content"), frSource.id -> french))

        ex.getMessage should include(expected)
      }
    }
  }

  private val tableName: String = destination.table.map(_.fullName).get
  private def onBranch(branch: String): DataFrame = spark.read.option("branch", branch).table(tableName)

  "load" should "publish the version to its own branch, widening a 1.0 table, and leave main empty" in {
    val version1_0 = Seq(HpoTerm("HP:1", "first", Nil, Nil)).toDF().drop("name_fr")
    val version1_1 = Seq(
      HpoTerm("HP:1", "second", Nil, Nil, Some("deuxième")),
      HpoTerm("HP:2", "other", Seq("HP:1"), Seq("HP:0"))
    )

    job.loadSingle(version1_0)
    onBranch("test").collect() should contain theSameElementsAs version1_0.collect()

    job.loadSingle(version1_1.toDF())
    onBranch("test").columns shouldBe Array("id", "name", "parents", "alt_ids", "name_fr")
    onBranch("test").as[HpoTerm].collect() should contain theSameElementsAs version1_1

    withClue("main must stay empty — consumers read the dataset_version branch: ") {
      spark.table(tableName).count() shouldBe 0
    }

    val refs = spark.sql(s"SELECT name FROM $tableName.refs").collect().map(_.getString(0)).toSet
    refs should contain allOf ("main", "test")
    withClue(s"the transient audit branch outlived the import, refs were $refs: ") {
      refs.filter(_.startsWith("audit")) shouldBe empty
    }
  }
}
