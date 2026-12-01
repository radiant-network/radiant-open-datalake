package org.radiant.opendatalake.normalized

import bio.ferlab.datalake.commons.config.DatasetConf
import bio.ferlab.datalake.testutils.TestETLContext
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.{DataFrame, Row}
import org.radiant.opendatalake.normalized.gnomad.GnomadJoint_v1
import org.radiant.opendatalake.testutils.{CleanUpBeforeAll, CreateDatabasesBeforeAll, SparkSpec}

/*
  Use sample vcf file constructed consisting in the header + rows from original chr22 file
 */
class GnomadJointV1Spec extends SparkSpec with CreateDatabasesBeforeAll with CleanUpBeforeAll {

  private val source: DatasetConf = conf.getDataset("raw_gnomad_joint")

  private def job =
    GnomadJoint_v1(TestETLContext(), version = "test", rawStorage = "", tablePrefix = "gnomad_joint")

  private val destination: DatasetConf = job.mainDestination

  assert(
    destination.table.map(_.name).contains("gnomad_joint_v1"),
    s"MAJOR 1 must publish to gnomad_joint_v1, not ${destination.table}"
  )

  override val dbToCreate: List[String] = List(destination.table.map(_.database).get)
  override val dsToClean: List[DatasetConf] = List(destination)

  private val tableName: String = destination.table.map(_.fullName).get

  private val columns1_1 =
    Seq("grpmax_joint", "af_grpmax_joint", "an_grpmax_joint", "faf95_max_joint", "faf95_max_gen_anc_joint")

  "transformSingle" should "publish the joint, genomes and exomes metrics of each record" in {
    val fixture = getClass.getResource("/input_vcf/gnomadV4Joint.vcf").getPath
    val raw = spark.read.format("vcf").option("flattenInfoFields", "true").load(fixture)

    val rows: Array[Row] = job.transformSingle(Map(source.id -> raw)).orderBy("start").collect()
    rows should have length 3

    rows.head.schema.fieldNames should contain noneOf ("qual", "name")

    // First row: only genomes and joint metrics are present
    // Should match: chr22:10510033 T>C
    val genomesOnly = rows(0)
    genomesOnly.getAs[String]("chromosome") shouldBe "22"
    genomesOnly.getAs[Long]("start") shouldBe 10510033L
    genomesOnly.getAs[String]("reference") shouldBe "T"
    genomesOnly.getAs[String]("alternate") shouldBe "C"
    genomesOnly.getAs[Long]("ac_joint") shouldBe 0L
    genomesOnly.getAs[Long]("an_joint") shouldBe 6L
    genomesOnly.getAs[Long]("hom_joint") shouldBe 0L
    genomesOnly.getAs[Long]("ac_genomes") shouldBe 0L
    genomesOnly.getAs[Long]("an_genomes") shouldBe 6L
    genomesOnly.getAs[Long]("hom_genomes") shouldBe 0L
    for (column <- Seq("ac_exomes", "af_exomes", "an_exomes", "hom_exomes")) {
      withClue(s"$column should be null when the variant is absent from the exomes: ") {
        val fieldIndex = genomesOnly.fieldIndex(column)
        genomesOnly.isNullAt(fieldIndex) shouldBe true
      }
    }

    // Second row: genomes, exomes and joint metrics are present
    // Should match: chr22:10736031 G>A
    val bothCallsets = rows(1)
    bothCallsets.getAs[String]("chromosome") shouldBe "22"
    bothCallsets.getAs[Long]("start") shouldBe 10736031L
    bothCallsets.getAs[String]("reference") shouldBe "G"
    bothCallsets.getAs[String]("alternate") shouldBe "A"
    bothCallsets.getAs[Long]("an_joint") shouldBe 152298L
    bothCallsets.getAs[Long]("an_genomes") shouldBe 152296L
    bothCallsets.getAs[Long]("an_exomes") shouldBe 2L
    bothCallsets.getAs[Long]("hom_joint") shouldBe 0L
    bothCallsets.getAs[Long]("hom_genomes") shouldBe 0L
    bothCallsets.getAs[Long]("hom_exomes") shouldBe 0L
  }

  it should "publish the locus_hash join key and drop the intermediate locus (SJRA-1811)" in {
    val fixture = getClass.getResource("/input_vcf/gnomadV4Joint.vcf").getPath
    val raw = spark.read.format("vcf").option("flattenInfoFields", "true").load(fixture)

    val result = job.transformSingle(Map(source.id -> raw)).orderBy("start")
    result.columns should not contain "locus"

    // The fixture records are chr22:10510033 T>C, chr22:10736031 G>A and chr22:10736038 G>T, i.e. 1-based
    // VCF POS with the "chr" prefix stripped -- so "22-10510033-T-C", "22-10736031-G-A" and "22-10736038-G-T".
    // sha256 of each:
    result.select("locus_hash").collect().map(_.getString(0)) shouldBe Array(
      "66c9587e56dbdbbcb274fab046c46e7386882cada1856e8c35af33e7a958adb5",
      "46e20473e896337c714146733646828d8e1544dc4c014038f656e51f0d358a03",
      "f66d69c1d6033cd204e38981ca7d0befcaecc74349652ddc4d06ac25e889ed7a"
    )
  }

  it should "publish the grpmax and FAF95 max joint fields, null when the record does not carry them" in {
    val fixture = getClass.getResource("/input_vcf/gnomadV4Joint.vcf").getPath
    val raw = spark.read.format("vcf").option("flattenInfoFields", "true").load(fixture)

    val rows: Array[Row] = job.transformSingle(Map(source.id -> raw)).orderBy("start").collect()
    val newColumns = Seq("grpmax_joint", "af_grpmax_joint", "an_grpmax_joint", "faf95_max_joint", "faf95_max_gen_anc_joint")

    // chr22:10510033 T>C has AC_joint=0, so gnomAD emits none of the five fields.
    val absent = rows(0)
    for (column <- newColumns) {
      withClue(s"$column should be null when the INFO field is missing: ") {
        absent.isNullAt(absent.fieldIndex(column)) shouldBe true
      }
    }

    // chr22:10736038 G>T, values copied from its INFO fields.
    val present = rows(2)
    present.getAs[Long]("start") shouldBe 10736038L
    present.getAs[String]("grpmax_joint") shouldBe "nfe"
    present.getAs[Double]("af_grpmax_joint") shouldBe 2.94048e-05 +- 1e-11
    present.getAs[Long]("an_grpmax_joint") shouldBe 68016L
    present.getAs[Double]("faf95_max_joint") shouldBe 4.88e-06 +- 1e-12
    present.getAs[String]("faf95_max_gen_anc_joint") shouldBe "nfe"
  }

  it should "keep the 1.0 columns in place and append the 1.1 columns after them" in {
    val fixture = getClass.getResource("/input_vcf/gnomadV4Joint.vcf").getPath
    val raw = spark.read.format("vcf").option("flattenInfoFields", "true").load(fixture)

    val fields = job.transformSingle(Map(source.id -> raw)).schema.fields.map(f => f.name -> f.dataType.simpleString)
    fields shouldBe Array(
      "chromosome" -> "string",
      "start" -> "bigint",
      "end" -> "bigint",
      "reference" -> "string",
      "alternate" -> "string",
      "ac_joint" -> "bigint",
      "af_joint" -> "double",
      "an_joint" -> "bigint",
      "hom_joint" -> "bigint",
      "ac_genomes" -> "bigint",
      "af_genomes" -> "double",
      "an_genomes" -> "bigint",
      "hom_genomes" -> "bigint",
      "ac_exomes" -> "bigint",
      "af_exomes" -> "double",
      "an_exomes" -> "bigint",
      "hom_exomes" -> "bigint",
      "locus_hash" -> "string",
      "grpmax_joint" -> "string",
      "af_grpmax_joint" -> "double",
      "an_grpmax_joint" -> "bigint",
      "faf95_max_joint" -> "double",
      "faf95_max_gen_anc_joint" -> "string"
    )
  }

  private def transformedFixture(): DataFrame = {
    val fixture = getClass.getResource("/input_vcf/gnomadV4Joint.vcf").getPath
    val raw = spark.read.format("vcf").option("flattenInfoFields", "true").load(fixture)
    job.transformSingle(Map(source.id -> raw))
  }

  private def onBranch(branch: String): DataFrame = spark.read.option("branch", branch).table(tableName)

  // Both tests start from a table created with the 1.0 schema, as it exists before the 1.1 re-import.
  private def publishVersion1_0(v1_1: DataFrame): Unit = {
    spark.sql(s"DROP TABLE IF EXISTS $tableName")
    job.loadSingle(v1_1.drop(columns1_1: _*))
  }

  "load" should "widen the 1.0 table when version 1.1 is re-imported" in {
    val v1_1 = transformedFixture()
    publishVersion1_0(v1_1)

    job.loadSingle(v1_1)

    val branch = onBranch("test")
    branch.columns shouldBe v1_1.columns
    val rows = branch.orderBy("start").collect()
    rows should have length 3
    rows(2).getAs[String]("grpmax_joint") shouldBe "nfe"
    rows(2).getAs[Long]("an_grpmax_joint") shouldBe 68016L
    withClue("main must stay empty: ") {
      spark.table(tableName).count() shouldBe 0
    }
  }

  it should "refuse a 1.1 write that puts the new columns before locus_hash" in {
    val v1_1 = transformedFixture()
    publishVersion1_0(v1_1)

    val outOfOrder = v1_1.select((v1_1.columns.filterNot(_ == "locus_hash") :+ "locus_hash").map(col): _*)
    val ex = the[IllegalArgumentException] thrownBy job.loadSingle(outOfOrder)
    ex.getMessage should include("grpmax_joint is out of order, before locus_hash")

    withClue("the failed write must leave the 1.0 table and data published: ") {
      val branch = onBranch("test")
      branch.columns shouldBe v1_1.drop(columns1_1: _*).columns
      branch.count() shouldBe 3
    }
  }
}
