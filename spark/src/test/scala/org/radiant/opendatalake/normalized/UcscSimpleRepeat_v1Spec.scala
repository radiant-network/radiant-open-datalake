package org.radiant.opendatalake.normalized

import bio.ferlab.datalake.commons.config.DatasetConf
import bio.ferlab.datalake.testutils.TestETLContext
import org.apache.spark.SparkException
import org.radiant.opendatalake.testutils.{CleanUpBeforeAll, CreateDatabasesBeforeAll, SparkSpec}

import java.nio.file.{Files, Path}
import java.util.zip.GZIPOutputStream

class UcscSimpleRepeat_v1Spec extends SparkSpec with CreateDatabasesBeforeAll with CleanUpBeforeAll {

  import spark.implicits._

  private val rawStorage = getClass.getResource("/raw/landing").getPath

  private def job(version: String = "2022-10-19", storage: String = rawStorage) =
    UcscSimpleRepeat_v1(TestETLContext(), version = version, rawStorage = storage, tablePrefix = "ucsc_simple_repeat")

  private val destination: DatasetConf = job().mainDestination
  assert(destination.table.map(_.name).contains("ucsc_simple_repeat_v1"), s"MAJOR 1 must publish to ucsc_simple_repeat_v1, not ${destination.table}")

  override val dbToCreate: List[String] = List(destination.table.map(_.database).get)
  override val dsToClean: List[DatasetConf] = List(destination)

  private def repeats(j: UcscSimpleRepeat_v1 = job()) = j.transformSingle(j.extract()).as[UcscSimpleRepeat].collect()

  // A raw landing folder holding one gzipped dump with the given lines, for the failing cases.
  private def landingWith(lines: String*): String = {
    val root: Path = Files.createTempDirectory("ucsc_simple_repeat")
    val dir = Files.createDirectories(root.resolve("ucsc_simple_repeat/test"))
    val out = new GZIPOutputStream(Files.newOutputStream(dir.resolve("simpleRepeat.txt.gz")))
    try out.write((lines.mkString("\n") + "\n").getBytes("UTF-8")) finally out.close()
    root.toString
  }

  private val valid = "585\tchr1\t10000\t10468\ttrf\t6\t77.2\t6\t95\t3\t789\t33\t51\t0\t15\t1.43\tTAACCC"

  "transform" should "keep one row per line of the dump, in the contract column order" in {
    val j = job()
    j.transformSingle(j.extract()).columns shouldBe Array("chromosome", "start", "end", "period", "copy_number")
    repeats() should have size 7
  }

  it should "remove chr, shift start to 1-based and leave end unchanged" in {
    repeats() should contain(UcscSimpleRepeat("1", 10001L, 10468L, 6, 77.2))
    repeats() should contain(UcscSimpleRepeat("X", 10001L, 10038L, 6, 6.3))
  }

  it should "keep an alt contig" in {
    repeats().map(_.chromosome) should contain("1_KI270706v1_random")
  }

  it should "keep two repeats with the same interval and different periods" in {
    repeats().filter(r => r.chromosome == "1" && r.start == 118583164L).map(_.period) should contain theSameElementsAs Seq(8, 14)
  }

  it should "keep two repeats with the same interval and the same period" in {
    repeats().filter(r => r.chromosome == "7" && r.start == 62175783L).map(_.period) shouldBe Seq(342, 342)
  }

  it should "fail when a line has a missing column" in {
    val e = intercept[SparkException](repeats(job("test", landingWith(valid, valid.split("\t").dropRight(1).mkString("\t")))))

    e.getMessage should include("does not have 17 columns")
  }

  it should "fail when a line has an extra column" in {
    val e = intercept[SparkException](repeats(job("test", landingWith(valid, valid + "\textra"))))

    e.getMessage should include("does not have 17 columns")
  }

  it should "fail when chromStart is not a number" in {
    val e = intercept[SparkException](repeats(job("test", landingWith(valid.replace("\t10000\t", "\tabc\t")))))

    e.getMessage should include("chromStart is not a number")
  }

  it should "fail when copyNum is not a number" in {
    val e = intercept[SparkException](repeats(job("test", landingWith(valid.replace("\t77.2\t", "\tmany\t")))))

    e.getMessage should include("copyNum is not a number")
  }

  it should "fail when chromEnd or period is not a number" in {
    intercept[SparkException](repeats(job("test", landingWith(valid.replace("\t10468\t", "\t\t"))))).getMessage should include("chromEnd is not a number")
    intercept[SparkException](repeats(job("test", landingWith(valid.replace("\ttrf\t6\t", "\ttrf\tsix\t"))))).getMessage should include("period is not a number")
  }

  private val tableName: String = destination.table.map(_.fullName).get
  private def onBranch(branch: String) = spark.read.option("branch", branch).table(tableName).as[UcscSimpleRepeat]

  "load" should "publish the version to its own branch and leave main empty" in {
    val repeat = UcscSimpleRepeat("1", 10001L, 10468L, 6, 77.2)
    val firstLoad = Seq(repeat)
    val secondLoad = Seq(repeat, repeat.copy(chromosome = "X"))

    job("test").loadSingle(firstLoad.toDF())
    onBranch("test").collect() should contain theSameElementsAs firstLoad

    job("test").loadSingle(secondLoad.toDF())
    onBranch("test").collect() should contain theSameElementsAs secondLoad

    withClue("main must stay empty, consumers read the dataset_version branch: ") {
      spark.table(tableName).count() shouldBe 0
    }
  }
}
