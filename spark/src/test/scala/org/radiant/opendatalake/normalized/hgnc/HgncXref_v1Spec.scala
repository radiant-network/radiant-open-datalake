package org.radiant.opendatalake.normalized.hgnc

import bio.ferlab.datalake.commons.config.DatasetConf
import bio.ferlab.datalake.testutils.TestETLContext
import org.radiant.opendatalake.normalized.io.RawInput
import org.radiant.opendatalake.testutils.{CleanUpBeforeAll, CreateDatabasesBeforeAll, SparkSpec}

import java.nio.file.{Files, Paths}
import java.sql.Date
import java.time.format.DateTimeParseException

case class NormalizedHgncXref(id_type: String, id: String, hgnc_id: String, first_release: Date, last_release: Date)

class HgncXref_v1Spec extends SparkSpec with CreateDatabasesBeforeAll with CleanUpBeforeAll {

  import spark.implicits._

  private val source: DatasetConf = conf.getDataset("raw_hgnc_complete_set")
  private val rawStorage = getClass.getResource("/raw/landing").getPath

  private def job(version: String = "2026-12-04", storage: String = rawStorage) =
    HgncXref_v1(TestETLContext(), version = version, rawStorage = storage, tablePrefix = "hgnc_xref")

  private val destination: DatasetConf = job().mainDestination
  assert(destination.table.map(_.name).contains("hgnc_xref_v1"), s"MAJOR 1 must publish to hgnc_xref_v1, not ${destination.table}")

  override val dbToCreate: List[String] = List(destination.table.map(_.database).get)
  override val dsToClean: List[DatasetConf] = List(destination)

  private val old = Date.valueOf("2025-05-06")
  private val current = Date.valueOf("2026-12-04")

  private def xref(idType: String, id: String, hgncId: String, first: Date, last: Date) =
    NormalizedHgncXref(idType, id, hgncId, first, last)

  "listVersions" should "find every version folder of the raw storage, oldest first" in {
    RawInput.listVersions(source.id, rawStorage) shouldBe Seq("2025-05-06", "2026-12-04")
  }

  "transform" should "keep one row per (id_type, id, hgnc_id) over all the releases, with its first and last release" in {
    val j = job()

    val result = j.transformSingle(j.extract()).as[NormalizedHgncXref].collect()

    result should contain theSameElementsAs Seq(
      // MYH16: the Ensembl id of the old release is gone from the current one
      xref("ensembl", "ENSG00000002079", "HGNC:31038", old, old),
      xref("ensembl", "ENSG00000293560", "HGNC:31038", current, current),
      xref("entrez", "84176", "HGNC:31038", old, current),
      // RSC1A1: only in the old release
      xref("ensembl", "ENSG00000215695", "HGNC:10458", old, old),
      xref("entrez", "6248", "HGNC:10458", old, old),
      // AAVS1: no Ensembl id, so no ensembl row
      xref("entrez", "17", "HGNC:22", old, current),
      xref("ensembl", "ENSG00000121410", "HGNC:5", old, current),
      xref("entrez", "1", "HGNC:5", old, current),
      xref("ensembl", "ENSG00000268895", "HGNC:37133", old, current),
      xref("entrez", "503538", "HGNC:37133", old, current),
      xref("ensembl", "ENSG00000198691", "HGNC:34", old, current),
      xref("entrez", "24", "HGNC:34", old, current),
      xref("ensembl", "ENSG00000143546", "HGNC:10498", old, current),
      xref("entrez", "6279", "HGNC:10498", old, current),
      xref("ensembl", "ENSG00000163220", "HGNC:10499", old, current),
      xref("entrez", "6280", "HGNC:10499", old, current),
      xref("ensembl", "ENSG00000197312", "HGNC:24578", old, current),
      xref("entrez", "84301", "HGNC:24578", old, current)
    )
  }

  it should "leave out the releases newer than the launched version" in {
    val fromOld = job(version = "2025-05-06")
    val fromCurrent = job()

    val a = fromOld.transformSingle(fromOld.extract()).as[NormalizedHgncXref].collect()
    val b = fromCurrent.transformSingle(fromCurrent.extract()).as[NormalizedHgncXref].collect()

    a should contain theSameElementsAs b.filter(_.first_release == old).map(_.copy(last_release = old))
    a.map(_.id) should not contain "ENSG00000293560"
  }

  it should "fail when every release is newer than the launched version" in {
    intercept[IllegalArgumentException](job(version = "2025-05-05").extract())
  }

  "extract" should "fail when a version folder is not a date" in {
    val storage = Files.createTempDirectory("hgnc_raw")
    val folder = Files.createDirectories(storage.resolve("hgnc/latest"))
    val file = Files.copy(Paths.get(rawStorage, "hgnc/2026-12-04/hgnc_complete_set.txt"), folder.resolve("hgnc_complete_set.txt"))
    try intercept[DateTimeParseException](job(storage = storage.toString).extract())
    finally Seq(file, folder, folder.getParent, storage).foreach(Files.delete)
  }

  it should "fail when no version is present" in {
    intercept[IllegalArgumentException](job(storage = Paths.get(rawStorage, "mane").toString).extract())
  }

  private val tableName: String = destination.table.map(_.fullName).get
  private def onBranch(branch: String) = spark.read.option("branch", branch).table(tableName).as[NormalizedHgncXref]

  "load" should "publish the version to its own branch and leave main empty" in {
    val firstLoad = Seq(xref("entrez", "1", "HGNC:5", old, current))
    val secondLoad = firstLoad :+ xref("ensembl", "ENSG00000121410", "HGNC:5", old, current)

    job("test").loadSingle(firstLoad.toDF())
    onBranch("test").collect() should contain theSameElementsAs firstLoad

    job("test").loadSingle(secondLoad.toDF())
    onBranch("test").collect() should contain theSameElementsAs secondLoad

    withClue("main must stay empty, consumers read the dataset_version branch: ") {
      spark.table(tableName).count() shouldBe 0
    }
  }
}
