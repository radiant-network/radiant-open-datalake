package org.radiant.opendatalake.normalized.clingen

import org.apache.spark.sql.{DataFrame, SparkSession}

import java.nio.charset.StandardCharsets
import java.sql.Date
import java.time.LocalDate

/** Helpers shared by the ClinGen gene-validity and Evidence Repository normalizers, which parse their file on the driver. */
object ClingenRaw {

  /** The text of the single file of a raw BINARY dataset. */
  def text(raw: DataFrame, name: String)(implicit spark: SparkSession): String = {
    import spark.implicits._
    val files = raw.select("content").as[Array[Byte]].collect()
    require(files.length == 1, s"Expected exactly one ClinGen $name file, found ${files.length}")
    new String(files.head, StandardCharsets.UTF_8)
  }

  /** The non-empty lines of a text, without their line terminator. */
  def lines(text: String): Seq[String] = text.split("\n").map(_.stripSuffix("\r")).filter(_.nonEmpty).toSeq

  def requireHeader(header: Seq[String], expected: Seq[String], name: String): Unit =
    require(header == expected, s"ClinGen $name header is ${header.mkString("[", ", ", "]")}, expected ${expected.mkString("[", ", ", "]")}")

  def requireCells(rows: Seq[Seq[String]], expected: Int, name: String): Unit = {
    val malformed = rows.find(_.length != expected)
    require(malformed.isEmpty, s"ClinGen $name row ${malformed.map(_.mkString("[", ", ", "]")).orNull} does not have $expected cells")
  }

  /** An empty file would publish an empty version, which the ETL would then load over the previous one. */
  def requireRows(rows: Seq[_], what: String, name: String): Unit =
    require(rows.nonEmpty, s"ClinGen $name file has no $what")

  /** The ids become a primary key downstream, where a duplicate would silently overwrite a row. */
  def requireUnique(ids: Seq[String], column: String, name: String): Unit = {
    require(!ids.exists(_.isEmpty), s"ClinGen $name has a row with an empty $column")
    val duplicates = ids.groupBy(identity).collect { case (id, occurrences) if occurrences.length > 1 => id }
    require(duplicates.isEmpty, s"ClinGen $name $column is not unique: ${duplicates.toSeq.sorted.mkString(", ")}")
  }

  private val IsoDate = "(\\d{4}-\\d{2}-\\d{2}).*".r

  /** The date part of a `YYYY-MM-DD` date or of an ISO timestamp starting with one. */
  def date(value: String, column: String, name: String): Date = value match {
    case IsoDate(day) => Date.valueOf(LocalDate.parse(day))
    case other => throw new IllegalArgumentException(s"ClinGen $name $column '$other' is not a date")
  }
}
