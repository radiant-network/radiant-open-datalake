package org.radiant.opendatalake.normalized.clingen

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.slf4j.{Logger, LoggerFactory}

import java.nio.charset.StandardCharsets
import java.sql.Date
import java.time.LocalDate

/** A located row of a ClinGen dosage curation list: `ids` are the cells before `cytoBand`. */
case class ClingenDosageRow(ids: Seq[String],
                            cytoband: Option[String],
                            chromosome: String,
                            start: Long,
                            end: Long,
                            hiScore: Option[Int],
                            tsScore: Option[Int],
                            dateLastEvaluated: Option[Date])

/** Parses the gene and region curation lists, which share every column after their two id columns. */
object ClingenDosage {

  private val log: Logger = LoggerFactory.getLogger(getClass.getCanonicalName)

  private val sharedColumns: Seq[String] =
    Seq("cytoBand", "Genomic Location", "Haploinsufficiency Score", "Haploinsufficiency Description") ++
      (1 to 6).map(i => s"Haploinsufficiency PMID$i") ++
      Seq("Triplosensitivity Score", "Triplosensitivity Description") ++
      (1 to 6).map(i => s"Triplosensitivity PMID$i") ++
      Seq("Date Last Evaluated", "Haploinsufficiency Disease ID", "Triplosensitivity Disease ID")

  private val Location = "chr([^:]+):(\\d+)-(\\d+)".r
  private val NotEvaluated = "Not yet evaluated"

  /** The located rows of a raw list (BINARY `content`); fails when the header is not `idColumns` + the shared ones. */
  def read(raw: DataFrame, idColumns: Seq[String], name: String)(implicit spark: SparkSession): Seq[ClingenDosageRow] = {
    import spark.implicits._
    val files = raw.select("content").as[Array[Byte]].collect()
    require(files.length == 1, s"Expected exactly one ClinGen $name list, found ${files.length}")

    val lines = new String(files.head, StandardCharsets.UTF_8).split("\n").map(_.stripSuffix("\r")).filter(_.nonEmpty)
    val (comments, data) = lines.span(_.startsWith("#"))
    val header = comments.lastOption.map(_.stripPrefix("#").split("\t", -1).toSeq).getOrElse(Seq.empty)
    val expected = idColumns ++ sharedColumns
    require(header == expected, s"ClinGen $name header is ${header.mkString("[", ", ", "]")}, expected ${expected.mkString("[", ", ", "]")}")

    val cells = data.map(_.split("\t", -1).toSeq)
    val malformed = cells.find(_.length != expected.length)
    require(malformed.isEmpty, s"ClinGen $name row ${malformed.map(_.head).orNull} does not have ${expected.length} cells")
    def cell(row: Seq[String], column: String): String = row(expected.indexOf(column))

    val (unlocated, located) = cells.partition(cell(_, "Genomic Location") == "tbd")
    log.info(s"ClinGen $name list: ${located.length} located rows kept, ${unlocated.length} rows with a tbd location dropped")

    located.map { row =>
      val (chromosome, start, end) = cell(row, "Genomic Location") match {
        case Location(c, s, e) => (c, s.toLong, e.toLong)
        case other => throw new IllegalArgumentException(s"ClinGen $name ${row.head} has an unexpected location '$other'")
      }
      ClingenDosageRow(
        ids = row.take(idColumns.length),
        cytoband = Option(cell(row, "cytoBand")).filter(_.nonEmpty),
        chromosome = chromosome,
        start = start,
        end = end,
        hiScore = score(cell(row, "Haploinsufficiency Score")),
        tsScore = score(cell(row, "Triplosensitivity Score")),
        dateLastEvaluated = Option(cell(row, "Date Last Evaluated")).filter(_.nonEmpty).map(d => Date.valueOf(LocalDate.parse(d)))
      )
    }.toSeq
  }

  // Not evaluated is null, any other value is kept as ClinGen gives it (0 to 3, 30, 40, -1).
  private def score(value: String): Option[Int] =
    if (value.isEmpty || value == NotEvaluated) None else Some(value.toInt)
}
