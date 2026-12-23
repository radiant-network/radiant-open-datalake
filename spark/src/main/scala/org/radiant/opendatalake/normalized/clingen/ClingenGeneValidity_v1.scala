package org.radiant.opendatalake.normalized.clingen

import bio.ferlab.datalake.commons.config.{Coalesce, DatasetConf, RuntimeETLContext}
import com.univocity.parsers.csv.{CsvParser, CsvParserSettings}
import org.apache.spark.sql.DataFrame
import org.radiant.opendatalake.contracts.ContractETLP
import org.radiant.opendatalake.normalized.io.RawInput

import java.io.StringReader
import java.sql.Date
import java.time.LocalDateTime
import scala.collection.JavaConverters._

case class ClingenGeneValidity(curation_id: String,
                               symbol: String,
                               hgnc_id: String,
                               disease_label: String,
                               mondo_id: String,
                               moi: String,
                               sop: String,
                               classification: String,
                               classification_date: Date,
                               expert_panel: String,
                               report_url: String)

/** One row per gene-disease curation of the ClinGen gene-disease validity CSV. */
case class ClingenGeneValidity_v1(rc: RuntimeETLContext, version: String, rawStorage: String, tablePrefix: String, database: Option[String] = None, override val warehouse: Option[String] = None)
  extends ContractETLP(rc, sourceDatasetId = "normalized_clingen_gene_validity", tablePrefix, major = 1, database) {

  import spark.implicits._

  private val raw_clingen_gene_validity: DatasetConf = conf.getDataset("raw_clingen_gene_validity")

  private val name = "gene validity"
  private val columns = Seq("GENE SYMBOL", "GENE ID (HGNC)", "DISEASE LABEL", "DISEASE ID (MONDO)", "MOI", "SOP",
    "CLASSIFICATION", "ONLINE REPORT", "CLASSIFICATION DATE", "GCEP")

  override def extract(lastRunValue: LocalDateTime = minValue,
                       currentRunValue: LocalDateTime = LocalDateTime.now()): Map[String, DataFrame] =
    Map(raw_clingen_gene_validity.id -> RawInput.readVersioned(raw_clingen_gene_validity.id, version, rawStorage))

  override def transformSingle(data: Map[String, DataFrame],
                               lastRunValue: LocalDateTime = minValue,
                               currentRunValue: LocalDateTime = LocalDateTime.now()): DataFrame = {
    val rows = parse(ClingenRaw.text(data(raw_clingen_gene_validity.id), name))
    // A title block precedes the header, which sits between two rows of `+++` cells.
    def isSeparator(row: Seq[String]): Boolean = row.headOption.exists(_.startsWith("+++"))
    val separator = rows.indexWhere(isSeparator)
    require(separator >= 0, s"ClinGen $name file has no +++ line above its header")
    ClingenRaw.requireHeader(rows.lift(separator + 1).getOrElse(Seq.empty), columns, name)
    val cells = rows.drop(separator + 2).filterNot(isSeparator)
    ClingenRaw.requireCells(cells, columns.length, name)
    ClingenRaw.requireRows(cells, "curation", name)
    def cell(row: Seq[String], column: String): String = row(columns.indexOf(column))

    ClingenRaw.requireUnique(cells.map(row => curationId(cell(row, "ONLINE REPORT"))), "curation id", name)
    log.info(s"ClinGen $name: ${cells.length} curations")
    cells.map { row =>
      val report = cell(row, "ONLINE REPORT")
      ClingenGeneValidity(
        curation_id = curationId(report),
        symbol = cell(row, "GENE SYMBOL"),
        hgnc_id = cell(row, "GENE ID (HGNC)"),
        disease_label = cell(row, "DISEASE LABEL"),
        mondo_id = cell(row, "DISEASE ID (MONDO)"),
        moi = cell(row, "MOI"),
        sop = cell(row, "SOP"),
        classification = cell(row, "CLASSIFICATION"),
        classification_date = ClingenRaw.date(cell(row, "CLASSIFICATION DATE"), "CLASSIFICATION DATE", name),
        expert_panel = cell(row, "GCEP"),
        report_url = report
      )
    }.toDF()
  }

  private def curationId(report: String): String = report.split("/").last

  private def parse(text: String): Seq[Seq[String]] = {
    val settings = new CsvParserSettings()
    settings.setLineSeparatorDetectionEnabled(true)
    settings.setNullValue("")
    settings.setEmptyValue("")
    settings.setMaxCharsPerColumn(-1)
    new CsvParser(settings).parseAll(new StringReader(text)).asScala.map(_.toSeq).toSeq
  }

  override val defaultRepartition: DataFrame => DataFrame = Coalesce()
}
