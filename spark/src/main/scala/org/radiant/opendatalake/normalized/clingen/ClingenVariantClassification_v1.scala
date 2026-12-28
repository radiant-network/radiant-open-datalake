package org.radiant.opendatalake.normalized.clingen

import bio.ferlab.datalake.commons.config.{Coalesce, DatasetConf, RuntimeETLContext}
import org.apache.spark.sql.DataFrame
import org.radiant.opendatalake.contracts.ContractETLP
import org.radiant.opendatalake.normalized.io.RawInput

import java.sql.Date
import java.time.LocalDateTime

case class ClingenVariantClassification(uuid: String,
                                        variation_id: Int,
                                        caid: Option[String],
                                        variation_name: Option[String],
                                        hgvs: Seq[String],
                                        symbol: String,
                                        disease: String,
                                        mondo_id: String,
                                        moi: Option[String],
                                        classification: String,
                                        criteria: Seq[String],
                                        pmids: Seq[Long],
                                        expert_panel: String,
                                        approval_date: Date,
                                        published_date: Date,
                                        retracted: Boolean,
                                        url: String)

/**
  * One row per VCEP classification of the ClinGen Evidence Repository export that has a ClinVar Variation ID: the
  * export's, else the one the ClinGen Allele Registry gives for its Allele Registry Id. A row with neither is dropped.
  */
case class ClingenVariantClassification_v1(rc: RuntimeETLContext, version: String, rawStorage: String, tablePrefix: String, database: Option[String] = None, override val warehouse: Option[String] = None)
  extends ContractETLP(rc, sourceDatasetId = "normalized_clingen_variant_classification", tablePrefix, major = 1, database) {

  import spark.implicits._

  private val raw_clingen_erepo: DatasetConf = conf.getDataset("raw_clingen_erepo")
  private val raw_clingen_allele_registry_clinvar: DatasetConf = conf.getDataset("raw_clingen_allele_registry_clinvar")

  private val name = "Evidence Repository"
  private val columns = Seq("#Variation", "ClinVar Variation Id", "Allele Registry Id", "HGVS Expressions",
    "HGNC Gene Symbol", "Disease", "Mondo Id", "Mode of Inheritance", "Assertion", "Applied Evidence Codes (Met)",
    "Applied Evidence Codes (Not Met)", "Summary of interpretation", "PubMed Articles", "Expert Panel", "Guideline",
    "Approval Date", "Published Date", "Retracted", "Evidence Repo Link", "Uuid")
  private val registryName = "Allele Registry ClinVar"
  private val registryColumns = Seq("caid", "variation_id")
  private val Missing = "-"
  private val Separator = ", "

  override def extract(lastRunValue: LocalDateTime = minValue,
                       currentRunValue: LocalDateTime = LocalDateTime.now()): Map[String, DataFrame] =
    Seq(raw_clingen_erepo, raw_clingen_allele_registry_clinvar)
      .map(raw => raw.id -> RawInput.readVersioned(raw.id, version, rawStorage))
      .toMap

  override def transformSingle(data: Map[String, DataFrame],
                               lastRunValue: LocalDateTime = minValue,
                               currentRunValue: LocalDateTime = LocalDateTime.now()): DataFrame = {
    val registry = variationIdsByCaid(ClingenRaw.text(data(raw_clingen_allele_registry_clinvar.id), registryName))
    val cells = table(ClingenRaw.text(data(raw_clingen_erepo.id), name), columns, name)
    ClingenRaw.requireRows(cells, "classification", name)
    def cell(row: Seq[String], column: String): String = row(columns.indexOf(column))
    def present(value: String): Option[String] = Option(value).filter(v => v.nonEmpty && v != Missing)
    def list(value: String): Seq[String] = if (value.isEmpty) Seq.empty else value.split(Separator).toSeq

    val withVariationId = cells.map { row =>
      val caid = present(cell(row, "Allele Registry Id"))
      val variationId = present(cell(row, "ClinVar Variation Id")) match {
        case Some(id) => Some(id.toInt)
        case None => caid.flatMap(registry.get)
      }
      (row, caid, variationId)
    }
    val (kept, dropped) = withVariationId.partition(_._3.isDefined)
    ClingenRaw.requireRows(kept, "classification with a Variation ID", name)
    ClingenRaw.requireUnique(kept.map { case (row, _, _) => cell(row, "Uuid") }, "Uuid", name)
    val fromRegistry = kept.count { case (row, _, _) => present(cell(row, "ClinVar Variation Id")).isEmpty }
    log.info(s"ClinGen $name: ${kept.length} classifications kept, $fromRegistry of them with the Variation ID of the " +
      s"Allele Registry, ${dropped.length} dropped without a Variation ID")

    kept.map { case (row, caid, variationId) =>
      ClingenVariantClassification(
        uuid = cell(row, "Uuid"),
        variation_id = variationId.get,
        caid = caid,
        variation_name = present(cell(row, "#Variation")),
        hgvs = list(cell(row, "HGVS Expressions")),
        symbol = cell(row, "HGNC Gene Symbol"),
        disease = cell(row, "Disease"),
        mondo_id = cell(row, "Mondo Id"),
        moi = present(cell(row, "Mode of Inheritance")),
        classification = cell(row, "Assertion"),
        criteria = list(cell(row, "Applied Evidence Codes (Met)")),
        pmids = cell(row, "PubMed Articles").split(",").map(_.trim).filter(_.nonEmpty).map(_.toLong).distinct.toSeq,
        expert_panel = cell(row, "Expert Panel"),
        approval_date = ClingenRaw.date(cell(row, "Approval Date"), "Approval Date", name),
        published_date = ClingenRaw.date(cell(row, "Published Date"), "Published Date", name),
        retracted = retracted(cell(row, "Retracted")),
        url = cell(row, "Evidence Repo Link")
      )
    }.toDF()
  }

  // Unquoted TSV: a free-text cell can hold a comma or a double quote.
  private def table(text: String, expected: Seq[String], name: String): Seq[Seq[String]] = {
    val rows = ClingenRaw.lines(text).map(_.split("\t", -1).toSeq)
    ClingenRaw.requireHeader(rows.headOption.getOrElse(Seq.empty), expected, name)
    ClingenRaw.requireCells(rows.tail, expected.length, name)
    rows.tail
  }

  private def variationIdsByCaid(text: String): Map[String, Int] =
    table(text, registryColumns, registryName).map(row => row.head -> row(1).toInt).toMap

  private def retracted(value: String): Boolean = value match {
    case "true" => true
    case "false" => false
    case other => throw new IllegalArgumentException(s"ClinGen $name Retracted '$other' is not true or false")
  }

  override val defaultRepartition: DataFrame => DataFrame = Coalesce()
}
