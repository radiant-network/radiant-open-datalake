package org.radiant.opendatalake.normalized.orphanet

import bio.ferlab.datalake.commons.config.{Coalesce, DatasetConf, RuntimeETLContext}
import org.apache.spark.sql.DataFrame
import org.radiant.opendatalake.contracts.ContractETLP
import org.radiant.opendatalake.normalized.io.RawInput

import java.io.ByteArrayInputStream
import java.time.LocalDateTime
import scala.xml.{Elem, Node, NodeSeq, XML}

case class OrphanetGeneDisorder(orpha_code: Long,
                                disorder_id: Long,
                                expert_link: String,
                                name: String,
                                disorder_type_id: Long,
                                disorder_type_name: String,
                                disorder_group_id: Long,
                                disorder_group_name: String,
                                gene_source_of_validation: String,
                                gene_id: Long,
                                gene_symbol: String,
                                gene_name: String,
                                gene_synonym_list: Seq[String],
                                ensembl_gene_id: Option[String],
                                HGNC_gene_id: Option[String],
                                omim_gene_id: Option[String],
                                reactome_gene_id: Option[String],
                                swiss_prot_gene_id: Option[String],
                                association_type: String,
                                association_type_id: Long,
                                gene_locus_id: Option[Long],
                                gene_locus: Option[String],
                                average_age_of_onset: Option[Seq[String]],
                                type_of_inheritance: Option[Seq[String]])

/** One row per gene-disorder association of product6 that names a gene, with the onset ages and inheritance of product9. */
case class Orphanet_v2(rc: RuntimeETLContext, version: String, rawStorage: String, tablePrefix: String, database: Option[String] = None, override val warehouse: Option[String] = None)
  extends ContractETLP(rc, sourceDatasetId = "normalized_orphanet", tablePrefix, major = 2, database) {

  import spark.implicits._

  private val raw_orphanet_gene_association: DatasetConf = conf.getDataset("raw_orphanet_gene_association")
  private val raw_orphanet_disease_history: DatasetConf = conf.getDataset("raw_orphanet_disease_history")

  private case class History(onsets: Seq[String], inheritances: Seq[String])

  override def extract(lastRunValue: LocalDateTime = minValue,
                       currentRunValue: LocalDateTime = LocalDateTime.now()): Map[String, DataFrame] =
    Seq(raw_orphanet_gene_association, raw_orphanet_disease_history)
      .map(dataset => dataset.id -> RawInput.readVersioned(dataset.id, version, rawStorage))
      .toMap

  override def transformSingle(data: Map[String, DataFrame],
                               lastRunValue: LocalDateTime = minValue,
                               currentRunValue: LocalDateTime = LocalDateTime.now()): DataFrame = {
    val histories = disorders(data, raw_orphanet_disease_history).map(disorder => orphaCode(disorder) -> history(disorder)).toMap

    val associations = for {
      disorder <- disorders(data, raw_orphanet_gene_association)
      association <- disorder \ "DisorderGeneAssociationList" \ "DisorderGeneAssociation"
    } yield (disorder, association)
    val (withGene, withoutGene) = associations.partition { case (_, association) => (association \ "Gene").nonEmpty }
    require(withGene.nonEmpty, s"Orphanet ${raw_orphanet_gene_association.id} has no gene association")
    log.info(s"Orphanet: ${withGene.length} gene associations, ${withoutGene.length} skipped without a gene")

    withGene.map { case (disorder, association) => toRow(disorder, association, histories.get(orphaCode(disorder))) }.toDF()
  }

  private def disorders(data: Map[String, DataFrame], dataset: DatasetConf): Seq[Node] = {
    val files = data(dataset.id).select("content").as[Array[Byte]].collect()
    require(files.length == 1, s"Expected exactly one XML file for ${dataset.id} at version '$version', found ${files.length}")
    val root: Elem = XML.load(new ByteArrayInputStream(files.head))
    require(root.label == "NJDBOR", s"Orphanet ${dataset.id} root element is <${root.label}>, expected <NJDBOR>")
    val disorders = root \ "DisorderList" \ "Disorder"
    require(disorders.nonEmpty, s"Orphanet ${dataset.id} has no disorder")
    disorders
  }

  private def history(disorder: Node): History = History(
    onsets = (disorder \ "DisorderAverageAgeOfOnsetAssociationList" \ "DisorderAverageAgeOfOnsetAssociation" \ "AverageAgeOfOnset" \ "Name").map(_.text),
    inheritances = (disorder \ "DisorderTypeOfInheritanceAssociationList" \ "DisorderTypeOfInheritanceAssociation" \ "TypeOfInheritance" \ "Name").map(_.text)
  )

  private def toRow(disorder: Node, association: Node, history: Option[History]): OrphanetGeneDisorder = {
    val gene = (association \ "Gene").head
    val locus = (gene \ "Locus").headOption
    OrphanetGeneDisorder(
      orpha_code = orphaCode(disorder),
      disorder_id = id(disorder \ "@id", "Disorder"),
      expert_link = (disorder \ "ExpertLinkList" \ "ExpertLink").headOption.map(_.text).orNull,
      name = required(disorder \ "Name", "Disorder name"),
      disorder_type_id = id(disorder \ "DisorderType" \ "@id", "DisorderType"),
      disorder_type_name = (disorder \ "DisorderType" \ "Name").text,
      disorder_group_id = id(disorder \ "DisorderGroup" \ "@id", "DisorderGroup"),
      disorder_group_name = (disorder \ "DisorderGroup" \ "Name").text,
      gene_source_of_validation = (association \ "SourceOfValidation").text,
      gene_id = id(gene \ "@id", "Gene"),
      gene_symbol = required(gene \ "Smb", "Gene symbol"),
      gene_name = (gene \ "Name").text,
      // SynonymSymbolList is empty throughout release 1.15, so the name of its elements is unknown.
      gene_synonym_list = (gene \ "SynonymSymbolList" \ "_" ++ gene \ "SynonymNameList" \ "SynonymName").map(_.text),
      ensembl_gene_id = reference(gene, "Ensembl"),
      HGNC_gene_id = reference(gene, "HGNC"),
      omim_gene_id = reference(gene, "OMIM"),
      reactome_gene_id = reference(gene, "Reactome"),
      swiss_prot_gene_id = reference(gene, "SwissProt"),
      association_type = required(association \ "Type" \ "Name", "Association type"),
      association_type_id = id(association \ "Type" \ "@id", "Association type"),
      gene_locus_id = locus.map(l => id(l \ "@id", "Locus")),
      gene_locus = locus.map(l => (l \ "Name").text),
      average_age_of_onset = history.map(_.onsets),
      type_of_inheritance = history.map(_.inheritances)
    )
  }

  private def reference(gene: Node, source: String): Option[String] =
    (gene \ "GeneExternalReferenceSourceAssociationList" \ "GeneExternalReferenceSourceAssociation")
      .find(reference => (reference \ "ExternalReferenceSource" \ "Source").text == source)
      .map(reference => (reference \ "Reference").text)

  private def orphaCode(disorder: Node): Long = id(disorder \ "OrphaCode", "OrphaCode")

  private def id(value: NodeSeq, what: String): Long = {
    val digits = value.text.stripPrefix(":")
    require(digits.matches("\\d+"), s"Orphanet $what id '${value.text}' is not numeric")
    digits.toLong
  }

  private def required(value: NodeSeq, what: String): String = {
    require(value.text.nonEmpty, s"Orphanet $what is missing")
    value.text
  }

  override val defaultRepartition: DataFrame => DataFrame = Coalesce()
}
