package org.radiant.opendatalake.normalized

import bio.ferlab.datalake.commons.config.{Coalesce, DatasetConf, RuntimeETLContext}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.radiant.opendatalake.contracts.ContractETLP
import org.radiant.opendatalake.normalized.io.RawInput

import java.time.LocalDateTime

case class ClinvarMissense(variation_id: Int,
                           refseq_protein_id: String,
                           aa_change: String,
                           ref_aa: String,
                           protein_position: Int,
                           alt_aa: String)

/** One row per ClinVar variation and missense change on a RefSeq protein, as ClinVar translates it in hgvs4variation. */
case class ClinvarMissense_v1(rc: RuntimeETLContext, version: String, rawStorage: String, tablePrefix: String, database: Option[String] = None, override val warehouse: Option[String] = None)
  extends ContractETLP(rc, sourceDatasetId = "normalized_clinvar_missense", tablePrefix, major = 1, database) {

  import spark.implicits._

  private val raw_clinvar_hgvs: DatasetConf = conf.getDataset("raw_clinvar_hgvs")

  private val expectedHeader = Seq("Symbol", "GeneID", "VariationID", "AlleleID", "Type", "Assembly", "NucleotideExpression",
    "NucleotideChange", "ProteinExpression", "ProteinChange", "UsedForNaming", "Submitted", "OnRefSeqGene")

  private val aminoAcids = Seq("Ala", "Arg", "Asn", "Asp", "Cys", "Gln", "Glu", "Gly", "His", "Ile",
    "Leu", "Lys", "Met", "Phe", "Pro", "Ser", "Thr", "Trp", "Tyr", "Val")

  private val substitution = "^p\\.([A-Z][a-z]{2})(\\d+)([A-Z][a-z]{2})$"

  override def extract(lastRunValue: LocalDateTime = minValue,
                       currentRunValue: LocalDateTime = LocalDateTime.now()): Map[String, DataFrame] =
    Map(raw_clinvar_hgvs.id -> RawInput.readVersionedText(raw_clinvar_hgvs.id, version, rawStorage))

  override def transformSingle(data: Map[String, DataFrame],
                               lastRunValue: LocalDateTime = minValue,
                               currentRunValue: LocalDateTime = LocalDateTime.now()): DataFrame = {
    val lines = data(raw_clinvar_hgvs.id)

    // The header follows a preamble that also starts with "#", but only the header has tabs.
    val header = lines.filter(col("value").startsWith("#") && col("value").contains("\t")).as[String].take(1)
      .headOption.map(_.stripPrefix("#").split("\t", -1).toSeq).getOrElse(Seq.empty)
    require(header == expectedHeader, s"hgvs4variation header is ${header.mkString("[", ", ", "]")}, expected ${expectedHeader.mkString("[", ", ", "]")}")

    val cells = split(col("value"), "\t", -1)
    def cell(column: String) = cells(expectedHeader.indexOf(column))

    val missense = lines
      .filter(!col("value").startsWith("#"))
      .select(cell("VariationID") as "id", cell("NucleotideExpression") as "nucleotide", cell("ProteinExpression") as "protein", cell("ProteinChange") as "aa_change")
      // An absent protein expression is "-", so the RefSeq rule drops it too. YP_ is the prefix of the mitochondrial proteins.
      // With no nucleotide expression ("-"), the protein change is not a translation and can name the wrong residue.
      .filter(col("nucleotide") =!= "-" && col("protein").rlike("^[NY]P_") && col("aa_change").rlike(substitution))
      .select(
        when(col("id").cast("int").isNull, raise_error(concat(lit("hgvs4variation VariationID is not a number: '"), col("id"), lit("'"))))
          .otherwise(col("id").cast("int")) as "variation_id",
        substring_index(col("protein"), ":", 1) as "refseq_protein_id",
        col("aa_change"),
        regexp_extract(col("aa_change"), substitution, 1) as "ref_aa",
        regexp_extract(col("aa_change"), substitution, 2).cast("int") as "protein_position",
        regexp_extract(col("aa_change"), substitution, 3) as "alt_aa"
      )
      .filter(col("ref_aa").isin(aminoAcids: _*) && col("alt_aa").isin(aminoAcids: _*) && col("ref_aa") =!= col("alt_aa"))

    // Checked before the distinct, so that it stops at the first row instead of reading the whole file.
    require(!missense.isEmpty, "hgvs4variation holds no missense change on a RefSeq protein")

    missense.distinct()
  }

  override val defaultRepartition: DataFrame => DataFrame = Coalesce()
}
