package org.radiant.opendatalake.normalized

import bio.ferlab.datalake.commons.config.{Coalesce, DatasetConf, RuntimeETLContext}
import bio.ferlab.transform.DownloadTransformer
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.{length, trim}
import org.radiant.opendatalake.contracts.ContractETLP
import org.radiant.opendatalake.normalized.io.RawInput

import java.io.ByteArrayInputStream
import java.text.Normalizer
import java.time.LocalDateTime
import java.util.Locale
import scala.io.{BufferedSource, Codec}

case class HpoTerm(id: String,
                   name: String,
                   parents: Seq[String],
                   alt_ids: Seq[String],
                   name_fr: Option[String] = None)

case class HpoFrenchLabel(id: String, source: String, status: String, translation: String)

case class HpoTerms_v1(rc: RuntimeETLContext, version: String, rawStorage: String, tablePrefix: String, database: Option[String] = None, override val warehouse: Option[String] = None)
  extends ContractETLP(rc, sourceDatasetId = "normalized_hpo_terms", tablePrefix, major = 1, database) {

  import spark.implicits._

  private val raw_hpo_terms: DatasetConf = conf.getDataset("raw_hpo_terms")
  private val raw_hpo_terms_fr: DatasetConf = conf.getDataset("raw_hpo_terms_fr")

  private val Official = "OFFICIAL"

  override def extract(lastRunValue: LocalDateTime = minValue,
                       currentRunValue: LocalDateTime = LocalDateTime.now()): Map[String, DataFrame] =
    Map(
      raw_hpo_terms.id -> RawInput.readVersioned(raw_hpo_terms.id, version, rawStorage),
      raw_hpo_terms_fr.id -> RawInput.readVersioned(raw_hpo_terms_fr.id, version, rawStorage)
    )

  private def oboSource(raw: DataFrame): BufferedSource = {
    val files: Array[Array[Byte]] = raw.select("content").as[Array[Byte]].collect()

    require(
      files.length == 1,
      s"Expected exactly one .obo for ${raw_hpo_terms.id} at version '$version', found ${files.length}"
    )

    new BufferedSource(new ByteArrayInputStream(files.head))(Codec.UTF8)
  }

  override def transformSingle(data: Map[String, DataFrame],
                               lastRunValue: LocalDateTime = minValue,
                               currentRunValue: LocalDateTime = LocalDateTime.now()): DataFrame = {
    val terms: Seq[HpoTerm] = DownloadTransformer.downloadOntologyData(oboSource(data(raw_hpo_terms.id)))
      .filter(_.id.nonEmpty)
      .map(t => HpoTerm(t.id, t.name, t.parents.map(_.id), t.alternateIds))

    require(
      terms.nonEmpty,
      s"No HPO term parsed from ${raw_hpo_terms.id} at version '$version': the .obo is missing, empty, or not " +
        "readable as OBO (obo-parser reports a read failure as an empty result)"
    )

    val (named, outcomes) = withFrenchNames(terms, data(raw_hpo_terms_fr.id))
    def count(outcome: String): Int = outcomes.getOrElse(outcome, 0)
    log.info(
      s"HPO French names at version '$version': ${count("translated")} translated, ${count("untranslated")} " +
        s"without translation; skipped: ${count("candidate")} candidate, ${count("stale")} stale, " +
        s"${count("conflicting")} conflicting"
    )

    spark.createDataset(named).toDF()
  }

  private[normalized] def withFrenchNames(terms: Seq[HpoTerm], raw: DataFrame): (Seq[HpoTerm], Map[String, Int]) = {
    val labels: Map[String, Seq[HpoFrenchLabel]] = raw
      .where($"predicate_id" === "rdfs:label")
      .select(
        trim($"subject_id") as "id",
        trim($"source_value") as "source",
        trim($"translation_status") as "status",
        trim($"translation_value") as "translation"
      )
      .where(length($"translation") > 0)
      .as[HpoFrenchLabel]
      .collect()
      .toSeq
      .groupBy(_.id)

    require(labels.nonEmpty, s"No French label read from ${raw_hpo_terms_fr.id} at version '$version'")

    val outcomes = terms.map(t => frenchName(t.name, labels.getOrElse(t.id, Nil)))
    (
      terms.zip(outcomes).map { case (term, (nameFr, _)) => term.copy(name_fr = nameFr) },
      outcomes.groupBy(_._2).map { case (outcome, matched) => outcome -> matched.size }
    )
  }

  // Only an official translation of the current English name is kept: a translation of an older name can be wrong.
  // Case, accents, spacing and punctuation do not count; of two translations differing by case, the capitalized one wins.
  private def frenchName(name: String, labels: Seq[HpoFrenchLabel]): (Option[String], String) = {
    val current = Option(name).map(comparable)
    labels
      .filter(l => l.status == Official && current.exists(c => Option(l.source).map(comparable).contains(c)))
      .map(_.translation)
      .groupBy(_.toLowerCase(Locale.ROOT))
      .values
      .map(_.min)
      .toList match {
      case Seq(nameFr) => (Some(nameFr), "translated")
      case Seq() if labels.exists(_.status == Official) => (None, "stale")
      case Seq() if labels.nonEmpty => (None, "candidate")
      case Seq() => (None, "untranslated")
      case _ => (None, "conflicting")
    }
  }

  private def comparable(text: String): String =
    Normalizer
      .normalize(text.toLowerCase(Locale.ROOT), Normalizer.Form.NFKD)
      .replaceAll("\\p{M}", "")
      .replaceAll("[^a-z0-9]", "")

  override val defaultRepartition: DataFrame => DataFrame = Coalesce()
}
