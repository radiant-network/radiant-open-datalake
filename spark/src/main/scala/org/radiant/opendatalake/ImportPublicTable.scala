package org.radiant.opendatalake

import bio.ferlab.datalake.commons.config.RuntimeETLContext
import org.radiant.opendatalake.contracts.ContractRunner
import org.radiant.opendatalake.normalized._
import org.radiant.opendatalake.normalized.gnomad._
import org.radiant.opendatalake.normalized.refseq.{RefSeqAnnotation, RefSeqHumanGenes}
import org.radiant.opendatalake.mainutils.{Database, RawStorage, Version, Warehouse}
import mainargs.{ParserForMethods, main}

object ImportPublicTable {

  @main
  def annovar_scores(rc: RuntimeETLContext): Unit = AnnovarScores.run(rc)

  /** One ClinGen dosage release feeds two contract tables; each is its own contract source in contracts.yml. */
  private val ClingenDosageSources = Seq("clingen_dosage_gene", "clingen_dosage_region")

  @main
  def clingen_dosage(rc: RuntimeETLContext, version: Version, rawStorage: RawStorage, database: Database, warehouse: Warehouse): Unit =
    ClingenDosageSources.foreach(source =>
      ContractRunner.run(source, rc, version.value, rawStorage.value, database = Some(database.value), warehouse = Some(warehouse.value))
    )

  /** The Evidence Repository export feeds the clingen_variant_classification contract. */
  @main
  def clingen_erepo(rc: RuntimeETLContext, version: Version, rawStorage: RawStorage, database: Database, warehouse: Warehouse): Unit =
    ContractRunner.run("clingen_variant_classification", rc, version.value, rawStorage.value, database = Some(database.value), warehouse = Some(warehouse.value))

  @main
  def clingen_gene_validity(rc: RuntimeETLContext, version: Version, rawStorage: RawStorage, database: Database, warehouse: Warehouse): Unit =
    ContractRunner.run("clingen_gene_validity", rc, version.value, rawStorage.value, database = Some(database.value), warehouse = Some(warehouse.value))

  /** One ClinVar version feeds two contract tables; each is its own contract source in contracts.yml. */
  private val ClinvarSources = Seq("clinvar", "clinvar_missense")

  @main
  def clinvar(rc: RuntimeETLContext, version: Version, rawStorage: RawStorage, database: Database, warehouse: Warehouse): Unit =
    ClinvarSources.foreach(source =>
      ContractRunner.run(source, rc, version.value, rawStorage.value, database = Some(database.value), warehouse = Some(warehouse.value))
    )

  @main
  def clinvar_rcv(rc: RuntimeETLContext, version: Version, rawStorage: RawStorage, database: Database, warehouse: Warehouse): Unit =
    ContractRunner.run("clinvar_rcv", rc, version.value, rawStorage.value, database = Some(database.value), warehouse = Some(warehouse.value))

  @main
  def dbnsfp(rc: RuntimeETLContext, version: Version, rawStorage: RawStorage, database: Database, warehouse: Warehouse): Unit =
    ContractRunner.run("dbnsfp", rc, version.value, rawStorage.value, database = Some(database.value), warehouse = Some(warehouse.value))

  @main
  def dbsnp(rc: RuntimeETLContext, version: Version, rawStorage: RawStorage, database: Database, warehouse: Warehouse): Unit =
    ContractRunner.run("dbsnp", rc, version.value, rawStorage.value, database = Some(database.value), warehouse = Some(warehouse.value))

  @main
  def ddd(rc: RuntimeETLContext, version: Version, rawStorage: RawStorage, database: Database, warehouse: Warehouse): Unit =
    ContractRunner.run("ddd", rc, version.value, rawStorage.value, database = Some(database.value), warehouse = Some(warehouse.value))

  /** One Ensembl GFF3 release feeds five contract tables; each is its own contract source in contracts.yml. */
  private val EnsemblSources = Seq("ensembl_gene", "ensembl_transcript", "ensembl_exon", "ensembl_exon_by_gene", "ensembl_cds")

  @main
  def ensembl(rc: RuntimeETLContext, version: Version, rawStorage: RawStorage, database: Database, warehouse: Warehouse): Unit =
    EnsemblSources.foreach(source =>
      ContractRunner.run(source, rc, version.value, rawStorage.value, database = Some(database.value), warehouse = Some(warehouse.value))
    )

  @main
  def ensembl_mapping(rc: RuntimeETLContext): Unit = EnsemblMapping.run(rc)

  @main
  def gnomad_cnv(rc: RuntimeETLContext, version: Version, rawStorage: RawStorage, database: Database, warehouse: Warehouse): Unit =
    ContractRunner.run("gnomad_cnv", rc, version.value, rawStorage.value, database = Some(database.value), warehouse = Some(warehouse.value))

  @main
  def gnomad_joint(rc: RuntimeETLContext, version: Version, rawStorage: RawStorage, database: Database, warehouse: Warehouse): Unit =
    ContractRunner.run("gnomad_joint", rc, version.value, rawStorage.value, database = Some(database.value), warehouse = Some(warehouse.value))

  @main
  def gnomad_sv(rc: RuntimeETLContext, version: Version, rawStorage: RawStorage, database: Database, warehouse: Warehouse): Unit =
    ContractRunner.run("gnomad_sv", rc, version.value, rawStorage.value, database = Some(database.value), warehouse = Some(warehouse.value))

  @main
  def gnomad_constraint(rc: RuntimeETLContext, version: Version, rawStorage: RawStorage, database: Database, warehouse: Warehouse): Unit =
    ContractRunner.run("gnomad_constraint", rc, version.value, rawStorage.value, database = Some(database.value), warehouse = Some(warehouse.value))

  /** One HGNC release feeds three contract tables; each is its own contract source in contracts.yml. */
  private val HgncSources = Seq("hgnc", "hgnc_withdrawn", "hgnc_xref")

  @main
  def hgnc(rc: RuntimeETLContext, version: Version, rawStorage: RawStorage, database: Database, warehouse: Warehouse): Unit =
    HgncSources.foreach(source =>
      ContractRunner.run(source, rc, version.value, rawStorage.value, database = Some(database.value), warehouse = Some(warehouse.value))
    )

  @main
  def hpo(rc: RuntimeETLContext): Unit = HPOGeneSet.run(rc)

  @main
  def hpo_genes(rc: RuntimeETLContext, version: Version, rawStorage: RawStorage, database: Database, warehouse: Warehouse): Unit =
    ContractRunner.run("hpo_genes", rc, version.value, rawStorage.value, database = Some(database.value), warehouse = Some(warehouse.value))

  @main
  def hpo_terms(rc: RuntimeETLContext, version: Version, rawStorage: RawStorage, database: Database, warehouse: Warehouse): Unit =
    ContractRunner.run("hpo_terms", rc, version.value, rawStorage.value, database = Some(database.value), warehouse = Some(warehouse.value))

  @main
  def mane(rc: RuntimeETLContext, version: Version, rawStorage: RawStorage, database: Database, warehouse: Warehouse): Unit =
    ContractRunner.run("mane", rc, version.value, rawStorage.value, database = Some(database.value), warehouse = Some(warehouse.value))

  @main
  def mondo(rc: RuntimeETLContext, version: Version, rawStorage: RawStorage, database: Database, warehouse: Warehouse): Unit =
    ContractRunner.run("mondo", rc, version.value, rawStorage.value, database = Some(database.value), warehouse = Some(warehouse.value))

  @main
  def omim(rc: RuntimeETLContext, version: Version, rawStorage: RawStorage, database: Database, warehouse: Warehouse): Unit =
    ContractRunner.run("omim", rc, version.value, rawStorage.value, database = Some(database.value), warehouse = Some(warehouse.value))

  @main(name = "1000genomes")
  def one_thousand_genomes(rc: RuntimeETLContext, version: Version, rawStorage: RawStorage, database: Database, warehouse: Warehouse): Unit =
    ContractRunner.run("1000_genomes", rc, version.value, rawStorage.value, database = Some(database.value), warehouse = Some(warehouse.value))

  @main
  def orphanet(rc: RuntimeETLContext, version: Version, rawStorage: RawStorage, database: Database, warehouse: Warehouse): Unit =
    ContractRunner.run("orphanet", rc, version.value, rawStorage.value, database = Some(database.value), warehouse = Some(warehouse.value))

  @main
  def refseq_annotation(rc: RuntimeETLContext): Unit = RefSeqAnnotation.run(rc)

  @main
  def refseq_human_genes(rc: RuntimeETLContext): Unit = RefSeqHumanGenes.run(rc)

  @main
  def spliceai(rc: RuntimeETLContext, version: Version, rawStorage: RawStorage, database: Database, warehouse: Warehouse): Unit =
    ContractRunner.run("spliceai", rc, version.value, rawStorage.value, database = Some(database.value), warehouse = Some(warehouse.value))

  @main
  def topmed_bravo(rc: RuntimeETLContext, version: Version, rawStorage: RawStorage, database: Database, warehouse: Warehouse): Unit =
    ContractRunner.run("topmed_bravo", rc, version.value, rawStorage.value, database = Some(database.value), warehouse = Some(warehouse.value))

  @main
  def ucsc_simple_repeat(rc: RuntimeETLContext, version: Version, rawStorage: RawStorage, database: Database, warehouse: Warehouse): Unit =
    ContractRunner.run("ucsc_simple_repeat", rc, version.value, rawStorage.value, database = Some(database.value), warehouse = Some(warehouse.value))

  def main(args: Array[String]): Unit = ParserForMethods(this).runOrThrow(args, allowPositional = true)

}


