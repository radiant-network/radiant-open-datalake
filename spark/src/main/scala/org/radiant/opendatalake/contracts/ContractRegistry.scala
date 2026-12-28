package org.radiant.opendatalake.contracts

import bio.ferlab.datalake.commons.config.SimpleConfiguration
import bio.ferlab.datalake.spark3.etl.v4.ETL
import org.radiant.opendatalake.config.Contract
import org.radiant.opendatalake.normalized.{ClinvarMissense_v1, ClinvarRcv_v1, Clinvar_v1, DBNSFP_v1, DBSNP_v1, DDD_v1, HpoGenes_v1, HpoTerms_v1, Mane_v1, Mondo_v1, OneThousandGenomes_v1, SpliceAi_v1, TopMed_v1, UcscSimpleRepeat_v1}
import org.radiant.opendatalake.normalized.clingen.{ClingenDosageGene_v1, ClingenDosageRegion_v1, ClingenGeneValidity_v1, ClingenVariantClassification_v1}
import org.radiant.opendatalake.normalized.ensembl.{EnsemblCds_v1, EnsemblExonByGene_v1, EnsemblExon_v1, EnsemblGene_v1, EnsemblTranscript_v1}
import org.radiant.opendatalake.normalized.gnomad.{GnomadCNV_v1, GnomadConstraint_v1, GnomadJoint_v1, GnomadSV_v1}
import org.radiant.opendatalake.normalized.hgnc.{HgncWithdrawn_v1, HgncXref_v1, Hgnc_v1}
import org.radiant.opendatalake.normalized.omim.Omim_v1
import org.radiant.opendatalake.normalized.orphanet.Orphanet_v1

import java.time.LocalDateTime


object ContractRegistry {

  type NormalizerETL = ETL[LocalDateTime, SimpleConfiguration]

  private val factories: Map[(String, Int), NormalizerArgs => NormalizerETL] = Map(
    ("1000_genomes", 1) -> (args => OneThousandGenomes_v1(args.rc, args.version, args.rawStorage, args.tablePrefix, args.database, args.warehouse)),
    ("clingen_dosage_gene", 1) -> (args => ClingenDosageGene_v1(args.rc, args.version, args.rawStorage, args.tablePrefix, args.database, args.warehouse)),
    ("clingen_dosage_region", 1) -> (args => ClingenDosageRegion_v1(args.rc, args.version, args.rawStorage, args.tablePrefix, args.database, args.warehouse)),
    ("clingen_gene_validity", 1) -> (args => ClingenGeneValidity_v1(args.rc, args.version, args.rawStorage, args.tablePrefix, args.database, args.warehouse)),
    ("clingen_variant_classification", 1) -> (args => ClingenVariantClassification_v1(args.rc, args.version, args.rawStorage, args.tablePrefix, args.database, args.warehouse)),
    ("clinvar", 1) -> (args => Clinvar_v1(args.rc, args.version, args.rawStorage, args.tablePrefix, args.database, args.warehouse)),
    ("clinvar_missense", 1) -> (args => ClinvarMissense_v1(args.rc, args.version, args.rawStorage, args.tablePrefix, args.database, args.warehouse)),
    ("clinvar_rcv", 1) -> (args => ClinvarRcv_v1(args.rc, args.version, args.rawStorage, args.tablePrefix, args.database, args.warehouse)),
    ("dbnsfp", 1) -> (args => DBNSFP_v1(args.rc, args.version, args.rawStorage, args.tablePrefix, args.database, args.warehouse)),
    ("dbsnp", 1) -> (args => DBSNP_v1(args.rc, args.version, args.rawStorage, args.tablePrefix, args.database, args.warehouse)),
    ("ddd", 1) -> (args => DDD_v1(args.rc, args.version, args.rawStorage, args.tablePrefix, args.database, args.warehouse)),
    ("ensembl_cds", 1) -> (args => EnsemblCds_v1(args.rc, args.version, args.rawStorage, args.tablePrefix, args.database, args.warehouse)),
    ("ensembl_exon", 1) -> (args => EnsemblExon_v1(args.rc, args.version, args.rawStorage, args.tablePrefix, args.database, args.warehouse)),
    ("ensembl_exon_by_gene", 1) -> (args => EnsemblExonByGene_v1(args.rc, args.version, args.rawStorage, args.tablePrefix, args.database, args.warehouse)),
    ("ensembl_gene", 1) -> (args => EnsemblGene_v1(args.rc, args.version, args.rawStorage, args.tablePrefix, args.database, args.warehouse)),
    ("ensembl_transcript", 1) -> (args => EnsemblTranscript_v1(args.rc, args.version, args.rawStorage, args.tablePrefix, args.database, args.warehouse)),
    ("gnomad_cnv", 1) -> (args => GnomadCNV_v1(args.rc, args.version, args.rawStorage, args.tablePrefix, args.database, args.warehouse)),
    ("gnomad_constraint", 1) -> (args => GnomadConstraint_v1(args.rc, args.version, args.rawStorage, args.tablePrefix, args.database, args.warehouse)),
    ("gnomad_joint", 1) -> (args => GnomadJoint_v1(args.rc, args.version, args.rawStorage, args.tablePrefix, args.database, args.warehouse)),
    ("gnomad_sv", 1) -> (args => GnomadSV_v1(args.rc, args.version, args.rawStorage, args.tablePrefix, args.database, args.warehouse)),
    ("hgnc", 1) -> (args => Hgnc_v1(args.rc, args.version, args.rawStorage, args.tablePrefix, args.database, args.warehouse)),
    ("hgnc_withdrawn", 1) -> (args => HgncWithdrawn_v1(args.rc, args.version, args.rawStorage, args.tablePrefix, args.database, args.warehouse)),
    ("hgnc_xref", 1) -> (args => HgncXref_v1(args.rc, args.version, args.rawStorage, args.tablePrefix, args.database, args.warehouse)),
    ("hpo_genes", 1) -> (args => HpoGenes_v1(args.rc, args.version, args.rawStorage, args.tablePrefix, args.database, args.warehouse)),
    ("hpo_terms", 1) -> (args => HpoTerms_v1(args.rc, args.version, args.rawStorage, args.tablePrefix, args.database, args.warehouse)),
    ("mane", 1) -> (args => Mane_v1(args.rc, args.version, args.rawStorage, args.tablePrefix, args.database, args.warehouse)),
    ("mondo", 1) -> (args => Mondo_v1(args.rc, args.version, args.rawStorage, args.tablePrefix, args.database, args.warehouse)),
	("omim", 1) -> (args => Omim_v1(args.rc, args.version, args.rawStorage, args.tablePrefix, args.database, args.warehouse)),
    ("orphanet", 1) -> (args => Orphanet_v1(args.rc, args.version, args.rawStorage, args.tablePrefix, args.database, args.warehouse)),
    ("spliceai", 1) -> (args => SpliceAi_v1(args.rc, args.version, args.rawStorage, args.tablePrefix, args.database, args.warehouse)),
    ("topmed_bravo", 1) -> (args => TopMed_v1(args.rc, args.version, args.rawStorage, args.tablePrefix, args.database, args.warehouse)),
    ("ucsc_simple_repeat", 1) -> (args => UcscSimpleRepeat_v1(args.rc, args.version, args.rawStorage, args.tablePrefix, args.database, args.warehouse))
  )

  def factory(source: String, contract: Contract): Option[NormalizerArgs => NormalizerETL] =
    factories.get((source, contract.major))

  // For test purposes only
  def registeredKeys: Set[(String, Int)] = factories.keySet
}
