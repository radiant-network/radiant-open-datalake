def test_dag_loads_without_errors(dag_bag):
    dag = dag_bag.get_dag(dag_id="opendatalake-discover-new-source-versions")
    assert dag is not None
    assert not dag_bag.import_errors


def test_dag_has_expected_tasks(dag_bag):
    dag = dag_bag.get_dag(dag_id="opendatalake-discover-new-source-versions")
    expected_tasks = {
        "clingen_dosage_check_for_update",
        "clingen_erepo_check_for_update",
        "clingen_gene_validity_check_for_update",
        "clinvar_check_for_update",
        "clinvar_rcv_check_for_update",
        "dbsnp_check_for_update",
        "ddd_check_for_update",
        "hgnc_check_for_update",
        "mondo_check_for_update",
        "hpo_terms_check_for_update",
        "hpo_genes_check_for_update",
        "orphanet_check_for_update",
        "ucsc_simple_repeat_check_for_update",
    }
    assert set(dag.task_ids) == expected_tasks
