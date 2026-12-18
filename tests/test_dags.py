import os

import pytest

airflow = pytest.importorskip("airflow")
DAGS = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "dags")


@pytest.fixture(scope="module")
def dagbag():
    from airflow.models import DagBag
    return DagBag(dag_folder=DAGS, include_examples=False)


def test_aucune_erreur_import(dagbag):
    assert dagbag.import_errors == {}
    assert set(dagbag.dag_ids) == {"observatoire_chaine_batch", "observatoire_prediction_horaire",
                                   "observatoire_maintenance"}


def test_chaine_batch_ordre(dagbag):
    dag = dagbag.get_dag("observatoire_chaine_batch")
    assert dag.get_task("silver_qualite").upstream_task_ids == {"bronze"}
    assert dag.get_task("gold_cube").upstream_task_ids == {"silver_qualite"}
    assert {"ml_entrainement", "pas_d_entrainement"} == dag.get_task("reentrainer_ou_non").downstream_task_ids
    assert dag.max_active_runs == 1


def test_jobs_spark_dans_le_pool(dagbag):
    """Les jobs Spark partagent un pool à 1 place : jamais deux JVM Spark en même temps (mémoire)."""
    for dag in dagbag.dags.values():
        for t in dag.tasks:
            if "spark-submit" in str(getattr(t, "bash_command", "")):
                assert t.pool == "spark", f"{dag.dag_id}.{t.task_id} hors du pool spark"


def test_dags_actifs_a_la_creation(dagbag):
    """Sur une installation neuve, les 3 DAG doivent tourner sans intervention manuelle."""
    for dag in dagbag.dags.values():
        assert dag.is_paused_upon_creation is False, dag.dag_id
