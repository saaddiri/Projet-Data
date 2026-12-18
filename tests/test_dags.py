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
