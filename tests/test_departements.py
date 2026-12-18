from common.departements import DEPARTEMENTS, REGIONS, code_departement_sql, ref_rows


def test_referentiel_complet():
    assert len(DEPARTEMENTS) == 96                      # 94 numériques + 2A/2B
    assert {"2A", "2B"} <= set(DEPARTEMENTS)
    assert len(REGIONS) == 13                           # régions métropolitaines
    assert all(r in REGIONS for _, (_, r) in DEPARTEMENTS.items())


def test_ref_rows():
    lignes = ref_rows()
    assert len(lignes) == 96
    assert ("75", "Paris", "11", REGIONS["11"]) in lignes


def test_code_departement_corse_et_metropole(spark):
    df = spark.createDataFrame([("75015",), ("01000",), ("20000",), ("20290",), ("97400",)], ["cp"])
    codes = [r[0] for r in df.selectExpr(code_departement_sql("cp")).collect()]
    assert codes == ["75", "01", "2A", "2B", "97"]
