"""
Construction « as code » du dashboard métier Superset (API REST Superset 4.1).

Onglet 1 — Où faire le plein maintenant ?       (rt.prix_actuels : alimenté en temps réel)
Onglet 2 — Prévision des hausses à 24 h          (gold.predictions_hausse_24h : modèle MLlib)
Onglet 3 — Analyse historique depuis 2024        (gold.cube_prix, gold.evolution_nationale_jour…)

Sécurité : base de données connectée avec le compte en LECTURE SEULE dwh_reader ;
           utilisateur « analyste » (rôle Gamma) autorisé uniquement sur ce dashboard (DASHBOARD_RBAC).
Usage : python build_dashboard.py [--force]
"""
import json
import os
import sys
import time

import requests

URL = os.environ.get("SUPERSET_URL", "http://localhost:8088")
SLUG = "observatoire-carburants"
S = requests.Session()


def api(method, path, **kw):
    r = S.request(method, f"{URL}/api/v1/{path}", timeout=60, **kw)
    if r.status_code >= 400:
        raise RuntimeError(f"{method} {path} -> {r.status_code} {r.text[:400]}")
    return r.json() if r.text else {}


def connexion():
    for _ in range(60):
        try:
            if requests.get(f"{URL}/health", timeout=5).ok:
                break
        except requests.RequestException:
            pass
        time.sleep(5)
    tok = api("POST", "security/login", json={"username": os.environ["SUPERSET_ADMIN_USER"],
                                              "password": os.environ["SUPERSET_ADMIN_PASSWORD"],
                                              "provider": "db", "refresh": True})["access_token"]
    S.headers["Authorization"] = f"Bearer {tok}"
    S.headers["X-CSRFToken"] = api("GET", "security/csrf_token/")["result"]
    S.headers["Referer"] = URL


def chercher(ressource, colonne, valeur):
    q = json.dumps({"filters": [{"col": colonne, "opr": "eq", "value": valeur}]})
    res = api("GET", f"{ressource}/?q={q}")["result"]
    return res[0]["id"] if res else None


def base_de_donnees():
    nom = "Entrepôt DWH (lecture seule)"
    db_id = chercher("database", "database_name", nom)
    if db_id:
        return db_id
    return api("POST", "database/", json={
        "database_name": nom,
        "sqlalchemy_uri": f"postgresql+psycopg2://dwh_reader:{os.environ['DWH_READER_PASSWORD']}@postgres:5432/dwh",
        "expose_in_sqllab": True, "allow_dml": False, "allow_ctas": False, "allow_cvas": False})["id"]


def dataset(db, schema, table, sql=None):
    existant = chercher("dataset", "table_name", table)
    if existant:
        return existant
    body = {"database": db, "schema": schema, "table_name": table}
    if sql:
        body["sql"] = sql
    return api("POST", "dataset/", json=body)["id"]


def metrique(expr, label):
    return {"expressionType": "SQL", "sqlExpression": expr, "label": label}


def filtre(sql):
    return {"clause": "WHERE", "expressionType": "SQL", "sqlExpression": sql}


def graphique(nom, ds, viz, params):
    params = {"viz_type": viz, "datasource": f"{ds}__table", **params}
    return api("POST", "chart/", json={"slice_name": nom, "viz_type": viz, "datasource_id": ds,
                                       "datasource_type": "table", "params": json.dumps(params)})["id"]


def supprimer_existant():
    dash = chercher("dashboard", "slug", SLUG)
    if dash:
        for c in api("GET", f"dashboard/{dash}/charts")["result"]:
            api("DELETE", f"chart/{c['id']}")
        api("DELETE", f"dashboard/{dash}")
    for t in ("prix_actuels_rt", "prix_departement_rt", "predictions_departement", "predictions_hausse_24h",
              "cube_prix", "evolution_nationale_jour", "prix_jour_departement"):
        d = chercher("dataset", "table_name", t)
        if d:
            api("DELETE", f"dataset/{d}")


def main():
    connexion()
    if chercher("dashboard", "slug", SLUG):
        if "--force" not in sys.argv:
            print("Dashboard déjà présent (--force pour le reconstruire)")
            return
        supprimer_existant()
    db = base_de_donnees()

    # ------------------------------------------------------------- jeux de données
    ds_rt = dataset(db, "rt", "prix_actuels_rt", sql=(
        "SELECT station_id, carburant, prix, maj_ts, adresse, ville, cp, departement, code_departement, "
        "region, latitude, longitude, automate_24_24 FROM rt.prix_actuels "
        "WHERE maj_ts > now() - interval '7 days'"))
    ds_rt_dep = dataset(db, "rt", "prix_departement_rt", sql=(
        "SELECT 'FR-' || code_departement AS iso, departement, region, carburant, prix "
        "FROM rt.prix_actuels WHERE maj_ts > now() - interval '7 days'"))
    ds_pred = dataset(db, "gold", "predictions_hausse_24h")
    ds_pred_dep = dataset(db, "gold", "predictions_departement", sql=(
        "SELECT 'FR-' || code_departement AS iso, departement, region, carburant, proba_hausse_24h, hausse_prevue "
        "FROM gold.predictions_hausse_24h"))
    ds_cube = dataset(db, "gold", "cube_prix")
    ds_evol = dataset(db, "gold", "evolution_nationale_jour")
    ds_dep_jour = dataset(db, "gold", "prix_jour_departement")

    prix_moy = metrique("AVG(prix)", "Prix moyen (€/L)")
    fmt = {"y_axis_format": ",.3f", "number_format": ",.3f"}
    charts = {}

    # ------------------------------------------------------------- onglet 1 : maintenant
    for carb in ("Gazole", "E10", "SP98"):
        charts[f"kpi_{carb}"] = graphique(f"Prix moyen {carb} maintenant", ds_rt, "big_number_total", {
            "metric": prix_moy, "adhoc_filters": [filtre(f"carburant = '{carb}'")],
            "subheader": f"€/L — {carb}, moyenne nationale", **fmt})
    charts["top"] = graphique("Les 25 stations les moins chères", ds_rt, "table", {
        "query_mode": "raw", "all_columns": ["prix", "carburant", "ville", "adresse", "departement", "maj_ts"],
        "order_by_cols": [json.dumps(["prix", True])], "row_limit": 25,
        "adhoc_filters": [filtre("maj_ts > now() - interval '2 days'")], "table_timestamp_format": "%d/%m %H:%M"})
    charts["carte_prix"] = graphique("Prix moyen par département", ds_rt_dep, "country_map", {
        "select_country": "france", "entity": "iso", "metric": prix_moy, "number_format": ",.3f",
        "linear_color_scheme": "oranges", "adhoc_filters": []})  # plus foncé = plus cher
    charts["regions"] = graphique("Prix moyen par région et carburant", ds_rt, "echarts_timeseries_bar", {
        "x_axis": "region", "metrics": [prix_moy], "groupby": ["carburant"], "orientation": "horizontal",
        "row_limit": 1000, "show_legend": True, "y_axis_bounds": [1.5, None], **fmt})

    # ------------------------------------------------------------- onglet 2 : prévisions
    charts["kpi_hausse"] = graphique("Part des stations avec hausse prévue (24 h)", ds_pred, "big_number_total", {
        "metric": metrique("AVG(hausse_prevue)", "Part"), "y_axis_format": ".1%",
        "subheader": "des couples station × carburant"})
    charts["kpi_proba"] = graphique("Probabilité moyenne de hausse", ds_pred, "big_number_total", {
        "metric": metrique("AVG(proba_hausse_24h)", "Probabilité"), "y_axis_format": ".1%",
        "subheader": "selon le modèle en production (MLflow)"})
    charts["risque"] = graphique("Stations à plus fort risque de hausse", ds_pred, "table", {
        "query_mode": "raw", "all_columns": ["proba_hausse_24h", "carburant", "prix", "ville", "departement",
                                             "version_modele"],
        "order_by_cols": [json.dumps(["proba_hausse_24h", False])], "row_limit": 25})
    charts["carte_risque"] = graphique("Probabilité de hausse par département", ds_pred_dep, "country_map", {
        "select_country": "france", "entity": "iso",
        "metric": metrique("AVG(proba_hausse_24h)", "Probabilité"), "number_format": ".1%",
        "linear_color_scheme": "oranges"})
    charts["risque_carb"] = graphique("Probabilité de hausse par carburant", ds_pred, "echarts_timeseries_bar", {
        "x_axis": "carburant", "metrics": [metrique("AVG(proba_hausse_24h)", "Probabilité")],
        "groupby": [], "row_limit": 100, "y_axis_format": ".0%"})

    # ------------------------------------------------------------- onglet 3 : historique
    charts["evolution"] = graphique("Évolution du prix moyen national depuis 2024", ds_evol, "echarts_timeseries_line", {
        "x_axis": "date", "time_grain_sqla": "P1W", "metrics": [metrique("AVG(prix_moyen)", "Prix moyen")],
        "groupby": ["carburant"], "row_limit": 50000, "rich_tooltip": True, "show_legend": True, **fmt})
    charts["pivot"] = graphique("Cube : prix moyen par région et par année (Gazole)", ds_cube, "pivot_table_v2", {
        "groupbyRows": ["region"], "groupbyColumns": ["annee"], "metrics": [metrique("AVG(prix_moyen)", "Prix")],
        "adhoc_filters": [filtre("niveau = 'région × carburant × année' AND carburant = 'Gazole'")],
        "valueFormat": ",.3f", "aggregateFunction": "Average", "rowOrder": "key_a_to_z", "colOrder": "key_a_to_z"})
    charts["mensuel"] = graphique("Cube : prix moyen mensuel par carburant", ds_cube, "echarts_timeseries_bar", {
        "x_axis": "annee_mois", "metrics": [metrique("AVG(prix_moyen)", "Prix")], "groupby": ["carburant"],
        "adhoc_filters": [filtre("niveau = 'carburant × mois'")], "row_limit": 5000,
        "x_axis_sort_asc": True, "y_axis_bounds": [0.5, None], **fmt})
    charts["depts"] = graphique("Départements les plus chers en 2026 (Gazole)", ds_cube, "table", {
        "query_mode": "raw", "all_columns": ["departement", "region", "prix_moyen", "prix_min", "prix_max",
                                             "nb_stations"],
        "adhoc_filters": [filtre("niveau = 'région × département × carburant × année' AND carburant = 'Gazole' "
                                 "AND annee = 2026")],
        "order_by_cols": [json.dumps(["prix_moyen", False])], "row_limit": 15})
    charts["ecart"] = graphique("Écart de prix entre départements (Gazole, par jour)", ds_dep_jour,
                                "echarts_timeseries_line", {
        "x_axis": "date", "time_grain_sqla": "P1W",
        "metrics": [metrique("MAX(prix_moyen) - MIN(prix_moyen)", "Écart max-min entre départements")],
        "adhoc_filters": [filtre("carburant = 'Gazole'")], "groupby": [], "row_limit": 10000, **fmt})

    # ------------------------------------------------------------- mise en page (3 onglets)
    pos = {"DASHBOARD_VERSION_KEY": "v2",
           "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["TABS-1"]},
           "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER",
                         "meta": {"text": "Observatoire des prix des carburants"}},
           "TABS-1": {"type": "TABS", "id": "TABS-1", "children": [], "parents": ["ROOT_ID"], "meta": {}}}
    onglets = [
        ("Où faire le plein maintenant ?",
         "Prix **en temps réel** (NiFi → Kafka → Spark Streaming, rafraîchis toutes les 10 min). "
         "Utilisez les filtres pour choisir le carburant et la région.",
         [["kpi_Gazole", "kpi_E10", "kpi_SP98"], ["top", "carte_prix"], ["regions"]]),
        ("Prévision des hausses à 24 h",
         "Probabilité qu'une station **augmente son prix dans les 24 prochaines heures**, calculée chaque heure "
         "par le modèle Spark MLlib en production (suivi dans MLflow).",
         [["kpi_hausse", "kpi_proba"], ["risque", "carte_risque"], ["risque_carb"]]),
        ("Analyse historique depuis 2024",
         "Agrégats issus de la couche **Gold** et du **cube Spark SQL** "
         "(CUBE région × département × carburant, ROLLUP année → mois).",
         [["evolution"], ["pivot", "depts"], ["mensuel", "ecart"]]),
    ]
    n = 0
    for i, (titre, texte, lignes) in enumerate(onglets, 1):
        tab = f"TAB-{i}"
        pos["TABS-1"]["children"].append(tab)
        pos[tab] = {"type": "TAB", "id": tab, "children": [], "parents": ["ROOT_ID", "TABS-1"],
                    "meta": {"text": titre, "defaultText": "Onglet"}}
        md_row = f"ROW-{i}-0"
        pos[tab]["children"].append(md_row)
        pos[md_row] = {"type": "ROW", "id": md_row, "children": [f"MARKDOWN-{i}"],
                       "parents": ["ROOT_ID", "TABS-1", tab], "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        pos[f"MARKDOWN-{i}"] = {"type": "MARKDOWN", "id": f"MARKDOWN-{i}", "children": [],
                                "parents": ["ROOT_ID", "TABS-1", tab, md_row],
                                "meta": {"width": 12, "height": 12, "code": f"### {titre}\n{texte}"}}
        for j, ligne in enumerate(lignes, 1):
            row = f"ROW-{i}-{j}"
            pos[tab]["children"].append(row)
            pos[row] = {"type": "ROW", "id": row, "children": [], "parents": ["ROOT_ID", "TABS-1", tab],
                        "meta": {"background": "BACKGROUND_TRANSPARENT"}}
            largeur = 12 // len(ligne)
            for cle in ligne:
                n += 1
                cid = f"CHART-{n}"
                pos[row]["children"].append(cid)
                hauteur = 30 if cle.startswith("kpi") else 70
                pos[cid] = {"type": "CHART", "id": cid, "children": [],
                            "parents": ["ROOT_ID", "TABS-1", tab, row],
                            "meta": {"chartId": charts[cle], "width": largeur, "height": hauteur}}

    tous = list(charts.values())
    sans_region = [charts["evolution"], charts["risque_carb"]]
    filtres = [
        {"id": "NATIVE_FILTER-carburant", "name": "Carburant", "filterType": "filter_select",
         "type": "NATIVE_FILTER", "targets": [{"datasetId": ds_rt, "column": {"name": "carburant"}}],
         "controlValues": {"multiSelect": True, "enableEmptyFilter": False, "searchAllOptions": False},
         # Gazole par défaut : un classement « moins cher » n'a de sens que pour un carburant donné
         "defaultDataMask": {"filterState": {"value": ["Gazole"]},
                             "extraFormData": {"filters": [{"col": "carburant", "op": "IN", "val": ["Gazole"]}]}},
         "cascadeParentIds": [],
         "scope": {"rootPath": ["ROOT_ID"], "excluded": [c for c in tous if c in (
             charts["kpi_Gazole"], charts["kpi_E10"], charts["kpi_SP98"], charts["pivot"], charts["depts"],
             charts["ecart"])]}, "description": "Filtrer par carburant"},
        {"id": "NATIVE_FILTER-region", "name": "Région", "filterType": "filter_select",
         "type": "NATIVE_FILTER", "targets": [{"datasetId": ds_rt, "column": {"name": "region"}}],
         "controlValues": {"multiSelect": True, "enableEmptyFilter": False, "searchAllOptions": False},
         "defaultDataMask": {"filterState": {}, "extraFormData": {}}, "cascadeParentIds": [],
         "scope": {"rootPath": ["ROOT_ID"], "excluded": sans_region + [charts["mensuel"], charts["ecart"]]},
         "description": "Filtrer par région"},
    ]
    # Pas de « color_scheme » global : il remplacerait le dégradé des cartes par des couleurs catégorielles
    meta = {"native_filter_configuration": filtres,
            "refresh_frequency": 600, "timed_refresh_immune_slices": [], "expanded_slices": {},
            "label_colors": {}, "shared_label_colors": {}, "cross_filters_enabled": True}

    gamma = next((r["value"] for r in api("GET", "dashboard/related/roles")["result"] if r["text"] == "Gamma"), None)
    dash = api("POST", "dashboard/", json={
        "dashboard_title": "Observatoire des prix des carburants", "slug": SLUG, "published": True,
        "position_json": json.dumps(pos), "json_metadata": json.dumps(meta),
        "roles": [gamma] if gamma else []})["id"]
    for cid in tous:
        api("PUT", f"chart/{cid}", json={"dashboards": [dash]})
    print(f"Dashboard créé : {URL}/superset/dashboard/{SLUG}/  ({len(tous)} graphiques)")


if __name__ == "__main__":
    main()
