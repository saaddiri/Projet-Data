"""
Jeu de données du projet (données réelles, Licence Ouverte v2.0 Etalab — prix-carburants.gouv.fr).

  python scripts/jeu_de_donnees.py --echantillon 100   # régénère jeu_de_donnees/ (100 stations)
  python scripts/jeu_de_donnees.py --complet           # télécharge tout l'historique dans data/ (≈ 1,1 Go de XML)

Aucune dépendance : Python 3.9+ suffit. La plateforme n'a pas besoin de ce script : NiFi télécharge
lui-même les données. Il sert à examiner les données sans lancer Docker.
"""
import argparse
import csv
import datetime as dt
import io
import json
import pathlib
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
import zipfile

RACINE = pathlib.Path(__file__).resolve().parent.parent
ANNUEL = "https://donnees.roulez-eco.fr/opendata/annee/{}"
API = ("https://data.economie.gouv.fr/api/explore/v2.1/catalog/datasets/"
       "prix-des-carburants-en-france-flux-instantane-v2/records?")


def telecharger(url):
    req = urllib.request.Request(url, headers={"User-Agent": "observatoire-carburants"})
    with urllib.request.urlopen(req, timeout=300) as r:
        return r.read()


def complet():
    for annee in range(2024, dt.date.today().year + 1):
        dossier = RACINE / "data" / f"annee={annee}"
        dossier.mkdir(parents=True, exist_ok=True)
        zipfile.ZipFile(io.BytesIO(telecharger(ANNUEL.format(annee)))).extractall(dossier)
        print(f"{annee} : {sum(f.stat().st_size for f in dossier.iterdir()) / 1e6:.0f} Mo dans {dossier}")


def echantillon(nb_stations):
    """Archive de l'année en cours réduite à nb_stations, réparties sur toute la France."""
    sortie = RACINE / "jeu_de_donnees"
    sortie.mkdir(exist_ok=True)
    annee = dt.date.today().year
    z = zipfile.ZipFile(io.BytesIO(telecharger(ANNUEL.format(annee))))
    with z.open(z.namelist()[0]) as f:
        total = sum(1 for _, e in ET.iterparse(f) if e.tag == "pdv" and (e.clear() or True))
    pas, i, racine = max(total // nb_stations, 1), 0, ET.Element("pdv_liste")
    with z.open(z.namelist()[0]) as f:
        for _, e in ET.iterparse(f):
            if e.tag == "pdv":
                if i % pas == 0 and len(racine) < nb_stations:
                    racine.append(e)
                else:
                    e.clear()
                i += 1
    ET.ElementTree(racine).write(sortie / f"historique_{annee}_echantillon.xml", encoding="ISO-8859-1",
                                 xml_declaration=True)
    n = 0
    with open(sortie / f"historique_{annee}_echantillon.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["station_id", "cp", "ville", "carburant", "maj", "prix"])
        for pdv in racine:
            for p in pdv.findall("prix"):
                if p.get("nom"):
                    w.writerow([pdv.get("id"), pdv.get("cp"), pdv.findtext("ville"), p.get("nom"),
                                p.get("maj"), p.get("valeur")])
                    n += 1
    temps_reel = json.loads(telecharger(API + urllib.parse.urlencode({"limit": min(nb_stations, 100)})))
    (sortie / "temps_reel_echantillon.json").write_text(
        json.dumps(temps_reel["results"], ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"{len(racine)} stations sur {total}, {n} relevés de prix, {len(temps_reel['results'])} messages de l'API")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--echantillon", type=int, metavar="N")
    p.add_argument("--complet", action="store_true")
    a = p.parse_args()
    if a.complet:
        complet()
    else:
        echantillon(a.echantillon or 100)
