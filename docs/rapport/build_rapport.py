"""
Génère le rapport Word à partir de rapport.md (pandoc) puis ajuste la mise en forme :
page de garde, table des matières en français sur sa propre page, bordures des tableaux,
images centrées. Usage : python build_rapport.py
"""
import os
import re
import shutil
import subprocess
import tempfile
import zipfile

ICI = os.path.dirname(os.path.abspath(__file__))
SOURCE = os.path.join(ICI, "rapport.md")
SORTIE = os.path.join(ICI, "Rapport_Observatoire_Carburants.docx")

TITRE = "Observatoire des prix des carburants en temps réel"
SOUS_TITRE = "Projet Processus Décisionnel Big Data — EMSI — 2026-2027"
SAUT_PAGE = '<w:p><w:r><w:br w:type="page"/></w:r></w:p>'
BORDURES = ('<w:tblBorders>' + ''.join(
    f'<w:{c} w:val="single" w:sz="4" w:space="0" w:color="A6A6A6"/>'
    for c in ("top", "left", "bottom", "right", "insideH", "insideV")) + '</w:tblBorders>')


def corps_markdown() -> tuple[str, str]:
    """Retire le bloc titre du Markdown (il devient la page de garde) et renvoie (trinôme, corps)."""
    texte = open(SOURCE, encoding="utf-8").read()
    entete, corps = texte.split("\n---\n", 1)
    trinome = re.search(r"Trinôme : (.+)", entete).group(1).strip()
    return trinome, corps


def pandoc(corps: str, docx: str, trinome: str) -> None:
    with tempfile.NamedTemporaryFile("w", suffix=".md", delete=False, encoding="utf-8") as f:
        f.write(corps)
    try:
        subprocess.run(["pandoc", f.name, "-f", "gfm", "-o", docx, "--toc", "--toc-depth=2",
                        "--shift-heading-level-by=-1", f"--resource-path={ICI}",
                        "-M", f"title={TITRE}", "-M", f"subtitle={SOUS_TITRE}",
                        "-M", f"author=Trinôme : {trinome}", "-M", "date=Année universitaire 2026-2027",
                        "-M", "toc-title=Table des matières", "-M", "lang=fr-FR"], check=True)
    finally:
        os.remove(f.name)


def retoucher(docx: str) -> None:
    tmp = docx + ".tmp"
    with zipfile.ZipFile(docx) as zin, zipfile.ZipFile(tmp, "w", zipfile.ZIP_DEFLATED) as zout:
        for item in zin.infolist():
            data = zin.read(item.filename)
            if item.filename == "word/document.xml":
                xml = data.decode("utf-8")
                # page de garde : descendre le titre, puis saut de page avant et après la table des matières
                xml = xml.replace("<w:body>", "<w:body>" + '<w:p/>' * 8, 1)
                xml = xml.replace("<w:sdt>", SAUT_PAGE + "<w:sdt>", 1)
                xml = xml.replace("</w:sdt>", "</w:sdt>" + SAUT_PAGE, 1)
                # bordures fines sur tous les tableaux (ordre du schéma : après tblW, avant tblLook)
                xml = re.sub(r"(<w:tblPr>(?:(?!</w:tblPr>).)*?)(<w:tblLook)", r"\1" + BORDURES + r"\2", xml)
                # images (captures d'écran) centrées
                xml = re.sub(r"<w:p>(<w:pPr>(?:(?!</w:pPr>).)*)</w:pPr>(<w:r>(?:(?!</w:r>).)*<w:drawing>)",
                             r'<w:p>\1<w:jc w:val="center"/></w:pPr>\2', xml)
                data = xml.encode("utf-8")
            zout.writestr(item, data)
    shutil.move(tmp, docx)


if __name__ == "__main__":
    trinome, corps = corps_markdown()
    pandoc(corps, SORTIE, trinome)
    retoucher(SORTIE)
    print("Rapport généré :", SORTIE)
