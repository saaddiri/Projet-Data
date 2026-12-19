"""
Assemble le dossier à remettre dans livrables/ : fiche de proposition, rapport, présentation, code.
La fiche de contribution individuelle et la démonstration sont préparées par le trinôme.

  python docs/generer_livrables.py

Prérequis : pandoc, Microsoft Word (conversion PDF), Google Chrome (présentation en PDF), git.
"""
import os
import pathlib
import re
import shutil
import subprocess
import sys
import zipfile

RACINE = pathlib.Path(__file__).resolve().parent.parent
DOCS, SORTIE = RACINE / "docs", RACINE / "livrables"
CHROME = r"C:\Program Files\Google\Chrome\Application\chrome.exe"


def fiche(source, docx):
    """Markdown → Word, marges de 2 cm, tableaux bordés, police réduite pour tenir sur une page."""
    subprocess.run(["pandoc", str(source), "-f", "markdown+pipe_tables+raw_html-yaml_metadata_block", "-t", "docx",
                    "-o", str(docx), "-M", "lang=fr-FR"], check=True)
    tmp = docx.with_suffix(".tmp")
    bord = "<w:tblBorders>" + "".join(f'<w:{c} w:val="single" w:sz="4" w:space="0" w:color="A6A6A6"/>' for c in
                                      ("top", "left", "bottom", "right", "insideH", "insideV")) + "</w:tblBorders>"
    with zipfile.ZipFile(docx) as zi, zipfile.ZipFile(tmp, "w", zipfile.ZIP_DEFLATED) as zo:
        for item in zi.infolist():
            data = zi.read(item.filename)
            if item.filename == "word/document.xml":
                x = data.decode("utf-8")
                x = re.sub(r"(<w:tblPr>(?:(?!</w:tblPr>).)*?)(<w:tblLook)", r"\1" + bord + r"\2", x)
                x = re.sub(r"<w:sectPr\s*/>|<w:sectPr[ >].*?</w:sectPr>",
                           '<w:sectPr><w:pgSz w:w="11906" w:h="16838"/><w:pgMar w:top="1134" w:right="1134" '
                           'w:bottom="1134" w:left="1134" w:header="708" w:footer="708" w:gutter="0"/></w:sectPr>', x)
                data = x.encode("utf-8")
            zo.writestr(item, data)
    shutil.move(tmp, docx)


def word_vers_pdf(*docx):
    """Conversion par Word (met aussi à jour la table des matières)."""
    lignes = ["$w=New-Object -ComObject Word.Application; $w.Visible=$false; $w.DisplayAlerts=0; try {"]
    for d in docx:
        numeros = ("$s=$d.Sections(1); $s.PageSetup.DifferentFirstPageHeaderFooter=-1; "
                   "[void]$s.Footers(1).PageNumbers.Add(1,$false); " if "Rapport" in d.name else "")
        lignes.append(f"$d=$w.Documents.Open('{d}'); {numeros}foreach($t in $d.TablesOfContents){{$t.Update()}}; $d.Save(); "
                      f"$d.ExportAsFixedFormat('{d.with_suffix('.pdf')}',17); "
                      f"Write-Output ('{d.name} : '+$d.ComputeStatistics(2)+' pages'); $d.Close($false)")
    lignes.append("} finally { $w.Quit() }")
    subprocess.run(["powershell", "-NoProfile", "-Command", "\n".join(lignes)], check=True)


def presentation(pdf):
    """Assemble les diapositives en une page HTML imprimable, puis en PDF (une diapositive par page)."""
    import json
    d = DOCS / "presentation"
    ordre = json.loads((d / "deck.json").read_text(encoding="utf-8"))["order"]
    fleches = {"right": "0,35 65,35 65,10 100,50 65,90 65,65 0,65", "left": "100,35 35,35 35,10 0,50 35,90 35,65 100,65",
               "down": "35,0 35,60 10,60 50,100 90,60 65,60 65,0"}
    css = (d / "deck.css").read_text(encoding="utf-8")
    css += "@page{size:1920px 1080px;margin:0}html,body{margin:0}aside{display:none}section{position:relative;" \
           "width:1920px;height:1080px;overflow:hidden;break-after:page;break-inside:avoid}" \
           "*{animation:none!important;-webkit-print-color-adjust:exact}table{border-collapse:collapse}" \
           "th,td{padding:12px 16px;border-bottom:1px solid #C9D3D6;text-align:left}" \
           "x-shape{display:block}" + "".join(
               f'x-shape[kind="arrow-{k}"]{{clip-path:polygon({",".join(" ".join(v + "%" for v in p.split(",")) for p in pts.split())})}}'
               for k, pts in fleches.items())
    corps = "".join((d / "slides" / f"{s}.html").read_text(encoding="utf-8") for s in ordre)
    html = SORTIE / "_presentation.html"
    html.write_text('<!doctype html><html lang="fr"><meta charset="utf-8"><link rel="stylesheet" href="https://fonts.'
                    'googleapis.com/css2?family=Inter:wght@400;600;700&family=Space+Grotesk:wght@300..700&display=swap">'
                    f"<style>{css}</style><body>{corps}</body></html>", encoding="utf-8")
    subprocess.run([CHROME, "--headless=new", "--disable-gpu", "--no-pdf-header-footer", "--virtual-time-budget=8000",
                    f"--print-to-pdf={pdf}", html.as_uri()], check=True, capture_output=True, timeout=90)
    html.unlink()
    print(f"{pdf.name} : {len(ordre)} diapositives")


def main():
    SORTIE.mkdir(exist_ok=True)
    rapport = SORTIE / "2_Rapport_technique.docx"
    subprocess.run([sys.executable, str(DOCS / "rapport" / "build_rapport.py")], check=True)
    shutil.copy(DOCS / "rapport" / "Rapport_Observatoire_Carburants.docx", rapport)
    proposition = SORTIE / "1_Fiche_de_proposition.docx"
    fiche(DOCS / "fiches" / "proposition.md", proposition)
    word_vers_pdf(rapport, proposition)
    presentation(SORTIE / "3_Presentation.pdf")
    # Code : uniquement les fichiers suivis par Git (le fichier .env et ses mots de passe n'y sont jamais)
    subprocess.run(["git", "archive", "--prefix=observatoire-carburants/", "-o",
                    str(SORTIE / "4_Code_source.zip"), "HEAD"], cwd=RACINE, check=True)
    subprocess.run(["git", "bundle", "create", str(SORTIE / "4_Depot_Git_complet.bundle"), "HEAD", "main"],
                   cwd=RACINE, check=True, capture_output=True)
    for f in sorted(os.listdir(SORTIE)):
        print(f"  {f}  {os.path.getsize(SORTIE / f) / 1e6:.1f} Mo")


if __name__ == "__main__":
    main()
