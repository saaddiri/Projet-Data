"""
Génère le rapport technique à remettre dans livrables/ (Word, table des matières et numéros de page à jour).
Le code est remis par le dépôt GitHub ; la présentation et les fiches de contribution sont préparées par le trinôme.

  python docs/generer_livrables.py

Prérequis : pandoc et Microsoft Word.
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


def main():
    SORTIE.mkdir(exist_ok=True)
    rapport = SORTIE / "2_Rapport_technique.docx"
    subprocess.run([sys.executable, str(DOCS / "rapport" / "build_rapport.py")], check=True)
    shutil.copy(DOCS / "rapport" / "Rapport_Observatoire_Carburants.docx", rapport)
    word_vers_pdf(rapport)
    rapport.with_suffix(".pdf").unlink()      # un seul fichier par livrable
    for f in sorted(os.listdir(SORTIE)):
        print(f"  {f}  {os.path.getsize(SORTIE / f) / 1e6:.1f} Mo")


if __name__ == "__main__":
    main()
