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


def corps_markdown() -> tuple[str, str, str]:
    """Retire le bloc titre du Markdown (il devient la page de garde) et renvoie (trinôme, professeure, corps)."""
    texte = open(SOURCE, encoding="utf-8").read()
    entete, corps = texte.split("\n---\n", 1)
    trinome = re.search(r"Trinôme : (.+)", entete).group(1).strip()
    professeure = re.search(r"Professeure : (.+)", entete).group(1).strip()
    return trinome, professeure, corps


LOGO = os.path.join(ICI, "images", "logo_emsi.png")
LOGO_CX, LOGO_CY = 3420000, 1533500   # 9,5 cm de large, proportions d'origine
LOGO_XML = (
    '<w:p><w:pPr><w:jc w:val="center"/></w:pPr><w:r><w:drawing>'
    '<wp:inline xmlns:wp="http://schemas.openxmlformats.org/drawingml/2006/wordprocessingDrawing" distT="0" distB="0" distL="0" distR="0">'
    f'<wp:extent cx="{LOGO_CX}" cy="{LOGO_CY}"/><wp:docPr id="9001" name="Logo EMSI" descr="Logo de l\'EMSI"/>'
    '<a:graphic xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main">'
    '<a:graphicData uri="http://schemas.openxmlformats.org/drawingml/2006/picture">'
    '<pic:pic xmlns:pic="http://schemas.openxmlformats.org/drawingml/2006/picture">'
    '<pic:nvPicPr><pic:cNvPr id="9001" name="logo_emsi.png"/><pic:cNvPicPr/></pic:nvPicPr>'
    '<pic:blipFill><a:blip xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships" r:embed="rIdLogo"/>'
    '<a:stretch><a:fillRect/></a:stretch></pic:blipFill>'
    f'<pic:spPr><a:xfrm><a:off x="0" y="0"/><a:ext cx="{LOGO_CX}" cy="{LOGO_CY}"/></a:xfrm>'
    '<a:prstGeom prst="rect"><a:avLst/></a:prstGeom></pic:spPr></pic:pic></a:graphicData></a:graphic></wp:inline></w:drawing></w:r></w:p>')

PAGE_A4 = ('<w:pgSz w:w="11906" w:h="16838"/><w:pgMar w:top="1247" w:right="1247" w:bottom="1247" '
           'w:left="1247" w:header="708" w:footer="567" w:gutter="0"/>')
ECHELLES = {"nifi": 0.60, "archi": 1.0, "openmetadata": 1.0}   # taille des images, en part de la largeur de texte (0,86 par défaut)
LARGEUR_TEXTE = (11906 - 2 * 1247) * 635   # en EMU


def legendes(corps: str) -> str:
    """Ajoute sous chaque image sa légende, tirée du texte alternatif."""
    return re.sub(r"^(!\[([^\]]+)\]\([^)]+\))$", r"\1\n\n*\2*", corps, flags=re.M)


def redimensionner(xml: str) -> str:
    """Donne aux images une largeur régulière, en gardant leurs proportions."""
    def une(m):
        bloc = m.group(0)
        nom = re.search(r'images/(\w+)\.png', bloc)
        cx, cy = map(int, re.search(r'<wp:extent cx="(\d+)" cy="(\d+)"', bloc).groups())
        larg = int(LARGEUR_TEXTE * ECHELLES.get(nom.group(1) if nom else "", 0.86))
        return bloc.replace(f'cx="{cx}" cy="{cy}"', f'cx="{larg}" cy="{cy * larg // cx}"')
    return re.sub(r"<w:drawing>.*?</w:drawing>", une, xml, flags=re.S)


def tableaux(xml: str) -> str:
    """Lignes jamais coupées entre deux pages, en-tête répété, grisé et en gras."""
    def une(m):
        t = m.group(0).replace("<w:tr>", "<w:tr><w:trPr><w:cantSplit/></w:trPr>")
        t = t.replace("<w:trPr><w:cantSplit/></w:trPr><w:trPr>", "<w:trPr><w:cantSplit/>")
        fin = t.index("</w:tr>")
        tete = t[:fin].replace("<w:r><w:t", "<w:r><w:rPr><w:b/></w:rPr><w:t")
        tete = re.sub(r"<w:tc>(?:<w:tcPr>(.*?)</w:tcPr>|<w:tcPr\s*/>)?",
                      lambda c: f'<w:tc><w:tcPr>{c.group(1) or ""}<w:shd w:val="clear" w:color="auto" w:fill="E8EEF0"/></w:tcPr>',
                      tete, flags=re.S)
        return tete + t[fin:]
    return re.sub(r"<w:tbl>.*?</w:tbl>", une, xml, flags=re.S)


def pandoc(corps: str, docx: str, trinome: str, professeure: str) -> None:
    with tempfile.NamedTemporaryFile("w", suffix=".md", delete=False, encoding="utf-8") as f:
        f.write(legendes(corps))
    try:
        subprocess.run(["pandoc", f.name, "-f", "gfm", "-o", docx, "--toc", "--toc-depth=2",
                        "--shift-heading-level-by=-1", f"--resource-path={ICI}",
                        "-M", f"title={TITRE}", "-M", f"subtitle={SOUS_TITRE}",
                        "-M", f"author=Trinôme : {trinome}", "-M", f"author=Professeure : {professeure}",
                        "-M", "date=Année universitaire 2026-2027",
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
                # saut de page avant et après la table des matières
                xml = xml.replace("<w:sdt>", SAUT_PAGE + "<w:sdt>", 1)
                avant, apres = xml.split("</w:sdt>", 1)   # saut porté par le premier titre : pas de page blanche
                apres = apres.replace("<w:pPr>", "<w:pPr>@@", 1)
                apres = re.sub(r'@@(<w:pStyle [^>]*/>)', r'\1<w:pageBreakBefore/>', apres, count=1)
                xml = avant + "</w:sdt>" + apres
                xml = re.sub(r"<w:pgSz[^>]*/>|<w:pgMar[^>]*/>", "", xml)
                xml = (xml.replace("<w:sectPr />", "<w:sectPr></w:sectPr>").replace("<w:sectPr/>", "<w:sectPr></w:sectPr>"))
                xml = re.sub(r"</w:sectPr>(?!.*</w:sectPr>)", PAGE_A4 + "</w:sectPr>", xml, flags=re.S)
                xml = tableaux(redimensionner(xml))
                # bordures fines sur tous les tableaux (ordre du schéma : après tblW, avant tblLook)
                xml = re.sub(r"(<w:tblPr>(?:(?!</w:tblPr>).)*?)(<w:tblLook)", r"\1" + BORDURES + r"\2", xml)
                # images (captures d'écran) centrées
                xml = re.sub(r"<w:p>(<w:pPr>(?:(?!</w:pPr>).)*)</w:pPr>(<w:r>(?:(?!</w:r>).)*<w:drawing>)",
                             r'<w:p>\1<w:jc w:val="center"/></w:pPr>\2', xml)
                # légendes centrées sous les images
                xml = re.sub(r"<w:p><w:pPr>(?:(?!</w:pPr>).)*</w:pPr>(?=<w:r><w:rPr>(?:(?!</w:rPr>).)*<w:i ?/>"
                             r"(?:(?!</w:rPr>).)*</w:rPr><w:t[^>]*>Figure \d)",
                             '<w:p><w:pPr><w:pStyle w:val="BodyText"/><w:jc w:val="center"/></w:pPr>', xml)
                # page de garde : logo de l'école en haut, puis titre plus bas
                xml = xml.replace("<w:body>", "<w:body>" + LOGO_XML + '<w:p/>' * 6, 1)
                data = xml.encode("utf-8")
            elif item.filename == "word/_rels/document.xml.rels":
                data = data.replace(b"</Relationships>", b'<Relationship Id="rIdLogo" Type="http://schemas.openxmlformats.org/'
                                    b'officeDocument/2006/relationships/image" Target="media/logo_emsi.png"/></Relationships>')
            elif item.filename == "[Content_Types].xml" and b'Extension="png"' not in data:
                data = data.replace(b"<Default ", b'<Default Extension="png" ContentType="image/png"/><Default ', 1)
            zout.writestr(item, data)
        zout.write(LOGO, "word/media/logo_emsi.png")
    shutil.move(tmp, docx)


if __name__ == "__main__":
    trinome, professeure, corps = corps_markdown()
    pandoc(corps, SORTIE, trinome, professeure)
    retoucher(SORTIE)
    print("Rapport généré :", SORTIE)
