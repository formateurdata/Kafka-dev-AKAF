#!/usr/bin/env python3
# ------------------------------------------------------------------
# Generation des notebooks de demonstration a partir de sources au
# format "percent" (cellules separees par "# %%").
#
#   demos/jourN/dM-nom/demo.source.py  ->  demos/jourN/dM-nom/demo.ipynb
#
# Marqueurs de cellule :
#   # %%              cellule de code
#   # %% [markdown]   cellule de texte ; ses lignes commencent par "# "
#
# Le notebook genere ne contient aucune sortie : le formateur l'execute
# devant le groupe. Avec --executer, chaque notebook est aussi execute
# sur le lab ; ses sorties reelles sont ecrites, datees, dans
# formateur/demos/sorties/dM-nom.md, et une cellule en erreur arrete tout.
#
# Usage, depuis la racine de la formation, lab demarre :
#   generer :
#     docker exec -w "$PWD" jupyter python lab/jupyter/build_notebooks.py [d2 d6 ...]
#   generer, executer sur le lab et relever les sorties :
#     docker exec -w "$PWD" jupyter python lab/jupyter/build_notebooks.py --executer [d2 d6 ...]
# Sans cible : toutes les sources trouvees.
# ------------------------------------------------------------------
import argparse
import datetime
import glob
import os
import re
import sys

import nbformat

ICI = os.path.dirname(os.path.abspath(__file__))
RACINE = os.path.dirname(os.path.dirname(ICI))
SORTIES = os.path.join(RACINE, "formateur", "demos", "sorties")
MARQUEUR = re.compile(r"^# %%(?P<md> \[markdown\])?\s*$")
ANSI = re.compile(r"\x1b\[[0-9;]*m")
ERREURS = []


def sources():
    """Associe chaque cible (d2, d6...) a son fichier source."""
    cibles = {}
    for f in sorted(glob.glob(os.path.join(RACINE, "demos", "jour*", "d*", "demo.source.py"))):
        cibles[os.path.basename(os.path.dirname(f)).split("-")[0]] = f
    return cibles


def lire_cellules(chemin):
    """Decoupe une source en cellules : liste de (type, texte)."""
    cellules, courante = [], None
    with open(chemin, encoding="utf-8") as fh:
        for num, ligne in enumerate(fh.read().split("\n"), 1):
            m = MARQUEUR.match(ligne)
            if m:
                courante = ["markdown" if m.group("md") else "code", [], num]
                cellules.append(courante)
            elif ligne.startswith("# %%"):
                ERREURS.append("%s:%d marqueur inconnu : %s" % (chemin, num, ligne))
            elif courante is not None:
                courante[1].append(ligne)
    resultat = []
    for type_, lignes, num in cellules:
        if type_ == "markdown":
            texte = []
            for ligne in lignes:
                if ligne.startswith("# "):
                    texte.append(ligne[2:])
                elif ligne in ("#", ""):
                    texte.append("")
                else:
                    ERREURS.append("%s:%d ligne de texte sans '# ' : %s" % (chemin, num, ligne))
            lignes = texte
        texte = "\n".join(lignes).strip("\n")
        # Une cellule avec commande shell (!cmd) ou magique (%%bash) n'est pas du Python pur.
        shell = any(l.lstrip().startswith(("!", "%")) for l in lignes)
        if texte and type_ == "code" and not shell:
            try:
                compile(texte, "%s:%d" % (chemin, num), "exec")
            except SyntaxError as e:
                ERREURS.append("%s:%d cellule de code invalide : %s" % (chemin, num, e))
        if texte:
            resultat.append((type_, texte))
    return resultat


def construire(cellules, nom):
    nb = nbformat.v4.new_notebook()
    nb.metadata = {
        "kernelspec": {"name": "python3", "display_name": "Python 3", "language": "python"},
        "language_info": {"name": "python"},
    }
    for i, (type_, texte) in enumerate(cellules, 1):
        c = nbformat.v4.new_markdown_cell(texte) if type_ == "markdown" else nbformat.v4.new_code_cell(texte)
        # Identifiants stables : un notebook regenere ne change que la ou la source change.
        c.id = "%s-%03d" % (nom, i)
        nb.cells.append(c)
    return nb


def ecrire(nb, chemin):
    nbformat.validate(nb)
    with open(chemin, "w", encoding="utf-8") as fh:
        nbformat.write(nb, fh)
    print("ecrit : %s (%d cellules)" % (os.path.relpath(chemin, RACINE), len(nb.cells)))


def texte_des_sorties(cellule):
    """Sorties d'une cellule executee, en texte : (texte, est_du_markdown)."""
    morceaux, markdown = [], False
    for o in cellule.get("outputs", []):
        if o.output_type == "stream":
            morceaux.append(o.text)
        elif o.output_type == "error":
            morceaux.append(ANSI.sub("", "\n".join(o.traceback)))
        elif "text/markdown" in o.get("data", {}):
            morceaux.append(o.data["text/markdown"] + "\n")
            markdown = True
        elif "text/plain" in o.get("data", {}):
            morceaux.append(o.data["text/plain"] + "\n")
    # Le chemin de la formation depend du poste : il n'a pas sa place dans un releve.
    return "".join(morceaux).rstrip("\n").replace(RACINE, "<formation>"), markdown


def releve(nb, source, date):
    """Texte du releve : le code de chaque cellule suivi de sa sortie reelle."""
    titre = os.path.basename(os.path.dirname(source))
    lignes = ["# Sorties relevées : %s" % titre, "",
              "Exécution du %s sur le lab, par `lab/jupyter/build_notebooks.py --executer`. "
              "Fichier généré : ne pas le modifier à la main." % date, ""]
    numero = 0
    for c in nb.cells:
        if c.cell_type == "markdown":
            premiere = c.source.splitlines()[0]
            if premiere.startswith("#"):
                lignes += ["#" + premiere, ""]
            continue
        numero += 1
        lignes += ["Cellule %d" % numero, "", "```python", c.source, "```", ""]
        texte, markdown = texte_des_sorties(c)
        if not texte:
            lignes += ["Aucune sortie.", ""]
        elif markdown:
            lignes += ["Sortie :", "", texte, ""]
        else:
            lignes += ["Sortie :", "", "```", texte, "```", ""]
    return "\n".join(lignes)


def executer(nb, dossier):
    from nbclient import NotebookClient

    NotebookClient(nb, timeout=600, kernel_name="python3",
                   resources={"metadata": {"path": dossier}}).execute()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("cibles", nargs="*", help="d2, d6... (defaut : toutes)")
    ap.add_argument("--executer", action="store_true",
                    help="executer aussi chaque notebook sur le lab et relever ses sorties")
    args = ap.parse_args()
    toutes = sources()
    cibles = args.cibles or list(toutes)
    inconnues = [c for c in cibles if c not in toutes]
    if inconnues:
        sys.exit("Cibles inconnues : %s (connues : %s)" % (", ".join(inconnues), ", ".join(toutes)))
    if args.executer and not os.path.exists("/var/run/docker.sock"):
        sys.exit("--executer se lance dans le conteneur jupyter (voir l'en-tete du script).")

    # Heure UTC explicite : le conteneur est en UTC, l'hote a l'heure locale.
    date = datetime.datetime.now(datetime.timezone.utc).strftime("%d/%m/%Y %H:%M UTC")
    for nom in cibles:
        src = toutes[nom]
        dossier = os.path.dirname(src)
        cellules = lire_cellules(src)
        ecrire(construire(cellules, nom), os.path.join(dossier, "demo.ipynb"))
        if args.executer:
            print("execution : %s" % os.path.relpath(dossier, RACINE))
            nb = construire(cellules, nom)
            executer(nb, dossier)
            os.makedirs(SORTIES, exist_ok=True)
            chemin = os.path.join(SORTIES, os.path.basename(dossier) + ".md")
            with open(chemin, "w", encoding="utf-8") as fh:
                fh.write(releve(nb, src, date) + "\n")
            print("releve : %s" % os.path.relpath(chemin, RACINE))
    for e in ERREURS:
        print("ATTENTION " + e, file=sys.stderr)
    sys.exit(1 if ERREURS else 0)


if __name__ == "__main__":
    main()
